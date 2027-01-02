package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// DueStore 只通过平台账号执行分片读操作和到期标记（PG-28）。
type DueStore struct {
	pool  *db.DB
	clock clock.Clock
}

// NewDueStore 绑定独立的平台连接池，避免平台任务挤占登记连接。
func NewDueStore(pool *db.DB, c clock.Clock) *DueStore { return &DueStore{pool: pool, clock: c} }

func (s *DueStore) scan(ctx context.Context, fn func(*gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return s.pool.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return db.MapError(fn(s.pool.Conn(ctx)))
	}, db.ReadOnly())
}

// scanInOrder 沿部分索引 (shard, fire_at, id) 的顺序读取。平时未结束的行很少，规划器可能改用另一个只含
// 未结束行的索引再排序，积压时每次都读完全部未结束的行，因此在事务内关闭排序。
func (s *DueStore) scanInOrder(ctx context.Context, fn func(*gorm.DB) error) error {
	return s.scan(ctx, func(tx *gorm.DB) error {
		err := tx.Exec("SET LOCAL enable_sort = off").Error
		if err == nil {
			err = fn(tx)
		}
		return err
	})
}

const dueSQL = `
SELECT id, fire_id, fire_at
FROM timer WHERE shard = ? AND state = 'pending' AND fire_at <= ?`

const dueAfterSQL = ` AND (fire_at, id) > (?, ?)`

const dueOrderSQL = ` ORDER BY fire_at, id LIMIT ?`

const nextSQL = `SELECT fire_at FROM timer WHERE shard = ? AND state = 'pending' ORDER BY fire_at, id LIMIT 1`

const lockDueSQL = timerColumns + `
FROM timer t WHERE t.id = ANY(?::uuid[]) ORDER BY t.id FOR SHARE OF t`

// 沿索引顺序读取的理由见 scanInOrder。平台账号的锁超时是 5 秒，长于整页的 3 秒时限，
// 因此只等 2 秒，由数据库报告锁超时，连接可以继续使用。
const dueSettingsSQL = `SELECT set_config('enable_sort', 'off', true), set_config('lock_timeout', '2s', true)`

// ListDue 首次取主库时间。先沿部分索引选候选，再按登记方的主键顺序等待行锁。
// 共享锁需要读写事务。提交后才交给发布者，等待 PubAck 时不持锁。
func (s *DueStore) ListDue(ctx context.Context, shard int, cutoff time.Time, after biz.Cursor,
	limit int,
) (biz.DuePage, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var page biz.DuePage
	err := s.pool.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		page = biz.DuePage{Cutoff: cutoff}
		tx := s.pool.Conn(ctx)
		if err := tx.Exec(dueSettingsSQL).Error; err != nil {
			return db.MapError(err)
		}
		query := dueSQL
		args := []any{shard, cutoff}
		if after.ID == uuid.Nil {
			sent := s.clock.Now()
			if err := tx.Raw("SELECT clock_timestamp()").Row().Scan(&page.Cutoff); err != nil {
				return db.MapError(err)
			}
			page.LocalCutoff = sent.Add(s.clock.Since(sent) / 2)
			page.Cutoff = page.Cutoff.UTC()
			args[1] = page.Cutoff
		} else {
			query += dueAfterSQL
			args = append(args, after.FireAt, after.ID)
		}
		var candidates []timerRow
		err := tx.Raw(query+dueOrderSQL, append(args, limit)...).Scan(&candidates).Error
		if err != nil || len(candidates) == 0 {
			return db.MapError(err)
		}
		last := candidates[len(candidates)-1]
		page.Candidates = len(candidates)
		page.Last = biz.Cursor{FireAt: last.FireAt.UTC(), ID: last.ID}
		page.Rows, err = lockDue(tx, candidates)
		return db.MapError(err)
	}, db.WithIsolation(db.ReadCommitted))
	if err != nil {
		return biz.DuePage{}, err
	}
	return page, nil
}

// lockDue 用加锁后的版本逐条复核，按原到期顺序交付仍匹配的行。
func lockDue(tx *gorm.DB, candidates []timerRow) ([]*biz.Timer, error) {
	ids := make([]uuid.UUID, len(candidates))
	for i := range candidates {
		ids[i] = candidates[i].ID
	}
	var locked []timerRow
	if err := tx.Raw(lockDueSQL, db.Array(ids)).Scan(&locked).Error; err != nil {
		return nil, err
	}
	current := make(map[uuid.UUID]*biz.Timer, len(locked))
	for _, row := range timers(locked) {
		current[row.ID] = row
	}
	rows := make([]*biz.Timer, 0, len(locked))
	for i := range candidates {
		c := &candidates[i]
		r := current[c.ID]
		if r != nil && r.State == biz.Pending && r.FireID == c.FireID && r.FireAt.Equal(c.FireAt) {
			rows = append(rows, r)
		}
	}
	return rows, nil
}

// NextFireTime 查找分片中最早的未结束行，空分片返回 false。
func (s *DueStore) NextFireTime(ctx context.Context, shard int) (time.Time, bool, error) {
	var row struct {
		FireAt time.Time `gorm:"column:fire_at"`
	}
	var found bool
	err := s.scanInOrder(ctx, func(tx *gorm.DB) error {
		result := tx.Raw(nextSQL, shard).Scan(&row)
		found = result.RowsAffected > 0
		return result.Error
	})
	return row.FireAt.UTC(), found, err
}

// markSQL 以 ended_at IS NULL 表示未结束，与 state='pending' 等价（约束 ck_timer_lifecycle）。写成 state='pending' 时，
// 平时未结束的行很少，规划器会改用只含未结束行的部分索引，积压时每次标记都扫描全部未结束的行。
const markSQL = `
WITH locked AS (
   SELECT t.id FROM timer t
   JOIN unnest(?::uuid[], ?::uuid[]) AS f(id, fire_id) ON t.id = f.id AND t.fire_id = f.fire_id
   WHERE t.ended_at IS NULL FOR UPDATE OF t SKIP LOCKED
)
UPDATE timer t SET state='fired', ended_at=?, updated_at=?, updated_by='system:scheduler'
FROM locked WHERE t.id=locked.id RETURNING t.id`

// MarkFired 只标记已确认且未被其他事务锁定或覆盖的行。
func (s *DueStore) MarkFired(ctx context.Context, refs []biz.FiredRef, now time.Time) ([]uuid.UUID, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ids, fires := make([]uuid.UUID, len(refs)), make([]uuid.UUID, len(refs))
	for i, r := range refs {
		ids[i], fires[i] = r.ID, r.FireID
	}
	var rows []struct {
		ID uuid.UUID `gorm:"column:id"`
	}
	err := s.pool.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		rows = nil
		return db.MapError(s.pool.Conn(ctx).Raw(markSQL, db.Array(ids), db.Array(fires), now, now).Scan(&rows).Error)
	})
	if err != nil {
		return nil, err
	}
	marked := make([]uuid.UUID, len(rows))
	for i, r := range rows {
		marked[i] = r.ID
	}
	return marked, nil
}

// ListEnded 只列出超过保留期的记录，实际删除由应用账号在租户事务内执行。
func (s *DueStore) ListEnded(ctx context.Context, shard int, before time.Time, limit int) ([]biz.EndedRef, error) {
	var rows []biz.EndedRef
	err := s.scan(ctx, func(tx *gorm.DB) error {
		rows = nil
		return tx.Raw(`SELECT id, tenant_id, ended_at FROM timer WHERE shard=? AND state<>'pending' AND ended_at<?
     ORDER BY ended_at LIMIT ?`, shard, before, limit).Scan(&rows).Error
	})
	return rows, err
}

// CountPending 统计一个分片未结束的行，供监控抓取。
func (s *DueStore) CountPending(ctx context.Context, shard int) (int64, error) {
	var n int64
	err := s.scan(ctx, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT count(*) FROM timer WHERE shard=? AND state='pending'`, shard).Scan(&n).Error
	})
	return n, err
}
