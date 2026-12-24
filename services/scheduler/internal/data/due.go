package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// DueStore 只通过平台账号执行分片读操作和到期标记（PG-28）。
type DueStore struct{ pool *db.DB }

// NewDueStore 绑定独立的平台连接池，避免平台任务挤占登记连接。
func NewDueStore(pool *db.DB) *DueStore { return &DueStore{pool: pool} }

func (s *DueStore) scan(ctx context.Context, fn func(*gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	return s.pool.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return db.MapError(fn(s.pool.Conn(ctx)))
	}, db.ReadOnly())
}

const dueSQL = `
SELECT id, tenant_id, owner, kind, timer_key, shard, version, state, fire_id, fire_at,
       scheduled_at, payload, trace_parent, updated_at
FROM timer WHERE shard = ? AND state = 'pending' AND fire_at <= ?`

const dueOrderSQL = ` ORDER BY fire_at, id LIMIT ?`

// ListDue 读取同一截止时间下的一页，按部分索引的 (fire_at, id) 继续翻页。
func (s *DueStore) ListDue(ctx context.Context, shard int, cutoff time.Time, after biz.Cursor,
	limit int,
) ([]*biz.Timer, error) {
	var rows []timerRow
	err := s.scan(ctx, func(tx *gorm.DB) error {
		rows = nil
		if after.ID == uuid.Nil {
			return tx.Raw(dueSQL+dueOrderSQL, shard, cutoff, limit).Scan(&rows).Error
		}
		return tx.Raw(dueSQL+` AND (fire_at, id) > (?, ?)`+dueOrderSQL,
			shard, cutoff, after.FireAt, after.ID, limit).Scan(&rows).Error
	})
	if err != nil {
		return nil, err
	}
	return timers(rows), nil
}

// NextFireTime 查找分片中最早的未结束行，空分片返回 false。
func (s *DueStore) NextFireTime(ctx context.Context, shard int) (time.Time, bool, error) {
	var row struct {
		FireAt time.Time `gorm:"column:fire_at"`
	}
	var found bool
	err := s.scan(ctx, func(tx *gorm.DB) error {
		result := tx.Raw(
			`SELECT fire_at FROM timer WHERE shard=? AND state='pending' ORDER BY fire_at,id LIMIT 1`, shard).
			Scan(&row)
		found = result.RowsAffected > 0
		return result.Error
	})
	return row.FireAt.UTC(), found, err
}

const markSQL = `
WITH locked AS (
   SELECT t.id FROM timer t
   JOIN unnest(?::uuid[], ?::uuid[]) AS f(id, fire_id) ON t.id = f.id AND t.fire_id = f.fire_id
   WHERE t.state='pending' FOR UPDATE OF t SKIP LOCKED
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
