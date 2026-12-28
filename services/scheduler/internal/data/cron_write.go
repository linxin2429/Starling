package data

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func affected(r *gorm.DB, count int64) error {
	if r.Error != nil {
		return db.MapError(r.Error)
	}
	if r.RowsAffected != count {
		return errors.New("scheduler: 调度器写回行数与锁定行数不符")
	}
	return nil
}

// SaveCron 保持统一锁序。新建时唯一冲突交由外层回滚重试，更新时调用者已锁住定义和游标。
// 同一批的租户、操作者和数据库时间相同，不能把上一轮重试的快照混入本轮。
func (s *Store) SaveCron(ctx context.Context, writes []*biz.CronWrite, limit int64) error {
	if len(writes) == 0 {
		return nil
	}
	first := writes[0]
	tenant := first.Plan.TenantID
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return err
	}
	return applyWrites(tx, writes, limit)
}

func applyWrites(tx *gorm.DB, writes []*biz.CronWrite, limit int64) error {
	first := writes[0]
	tenant := first.Plan.TenantID
	actor := "system:" + first.Actor
	cursors := make([]*biz.CronSchedule, 0, len(writes))
	var records []occurrenceRow
	counts := make(map[string]int64)
	for _, w := range writes {
		if w.Plan.TenantID != tenant || w.Actor != first.Actor || !w.At.Equal(first.At) {
			return db.ErrTenantMismatch
		}
		if w.UpdateDefinition {
			if err := saveDefinition(tx, w, actor); err != nil {
				return err
			}
		}
		if !w.Create {
			cursors = append(cursors, w.Plan)
		}
		if w.CapacityDelta != 0 {
			counts[w.Plan.Owner] += int64(w.CapacityDelta)
		}
		if w.Record != nil {
			records = append(records, terminal(w, actor))
		}
	}
	if err := updateCursors(tx, cursors, first.At, actor); err != nil {
		return err
	}
	if err := moveCapacity(tx, tenant, counts, limit, first.At, actor); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	// PostgreSQL 对缺失月份也返回 check_violation。终态由调度器生成，
	// 分区缺失不能误报为调用方参数有误，必须保留待发并允许恢复后重试。
	r := tx.Table("cron_occurrence").Create(&records)
	if db.SQLState(r.Error) == db.SQLStateCheckViolation {
		return biz.ErrUnavailable.WithCause(r.Error)
	}
	return affected(r, int64(len(records)))
}

const insertPlanSQL = `INSERT INTO cron_schedule
  (revision, state, start_at, scheduled_at, expression, time_zone, tzdb_version, misfire_policy, payload,
   trace_parent, fault, blocked_at, updated_at, updated_by, tenant_id, id, owner, origin, timer_key, shard,
   created_at, created_by)
  VALUES (?, ?, ?, ?, NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, ''), NULLIF(?, ''), ?,
          NULLIF(?, ''), NULLIF(?, ''), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT (tenant_id, owner, origin, timer_key) DO NOTHING`

const updatePlanSQL = `UPDATE cron_schedule SET revision = ?, state = ?, start_at = ?, scheduled_at = ?,
  expression = NULLIF(?, ''), time_zone = NULLIF(?, ''), tzdb_version = NULLIF(?, ''), misfire_policy = NULLIF(?, ''),
  payload = ?, trace_parent = NULLIF(?, ''), fault = NULLIF(?, ''), blocked_at = ?, updated_at = ?, updated_by = ?
  WHERE tenant_id = ? AND id = ? AND owner = ? AND origin = ? AND timer_key = ? AND shard = ?`

const insertCursorSQL = `INSERT INTO cron_cursor
  (id, tenant_id, schedule_id, shard, last_seq, settled_seq, next_at, wake_at, attempts,
   created_at, created_by, updated_at, updated_by)
  VALUES (?, ?, ?, ?, 0, 0, ?, ?, 0, ?, ?, ?, ?)`

func nonNilBytes(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

func saveDefinition(tx *gorm.DB, w *biz.CronWrite, actor string) error {
	p := w.Plan
	var scheduled, blocked *time.Time
	var payload []byte
	if p.State != biz.Disabled {
		payload, scheduled = nonNilBytes(p.Payload), &p.ScheduledAt
	}
	if p.State == biz.Blocked {
		blocked = &w.At
	}
	args := [22]any{
		p.Revision, string(p.State), p.StartAt, scheduled, p.Expression, p.TimeZone, p.TZDBVersion,
		string(p.Policy), payload, p.TraceParent, p.Fault, blocked, w.At, actor,
		p.TenantID, p.ID, p.Owner, origin(p.CronKey), p.Name, p.Shard(),
	}
	if !w.Create {
		return affected(tx.Exec(updatePlanSQL, args[:20]...), 1)
	}
	args[20], args[21] = w.At, actor
	r := tx.Exec(insertPlanSQL, args[:]...)
	if r.Error != nil {
		return db.MapError(r.Error)
	}
	if r.RowsAffected == 0 {
		return biz.ErrConcurrentCreate
	}
	return affected(tx.Exec(insertCursorSQL, p.CursorID, p.TenantID, p.ID, p.Shard(), p.NextAt, p.NextAt,
		w.At, actor, w.At, actor), 1)
}

const updateCursorsSQL = `
UPDATE cron_cursor c SET last_seq = b.last_seq, settled_seq = b.settled_seq,
  next_at = b.next_at, wake_at = coalesce(b.retry_at, b.next_at), pending_id = b.pending_id,
  pending_seq = b.seq, pending_revision = b.revision, pending_fire_at = b.fire_at,
  pending_scheduled_at = b.scheduled_at, pending_decided_at = b.decided_at,
  pending_payload = b.payload, pending_trace_parent = NULLIF(b.trace_parent, ''),
  pending_tzdb_version = b.tzdb_version, pending_offset_seconds = b.offset_seconds,
  retry_at = b.retry_at, attempts = b.attempts, updated_at = ?, updated_by = ?
FROM unnest(?::uuid[], ?::uuid[], ?::bigint[], ?::bigint[], ?::timestamptz[], ?::uuid[],
            ?::bigint[], ?::bigint[], ?::timestamptz[], ?::timestamptz[], ?::timestamptz[],
            ?::bytea[], ?::text[], ?::text[], ?::bigint[], ?::timestamptz[], ?::bigint[])
AS b(id, schedule_id, last_seq, settled_seq, next_at, pending_id, seq, revision, fire_at, scheduled_at,
     decided_at, payload, trace_parent, tzdb_version, offset_seconds, retry_at, attempts)
WHERE c.tenant_id = ? AND c.id = b.id AND c.schedule_id = b.schedule_id`

func updateCursors(tx *gorm.DB, plans []*biz.CronSchedule, at time.Time, actor string) error {
	n := len(plans)
	if n == 0 {
		return nil
	}
	cursor, schedule := make([]uuid.UUID, n), make([]uuid.UUID, n)
	last, settled := make([]int64, n), make([]int64, n)
	next := make([]*time.Time, n)
	ids := make([]*uuid.UUID, n)
	seq, rev := make([]*int64, n), make([]*int64, n)
	fire, scheduled, decided := make([]*time.Time, n), make([]*time.Time, n), make([]*time.Time, n)
	payload, trace, zone := make([][]byte, n), make([]string, n), make([]*string, n)
	offset, retry, attempts := make([]*int, n), make([]*time.Time, n), make([]int, n)
	for i, plan := range plans {
		cursor[i], schedule[i], last[i], settled[i] = plan.CursorID, plan.ID, plan.LastSeq, plan.SettledSeq
		next[i] = plan.NextAt
		if p := plan.Pending; p != nil {
			ids[i], seq[i], rev[i] = &p.ID, &p.Seq, &p.Revision
			fire[i], scheduled[i], decided[i] = &p.FireAt, &p.ScheduledAt, &p.DecidedAt
			payload[i], trace[i], zone[i] = nonNilBytes(p.Payload), p.TraceParent, &p.TZDBVersion
			offset[i], retry[i], attempts[i] = &p.Offset, &p.RetryAt, p.Attempts
		}
	}
	r := tx.Exec(updateCursorsSQL, at, actor, db.Array(cursor), db.Array(schedule), db.Array(last),
		db.Array(settled), db.Array(next), db.Array(ids), db.Array(seq), db.Array(rev), db.Array(fire),
		db.Array(scheduled), db.Array(decided), db.Array(payload), db.Array(trace), db.Array(zone),
		db.Array(offset), db.Array(retry), db.Array(attempts), plans[0].TenantID)
	return affected(r, int64(n))
}

func capacity(tx *gorm.DB, tenant uuid.UUID, owner string, delta, limit int64, at time.Time, actor string) error {
	if delta > 0 {
		err := tx.Exec(`INSERT INTO cron_capacity
		   (id, tenant_id, owner, held, created_at, updated_at, created_by, updated_by)
		   VALUES (?, ?, ?, 0, ?, ?, ?, ?) ON CONFLICT (tenant_id, owner) DO NOTHING`,
			idgen.NewV7At(at), tenant, owner, at, at, actor, actor).Error
		if err != nil {
			return db.MapError(err)
		}
	}
	r := tx.Exec(`UPDATE cron_capacity SET held = held + ?, updated_at = ?, updated_by = ?
		WHERE tenant_id = ? AND owner = ? AND held + ? >= 0 AND (?::bigint < 0 OR held + ? <= ?)`,
		delta, at, actor, tenant, owner, delta, delta, delta, limit)
	if r.Error == nil && delta > 0 && r.RowsAffected == 0 {
		return biz.QuotaError("cron_per_tenant", limit)
	}
	return affected(r, 1)
}

type occurrenceRow struct {
	ID, TenantID, ScheduleID         uuid.UUID
	Shard                            int
	Seq, CronRevision                int64
	Kind                             string
	TZDBVersion                      string `gorm:"column:tzdb_version"`
	DecidedAt                        time.Time
	FireAt, ScheduledAt, PublishedAt *time.Time
	UTCOffsetSeconds                 *int `gorm:"column:utc_offset_seconds"`
	FromAt, ToAt                     *time.Time
	Reason                           *string
	CreatedAt                        time.Time `gorm:"autoCreateTime:false"`
	UpdatedAt                        time.Time `gorm:"autoUpdateTime:false"`
	CreatedBy, UpdatedBy             string
}

func terminal(w *biz.CronWrite, actor string) occurrenceRow {
	p, o := w.Plan, w.Record
	row := occurrenceRow{
		ID: o.ID, TenantID: p.TenantID, ScheduleID: p.ID, Shard: p.Shard(), Seq: o.Seq,
		CronRevision: o.Revision, TZDBVersion: o.TZDBVersion, DecidedAt: o.DecidedAt,
		CreatedAt: w.At, UpdatedAt: w.At, CreatedBy: actor, UpdatedBy: actor,
	}
	if o.Reason == "" {
		row.Kind, row.UTCOffsetSeconds = "published", &o.Offset
		row.FireAt, row.ScheduledAt, row.PublishedAt = &o.FireAt, &o.ScheduledAt, &o.PublishedAt
	} else {
		row.Kind, row.FromAt, row.ToAt, row.Reason = "gap", &o.From, &o.To, new(string(o.Reason))
	}
	return row
}

func moveCapacity(tx *gorm.DB, tenant uuid.UUID, counts map[string]int64, limit int64,
	at time.Time, actor string,
) error {
	for _, owner := range slices.Sorted(maps.Keys(counts)) {
		if err := capacity(tx, tenant, owner, counts[owner], limit, at, actor); err != nil {
			return err
		}
	}
	return nil
}
