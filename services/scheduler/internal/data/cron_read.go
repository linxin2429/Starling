package data

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

type scheduleRow struct {
	ID, TenantID, CursorID                              uuid.UUID
	Origin, Owner, TimerKey                             string
	Revision                                            int64
	State                                               biz.CronState
	StartAt                                             *time.Time
	ScheduledAt                                         time.Time
	Expression, TimeZone                                string
	TZDBVersion                                         string `gorm:"column:tzdb_version"`
	MisfirePolicy                                       biz.Policy
	Payload                                             []byte
	TraceParent, Fault                                  string
	LastSeq, SettledSeq                                 int64
	NextAt                                              *time.Time
	PendingID                                           uuid.UUID
	PendingSeq, PendingRevision                         int64
	PendingFireAt, PendingScheduledAt, PendingDecidedAt time.Time
	PendingPayload                                      []byte
	PendingTraceParent                                  string
	PendingTZDBVersion                                  string `gorm:"column:pending_tzdb_version"`
	PendingOffsetSeconds                                int
	RetryAt                                             time.Time
	Attempts                                            int
	SampledAt                                           time.Time
}

func utc(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	return new(t.UTC())
}

func (r *scheduleRow) model() *biz.CronSchedule {
	p := &biz.CronSchedule{
		CronKey: biz.CronKey{TenantID: r.TenantID, Owner: r.Owner, Name: r.TimerKey, System: r.Origin == "system"},
		Definition: biz.Definition{
			Revision: r.Revision, Expression: r.Expression, TimeZone: r.TimeZone, TZDBVersion: r.TZDBVersion,
			Policy: r.MisfirePolicy, StartAt: utc(r.StartAt), Payload: r.Payload, TraceParent: r.TraceParent,
		},
		ID: r.ID, State: r.State, Fault: r.Fault, ScheduledAt: r.ScheduledAt.UTC(), CursorID: r.CursorID,
		LastSeq: r.LastSeq, SettledSeq: r.SettledSeq, NextAt: utc(r.NextAt),
	}
	if r.PendingID != uuid.Nil {
		p.Pending = &biz.Snapshot{
			ID: r.PendingID, Seq: r.PendingSeq, Revision: r.PendingRevision, FireAt: r.PendingFireAt.UTC(),
			ScheduledAt: r.PendingScheduledAt.UTC(), DecidedAt: r.PendingDecidedAt.UTC(),
			Payload: r.PendingPayload, TraceParent: r.PendingTraceParent, TZDBVersion: r.PendingTZDBVersion,
			Offset: r.PendingOffsetSeconds, RetryAt: r.RetryAt.UTC(), Attempts: r.Attempts,
		}
	}
	return p
}

func origin(k biz.CronKey) string {
	if k.System {
		return "system"
	}
	return "business"
}

const cronColumns = `
  s.id, s.tenant_id, s.origin, s.owner, s.timer_key, s.revision, s.state, s.start_at,
  s.scheduled_at, s.expression, s.time_zone, s.tzdb_version, s.misfire_policy, s.fault`

const cursorColumns = `
  c.id AS cursor_id, c.last_seq, c.settled_seq, c.next_at, c.pending_id, c.pending_seq,
  c.pending_revision, c.pending_fire_at, c.pending_scheduled_at, c.pending_decided_at,
  c.pending_tzdb_version, c.pending_offset_seconds, c.retry_at, c.attempts`

const scheduleIdentity = `
  WHERE s.tenant_id = ? AND s.owner = ? AND s.origin = ? AND s.timer_key = ?`

const joinCron = ` JOIN cron_cursor c ON c.tenant_id = s.tenant_id AND c.schedule_id = s.id`

const readCronSQL = `SELECT ` + cronColumns + `,` + cursorColumns + `
  FROM cron_schedule s` + joinCron + scheduleIdentity

// 先物化并锁定定义，再访问游标。并发首次创建仍由业务唯一键裁决。
const lockCronSQL = `WITH locked AS MATERIALIZED (
  SELECT ` + cronColumns + `, s.payload, s.trace_parent FROM cron_schedule s` + scheduleIdentity + ` FOR UPDATE OF s
) SELECT ` + cronColumns + `,` + cursorColumns + `, s.payload, s.trace_parent, c.pending_payload, c.pending_trace_parent
  FROM locked s` + joinCron + ` FOR UPDATE OF c`

const lockCandidatesSQL = `WITH locked AS MATERIALIZED (
  SELECT ` + cronColumns + `, s.payload, s.trace_parent FROM cron_schedule s
  WHERE s.tenant_id = ? AND s.id = ANY(?::uuid[]) ORDER BY s.id FOR UPDATE OF s SKIP LOCKED
) SELECT ` + cronColumns + `,` + cursorColumns + `,
    s.payload, s.trace_parent, c.pending_payload, c.pending_trace_parent,
    (SELECT clock_timestamp()) AS sampled_at
  FROM locked s` + joinCron + ` ORDER BY c.id FOR UPDATE OF c SKIP LOCKED`

// LockCron 按复合身份锁定当前租户的完整定义及进度。
func (s *Store) LockCron(ctx context.Context, k biz.CronKey) (*biz.CronSchedule, error) {
	return s.find(ctx, k, lockCronSQL)
}

// ReadCron 用一个主库快照查询，不读取活动或待发载荷和追踪内容。
func (s *Store) ReadCron(ctx context.Context, k biz.CronKey) (*biz.CronSchedule, error) {
	return s.find(ctx, k, readCronSQL)
}

func (s *Store) find(ctx context.Context, key biz.CronKey, stmt string) (*biz.CronSchedule, error) {
	tx, err := s.tenantTx(ctx, key.TenantID)
	if err != nil {
		return nil, err
	}
	var row scheduleRow
	r := tx.Raw(stmt, key.TenantID, key.Owner, origin(key), key.Name).Scan(&row)
	if r.Error != nil || r.RowsAffected == 0 {
		return nil, db.MapError(r.Error)
	}
	return row.model(), nil
}

const readCandidatesSQL = `SELECT ` + cronColumns + `,` + cursorColumns + `
  FROM cron_schedule s` + joinCron + ` WHERE s.tenant_id = ? AND s.id = ANY(?::uuid[])`

// ReadCandidates 只读预计算所需的定义和当前水位，不加载业务载荷。
func (s *Store) ReadCandidates(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) ([]*biz.CronSchedule, error) {
	plans, _, err := s.candidates(ctx, tenant, ids, readCandidatesSQL)
	return plans, err
}

// LockCandidates 以租户和计划 ID 批量加锁。同一 SQL 的非相关子查询只取一次主库时间。
// 繁忙的定义或游标留给下一轮，未锁到任何行时不返回时钟样本。
func (s *Store) LockCandidates(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (
	[]*biz.CronSchedule, time.Time, error,
) {
	return s.candidates(ctx, tenant, ids, lockCandidatesSQL)
}

func (s *Store) candidates(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID, stmt string) (
	[]*biz.CronSchedule, time.Time, error,
) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return nil, time.Time{}, err
	}
	var rows []scheduleRow
	if err := tx.Raw(stmt, tenant, db.Array(ids)).Scan(&rows).Error; err != nil {
		return nil, time.Time{}, db.MapError(err)
	}
	if len(rows) == 0 {
		return nil, time.Time{}, nil
	}
	plans := make([]*biz.CronSchedule, len(rows))
	for i := range rows {
		plans[i] = rows[i].model()
	}
	return plans, rows[0].SampledAt.UTC(), nil
}

// 在首页签发游标前，按同一快照核验整个待查前缀，避免跨 UTC 日界时把未来分区内已提交的行误报为缺失。
// 后续页继续沿用首页的已决上界，不能因后来提交的尾行而使既有游标失效。
const historySQL = `
WITH head AS MATERIALIZED (
  SELECT s.id, c.settled_seq, ?::bigint IS NULL AND EXISTS (
    SELECT 1 FROM cron_occurrence x
    WHERE x.tenant_id = s.tenant_id AND x.schedule_id = s.id AND x.shard = s.shard
      AND x.created_at >= ? AND x.seq > ? AND x.seq <= c.settled_seq
  ) AS beyond_window
  FROM cron_schedule s` + joinCron + scheduleIdentity + `
)
SELECT h.settled_seq, h.beyond_window, o.id, o.seq, o.cron_revision, o.tzdb_version, o.decided_at, o.fire_at,
       o.scheduled_at, o.published_at, o.utc_offset_seconds, o.from_at, o.to_at, o.reason
FROM head h LEFT JOIN LATERAL (
   SELECT id, seq, cron_revision, tzdb_version, decided_at, fire_at, scheduled_at,
          published_at, utc_offset_seconds, from_at, to_at, reason
   FROM cron_occurrence WHERE tenant_id = ? AND schedule_id = h.id AND created_at >= ? AND created_at < ?
     AND seq > ? AND seq <= LEAST(h.settled_seq, ?::bigint)
   ORDER BY seq LIMIT ?
) o ON true ORDER BY o.seq`

type historyRow struct {
	SettledSeq                                  int64
	BeyondWindow                                bool
	ID                                          uuid.UUID
	Seq, CronRevision                           int64
	TZDBVersion                                 string `gorm:"column:tzdb_version"`
	DecidedAt, ScheduledAt, FireAt, PublishedAt time.Time
	UTCOffsetSeconds                            int `gorm:"column:utc_offset_seconds"`
	FromAt, ToAt                                time.Time
	Reason                                      biz.GapReason
}

func historyArgs(w biz.CronRange) []any {
	return []any{
		w.ThroughSeq, w.To, w.AfterSeq, w.TenantID, w.Owner, "business", w.Name, w.TenantID,
		w.From, w.To, w.AfterSeq, w.ThroughSeq, w.Limit,
	}
}

// History 从同一快照读取水位与跨月终态。LEFT JOIN 保留“前缀非空但明细已过期”的水位。
func (s *Store) History(ctx context.Context, w biz.CronRange) (int64, []biz.Occurrence, error) {
	tx, err := s.tenantTx(ctx, w.TenantID)
	if err != nil {
		return 0, nil, err
	}
	var rows []historyRow
	result := tx.Raw(historySQL, historyArgs(w)...).Scan(&rows)
	if result.Error != nil {
		return 0, nil, db.MapError(result.Error)
	}
	if len(rows) == 0 {
		return 0, nil, errorx.NotFound(errorx.ReasonNotFound, "周期计划不存在")
	}
	if rows[0].BeyondWindow {
		return 0, nil, biz.ErrUnavailable
	}
	records := make([]biz.Occurrence, 0, len(rows))
	for i := range rows {
		r := &rows[i]
		if r.ID != uuid.Nil {
			records = append(records, biz.Occurrence{
				ID: r.ID, Seq: r.Seq, Revision: r.CronRevision, TZDBVersion: r.TZDBVersion,
				DecidedAt: r.DecidedAt.UTC(), ScheduledAt: r.ScheduledAt.UTC(), FireAt: r.FireAt.UTC(),
				PublishedAt: r.PublishedAt.UTC(), Offset: r.UTCOffsetSeconds, Reason: r.Reason,
				From: r.FromAt.UTC(), To: r.ToAt.UTC(),
			})
		}
	}
	return rows[0].SettledSeq, records, nil
}
