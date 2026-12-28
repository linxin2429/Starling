package pg

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// ErrScanLeaseLost 标记已领取的计划、窗口或巡检页失效。单纯等待来源水位不属于失租。
var ErrScanLeaseLost = errors.New("扫描租约已失效")

// 同一代已主动释放的租约可能来自成功提交后的应答重试，单独按暂缓处理。
func scanLeaseLost(actual, expected int64, until, now time.Time) bool {
	return actual != expected || (!until.IsZero() && !until.After(now))
}

func checkScanLease(result *gorm.DB) error {
	if result.Error == nil && result.RowsAffected == 0 {
		return biz.ErrIngestPending.WithCause(ErrScanLeaseLost)
	}
	return aggregateCAS(result)
}

// Due 是跨租户只读池可见的最小候选索引。不能在此查询设备或授权信息。
type Due struct {
	TenantID, ID  uuid.UUID
	NextAttemptAt time.Time
}

// DueSchedules 按下次尝试时刻轮转。审计失败时不能带出候选。
func (c *Control) DueSchedules(ctx context.Context, after Due) ([]Due, error) {
	now := c.Clock.Now().UTC()
	var out []Due
	const q = `SELECT tenant_id,id,next_attempt_at FROM rollup_schedule WHERE next_attempt_at<=?
 AND (next_attempt_at,tenant_id,id)>(?,?,?) ORDER BY next_attempt_at,tenant_id,id LIMIT 100`
	err := c.Platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return c.Platform.Conn(ctx).Raw(q, now, after.NextAttemptAt, after.TenantID, after.ID).Scan(&out).Error
	}, db.ReadOnly())
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	if len(out) > 0 {
		if err := c.platformAudit(ctx, "rollup_schedule", "dispatched", int64(len(out))); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (c *Control) platformAudit(ctx context.Context, entity, action string, n int64) error {
	p := uuid.MustParse(audit.PlatformTenantID)
	actor := audit.SystemActor("data")
	entry := audit.Entry{
		TenantID: p.String(), Entity: entity, Action: action, Actor: &actor,
		ResourceType: "data.iot/AnalyticsOperation", ResourceName: "analyticsOperations/" + entity,
		New: &datav1.AnalyticsAuditSummary{ResourceId: idgen.NewString(), ItemCount: n, State: action},
	}
	return c.withTenant(ctx, p, func(tx *gorm.DB) error { return c.Audit.Record(ctx, tx, entry) })
}

const scheduleFields = `id,tenant_id,request_id,state,desired_enabled,minute,revision,settled_seq,wake_seq,
 start_time,reconcile_at,lease_version,lease_until,attempts`

func lockSchedule(tx *gorm.DB, tenant uuid.UUID) (rollup.Schedule, error) {
	var s rollup.Schedule
	const q = `SELECT ` + scheduleFields + ` FROM rollup_schedule WHERE tenant_id=? FOR UPDATE`
	err := tx.Raw(q, tenant).Scan(&s).Error
	return s, err
}

// ClaimSchedule 只在跨租户池发现后以本租户事务领取。回退后仍允许领取停用意图。
func (c *Control) ClaimSchedule(ctx context.Context, tenant uuid.UUID, allowEnabled bool) (rollup.Schedule, error) {
	var s rollup.Schedule
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		now := c.Clock.Now().UTC()
		const q = `UPDATE rollup_schedule SET lease_until=?,lease_version=lease_version+1,next_attempt_at=?,
   updated_at=?,updated_by='system:data' WHERE tenant_id=? AND next_attempt_at<=?
   AND (lease_until IS NULL OR lease_until<=?) AND state<>'frozen'
   AND (? OR NOT desired_enabled) RETURNING ` + scheduleFields
		until := now.Add(90 * time.Second)
		return tx.Raw(q, until, until, now, tenant, now, now, allowEnabled).Scan(&s).Error
	})
	return s, err
}

func putOccurrence(tx *gorm.DB, s rollup.Schedule, o rollup.Occurrence, now time.Time, hint bool) error {
	var fire, gap, settled, missing any
	state := "hint"
	if !hint {
		state, settled = "published", now
	}
	if o.FireID != uuid.Nil {
		fire = o.FireID
	} else {
		state, gap = "gap", o.GapEnd
	}
	if o.MissingEnd != 0 {
		missing = o.MissingEnd
	}
	const q = `INSERT INTO rollup_occurrence(id,tenant_id,schedule_id,seq,cron_revision,fire_id,fire_time,gap_end,
 missing_end,state,settled_at,created_at,updated_at)
 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(tenant_id,schedule_id,seq) DO UPDATE
 SET state=excluded.state,settled_at=excluded.settled_at,updated_at=excluded.updated_at
 WHERE rollup_occurrence.cron_revision=excluded.cron_revision
 AND rollup_occurrence.fire_id IS NOT DISTINCT FROM excluded.fire_id
 AND rollup_occurrence.fire_time=excluded.fire_time
 AND rollup_occurrence.gap_end IS NOT DISTINCT FROM excluded.gap_end
 AND rollup_occurrence.missing_end IS NOT DISTINCT FROM excluded.missing_end`
	r := tx.Exec(q, idgen.New(), s.TenantID, s.ID, o.Seq, o.Revision, fire, o.FireTime, gap, missing, state,
		settled, now, now)
	if e, ok := errors.AsType[*pgconn.PgError](r.Error); ok && e.Code == "23505" {
		return rollup.ErrConflict
	}
	if r.Error == nil && r.RowsAffected != 1 {
		return rollup.ErrConflict
	}
	return r.Error
}

// Hint 只持久化唤醒凭据，重复序号必须完全相同。旧修订和已定案提示直接忽略。
func (c *Control) Hint(ctx context.Context, tenant, key uuid.UUID, o rollup.Occurrence) error {
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		s, err := lockSchedule(tx, tenant)
		if err != nil {
			return err
		}
		if s.ID != key || s.ID == uuid.Nil || s.Revision < o.Revision || !rollup.ValidAt(o.FireTime, s.Minute) {
			return rollup.ErrConflict
		}
		if o.Revision < s.Revision || o.Seq <= s.SettledSeq || !s.DesiredEnabled || s.State == "frozen" {
			return nil
		}
		now := c.Clock.Now().UTC()
		if o.FireTime.After(now) || o.FireTime.Before(s.StartTime) {
			return rollup.ErrConflict
		}
		if err := putOccurrence(tx, s, o, now, true); err != nil {
			return err
		}
		return tx.Exec(`UPDATE rollup_schedule SET wake_seq=greatest(wake_seq,?),reconcile_at=?,next_attempt_at=?,
   updated_at=? WHERE tenant_id=? AND id=?`, o.Seq, now, now, now, tenant, key).Error
	})
}

func settleRecords(tx *gorm.DB, s rollup.Schedule, sync rollup.Sync, now time.Time) (time.Time, time.Time, error) {
	var first, last time.Time
	for _, o := range sync.Occurrences {
		if o.MissingEnd != 0 {
			// 发生历史已截断时，先将该区间落成不可冒充已发布的缺口记录。
			o.Revision = s.Revision
			o.FireTime = s.StartTime
			o.GapEnd = now.Add(time.Microsecond)
			if err := tx.Exec(`DELETE FROM rollup_occurrence WHERE tenant_id=? AND schedule_id=?
    AND seq BETWEEN ? AND ? AND state='hint'`, s.TenantID, s.ID, o.Seq, o.MissingEnd).Error; err != nil {
				return first, last, err
			}
		}
		if err := putOccurrence(tx, s, o, now, false); err != nil {
			return first, last, err
		}
		if o.Revision != s.Revision || !s.DesiredEnabled {
			continue
		}
		end := o.FireTime
		if !o.GapEnd.IsZero() {
			end = rollup.LastScheduled(o.GapEnd.Add(-time.Microsecond), s.Minute)
		}
		if end.Before(s.StartTime) {
			continue
		}
		if first.IsZero() || first.After(o.FireTime) {
			first = o.FireTime
		}
		if last.Before(end) {
			last = end
		}
	}
	return first, last, nil
}

func settleFailed(tx *gorm.DB, s rollup.Schedule, now time.Time, cause error) error {
	state := s.State
	next := now.Add(rollup.Backoff(s.Attempts))
	if errors.Is(cause, rollup.ErrConflict) {
		state = "frozen"
		next = now.Add(3650 * 24 * time.Hour)
	}
	return tx.Exec(`UPDATE rollup_schedule SET state=?,attempts=attempts+1,next_attempt_at=?,lease_until=NULL,
 updated_at=?
 WHERE tenant_id=? AND id=?`, state, next, now, s.TenantID, s.ID).Error
}

// 仅在旧待发和缺口均已核对后解除停用轮询。核销中不安排窗口。
func nextReconcile(s rollup.Schedule, now time.Time, pending bool) (string, time.Time, time.Time) {
	next, reconcile := now.Add(5*time.Second), s.ReconcileAt
	if pending {
		reconcile = now
	} else if s.Due(now) {
		reconcile = now.Add(10 * time.Minute)
	}
	switch {
	case s.DesiredEnabled:
		return rollup.Active, next, reconcile
	case pending:
		return "disabling", next, reconcile
	default:
		return rollup.Disabled, now.Add(24 * time.Hour), reconcile
	}
}

// SettleSchedule 在同一租户事务中提交发生、缺口、待安排边界及已定案连续前缀。
func (c *Control) SettleSchedule(ctx context.Context, s rollup.Schedule, sync rollup.Sync, cause error) error {
	return c.withTenant(ctx, s.TenantID, func(tx *gorm.DB) error {
		cur, err := lockSchedule(tx, s.TenantID)
		if err != nil {
			return err
		}
		now := c.Clock.Now().UTC()
		if scanLeaseLost(cur.LeaseVersion, s.LeaseVersion, cur.LeaseUntil, now) {
			return biz.ErrIngestPending.WithCause(ErrScanLeaseLost)
		}
		if cur.ID != s.ID || cur.Revision != s.Revision || cur.LeaseUntil.IsZero() {
			return biz.ErrIngestPending
		}
		if cause != nil {
			return settleFailed(tx, s, now, cause)
		}
		seq, err := s.Verify(sync, now)
		if err != nil {
			return err
		}
		first, last, err := settleRecords(tx, s, sync, now)
		if err != nil {
			return err
		}
		state, next, reconcile := nextReconcile(s, now, sync.More || cur.WakeSeq > seq)
		const q = `UPDATE rollup_schedule SET state=?,settled_seq=?,reconcile_at=?,next_attempt_at=?,
  pending_from=least(pending_from,?),pending_until=greatest(pending_until,?),attempts=0,
  lease_until=NULL,updated_at=? WHERE tenant_id=? AND id=? AND lease_version=? AND lease_until>?`
		return checkScanLease(tx.Exec(q, state, seq, reconcile, next, optionalTime(first), optionalTime(last), now,
			s.TenantID, s.ID, s.LeaseVersion, c.Clock.Now()))
	})
}

// EnablingPlan 仅取当前已核实计划下最久未计数的一份策略。
func (c *Control) EnablingPlan(ctx context.Context, s rollup.Schedule) (rollup.Plan, error) {
	var out rollup.Plan
	err := c.withTenant(ctx, s.TenantID, func(tx *gorm.DB) error {
		const q = `SELECT ` + planFields + ` FROM rollup_policy WHERE tenant_id=? AND schedule_id=? AND
 state='enabling'
  AND EXISTS(SELECT 1 FROM rollup_schedule WHERE tenant_id=? AND id=? AND state='active' AND revision=?)
  ORDER BY updated_at,id LIMIT 1`
		var row policyRow
		if err := tx.Raw(q, s.TenantID, s.ID, s.TenantID, s.ID, s.Revision).Scan(&row).Error; err != nil {
			return err
		}
		if row.ID == uuid.Nil {
			return nil
		}
		var err error
		out, err = row.plan()
		if err != nil {
			return err
		}
		if out.Grant.TenantID != s.TenantID {
			return biz.ErrPermissionDenied
		}
		return nil
	})
	return out, err
}

// RetryCount 仅对本次读到的计数页重排。旧请求的失败不能复位已提交的新页或新修订。
func (c *Control) RetryCount(ctx context.Context, p rollup.Plan, restart bool) error {
	tenant := p.Grant.TenantID
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const q = `UPDATE rollup_policy SET device_count=CASE WHEN ? THEN 0 ELSE device_count END,
 count_token=CASE WHEN ? THEN '' ELSE count_token END,updated_at=?,updated_by='system:data'
 WHERE tenant_id=? AND id=? AND schedule_id=? AND state='enabling' AND revision=?
 AND count_token=? AND device_count=?`
		return aggregateCAS(tx.Exec(q, restart, restart, c.Clock.Now().UTC(), tenant, p.ID, p.ScheduleID,
			p.Revision, p.CountToken, p.DeviceCount))
	})
}

// Counted 每页持锁复核策略修订与原设备令牌。只有核对末页并成功预留序列才能进入 ACTIVE。
func (c *Control) Counted(ctx context.Context, p rollup.Plan, n int, next string) error {
	tenant := p.Grant.TenantID
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		now := c.Clock.Now().UTC().Truncate(time.Microsecond)
		s, err := lockSchedule(tx, tenant)
		if err != nil {
			return err
		}
		cur, err := lockedPolicy(tx, tenant, p.ID)
		if err != nil {
			return err
		}
		if s.State != rollup.Active || s.ID != p.ScheduleID || cur.State != rollup.Enabling ||
			cur.Revision != p.Revision ||
			cur.CountToken != p.CountToken || n < 0 || n > 1000 {
			return biz.ErrIngestPending
		}
		count := cur.DeviceCount + int64(n)
		size := count * int64(len(cur.Paths))
		if size > int64(c.MaxSeries) || count > 100000 {
			return biz.ErrQuotaExceeded
		}
		if next != "" {
			return tx.Exec(`UPDATE rollup_policy SET device_count=?,count_token=?,updated_at=?,
 updated_by='system:data'
    WHERE tenant_id=? AND id=?`, count, next, now, tenant, p.ID).Error
		}
		if _, err = c.reserve(tx, tenant, 0, size, "system:data", now); err != nil {
			return err
		}
		h, d := rollup.Boundary(now, time.Hour), rollup.Boundary(now, 24*time.Hour)
		const q = `UPDATE rollup_policy SET state='active',activated_at=?,hour_start=?,day_start=?,hour_through=?,
  day_through=?,device_count=?,count_token='',series_count=?,updated_at=?,updated_by='system:data'
  WHERE tenant_id=? AND id=?`
		return tx.Exec(q, now, h, d, h, d, count, size, now, tenant, p.ID).Error
	})
}

// Suspend 明确失权或超额时整产品暂停，释放预留；后续运行不能自动代为续权。
func (c *Control) Suspend(ctx context.Context, p rollup.Plan, reason string) error {
	if reason != errorx.ReasonQuotaExceeded && reason != errorx.ReasonPermissionDenied {
		return biz.ErrUnavailable
	}
	tenant := p.Grant.TenantID
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		now := c.Clock.Now().UTC()
		if _, err := lockSchedule(tx, tenant); err != nil {
			return err
		}
		cur, err := lockedPolicy(tx, tenant, p.ID)
		if err != nil {
			return err
		}
		if !cur.Reserved() || cur.Revision != p.Revision {
			return nil
		}
		count, err := c.reserve(tx, tenant, -1, -cur.SeriesCount, "system:data", now)
		if err != nil {
			return err
		}
		const q = `UPDATE rollup_policy SET state='suspended',series_count=0,count_token='',updated_at=?,
    updated_by='system:data',error_reason=? WHERE tenant_id=? AND id=?`
		if err := tx.Exec(q, now, reason, tenant, p.ID).Error; err != nil {
			return err
		}
		if err := invalidatePolicy(tx, tenant, p.ID, now); err != nil {
			return err
		}
		if err := switchSchedule(tx, tenant, count, now); err != nil {
			return err
		}
		updated := cur.Policy
		updated.State, updated.SeriesCount, updated.ErrorReason = rollup.Suspended, 0, reason
		return c.auditPolicy(ctx, tx, tenant, cur.Policy, updated)
	})
}
