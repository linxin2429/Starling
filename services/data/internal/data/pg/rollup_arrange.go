package pg

import (
	"context"
	"encoding/json/v2"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

type scheduleProgress struct {
	PendingUntil, ScanUntil time.Time
	ScanCursor              uuid.UUID
}

func (p scheduleProgress) fire() time.Time {
	if !p.ScanUntil.IsZero() {
		return p.ScanUntil.UTC()
	}
	return p.PendingUntil.UTC()
}

func (p scheduleProgress) backlog() bool { return !p.ScanUntil.IsZero() && p.ScanCursor == uuid.Nil }

func listPlans(tx *gorm.DB, s rollup.Schedule, p scheduleProgress) ([]policyRow, error) {
	const base = `SELECT ` + planFields + ` FROM rollup_policy WHERE tenant_id=? AND schedule_id=? AND
 state='active'`
	var result []policyRow
	if p.backlog() {
		const q = base + ` AND (hour_through<? OR day_through<?) ORDER BY updated_at,id LIMIT 20 FOR UPDATE`
		end := p.fire()
		err := tx.Raw(q, s.TenantID, s.ID, end.Truncate(time.Hour), end.Truncate(24*time.Hour)).Scan(&result).Error
		return result, err
	}
	const q = base + ` AND id>? ORDER BY id LIMIT 20 FOR UPDATE`
	err := tx.Raw(q, s.TenantID, s.ID, p.ScanCursor).Scan(&result).Error
	return result, err
}

func insertWindows(tx *gorm.DB, s rollup.Schedule, p rollup.Plan, targets []rollup.Target, now time.Time) error {
	if len(targets) == 0 {
		return nil
	}
	const start = `INSERT INTO rollup_window(id,tenant_id,policy_id,product_id,granularity,window_start,
 paths,policy_revision,target_fire_at,state,next_attempt_at,created_at,updated_at) VALUES `
	const suffix = ` ON CONFLICT(tenant_id,policy_id,granularity,window_start) DO UPDATE
 SET target_fire_at=greatest(rollup_window.target_fire_at,excluded.target_fire_at),state='pending',
 attempts=0,next_attempt_at=excluded.next_attempt_at,updated_at=excluded.updated_at
 WHERE rollup_window.policy_revision=excluded.policy_revision
 AND rollup_window.target_fire_at<excluded.target_fire_at`
	paths, err := json.Marshal(p.Paths)
	if err != nil {
		return err
	}
	vals := make([]string, 0, len(targets))
	args := make([]any, 0, len(targets)*12)
	for _, target := range targets {
		vals = append(vals, "(?,?,?,?,?,?,?::jsonb,?,?,'pending',?,?,?)")
		args = append(args, idgen.New(), s.TenantID, p.ID, p.ProductID, target.Granularity, target.Start,
			paths, p.Revision,
			target.FireAt, now, now, now)
	}
	return tx.Exec(start+strings.Join(vals, ",")+suffix, args...).Error
}

func arrangePolicy(tx *gorm.DB, s rollup.Schedule, progress scheduleProgress, row policyRow, now time.Time) error {
	p, err := row.plan()
	if err != nil {
		return err
	}
	targets, h, d := p.Advance(progress.fire())
	if progress.backlog() {
		targets, h, d = p.Backfill(progress.fire())
	}
	if err := insertWindows(tx, s, p, targets, now); err != nil {
		return err
	}
	return tx.Exec(`UPDATE rollup_policy SET hour_through=?,day_through=?,updated_at=?,updated_by='system:data',
  gap_count=(SELECT count(id) FROM rollup_window WHERE tenant_id=? AND policy_id=? AND state='gap')
  WHERE tenant_id=? AND id=? AND revision=?`, h, d, now, s.TenantID, p.ID, s.TenantID, p.ID, p.Revision).Error
}

func advanceProgress(tx *gorm.DB, s rollup.Schedule, p scheduleProgress, rows []policyRow) error {
	if p.backlog() && len(rows) == 0 {
		// 计数页期间若来了较新的计划点，它另起一轮近期处理。
		const q = `UPDATE rollup_schedule SET scan_until=NULL,scan_cursor=NULL,
   pending_from=CASE WHEN pending_until>? THEN pending_until END,
   pending_until=CASE WHEN pending_until>? THEN pending_until END
   WHERE tenant_id=? AND id=?`
		return tx.Exec(q, p.fire(), p.fire(), s.TenantID, s.ID).Error
	}
	var cursor any
	if !p.backlog() && len(rows) == 20 {
		cursor = rows[len(rows)-1].ID
	}
	return tx.Exec("UPDATE rollup_schedule SET scan_until=?,scan_cursor=? WHERE tenant_id=? AND id=?",
		p.fire(), cursor, s.TenantID, s.ID).Error
}

// Arrange 每次最多 20 份策略，先写完整目标再推进连续产品边界。修复按单租户统一序号串行展开。
func (c *Control) Arrange(ctx context.Context, s rollup.Schedule) error {
	return c.withTenant(ctx, s.TenantID, func(tx *gorm.DB) error {
		cur, err := lockSchedule(tx, s.TenantID)
		if err != nil {
			return err
		}
		if cur.ID != s.ID || cur.Revision != s.Revision || cur.State != rollup.Active {
			return nil
		}
		now := c.Clock.Now().UTC()
		var p scheduleProgress
		const q = `SELECT pending_until,scan_until,scan_cursor FROM rollup_schedule WHERE tenant_id=? AND id=?`
		if err := tx.Raw(q, s.TenantID, s.ID).Scan(&p).Error; err != nil {
			return err
		}
		if !p.fire().IsZero() {
			if err := arrangePlans(tx, s, p, now); err != nil {
				return err
			}
		}
		if err := expandRepair(tx, s.TenantID, now); err != nil {
			return err
		}
		return retryWindows(tx, s.TenantID, now)
	})
}

// 依赖故障连续十二次时窗口会进入 GAP。近期计划可能已经越过该窗口，
// 仍要按原目标尝试恢复。保留原修复号和失败原因，直至新一代完整发布。
// 已确定过期、超限或覆盖不完整的窗口等待新的计划或有凭据的事故修复。
func retryWindows(tx *gorm.DB, tenant uuid.UUID, now time.Time) error {
	const retry = `WITH due AS (
 SELECT w.id FROM rollup_window w JOIN rollup_policy p
 ON p.tenant_id=w.tenant_id AND p.id=w.policy_id AND p.revision=w.policy_revision
 WHERE w.tenant_id=? AND p.state='active' AND w.state='gap'
 AND w.error_reason NOT IN ? AND w.attempts>=12 AND w.next_attempt_at<=?
 ORDER BY w.next_attempt_at,w.id LIMIT 20 FOR UPDATE OF w SKIP LOCKED)
 UPDATE rollup_window w SET state='pending',updated_at=?
 FROM due WHERE w.tenant_id=? AND w.id=due.id RETURNING w.policy_id`
	fixed := []string{
		biz.ErrQueryRangeExceeded.Reason(), biz.ErrQueryPointsExceeded.Reason(),
		biz.ErrCoverageIncomplete.Reason(),
	}
	var ids []uuid.UUID
	if err := tx.Raw(retry, tenant, fixed, now, now, tenant).Scan(&ids).Error; err != nil || len(ids) == 0 {
		return err
	}
	const refresh = `UPDATE rollup_policy p SET gap_count=(
 SELECT count(id) FROM rollup_window WHERE tenant_id=p.tenant_id AND policy_id=p.id AND state='gap'),
 updated_at=?,updated_by='system:data' WHERE tenant_id=? AND id IN ?`
	return tx.Exec(refresh, now, tenant, ids).Error
}

type repairIncident struct {
	ID        uuid.UUID
	RepairSeq int64
	Cursor    uuid.UUID
}

func expandRepair(tx *gorm.DB, tenant uuid.UUID, now time.Time) error {
	var inc repairIncident
	const head = `SELECT id,repair_seq,(repair_cursor->>'after')::uuid AS cursor
 FROM coverage_gap WHERE tenant_id=? AND state='repair' AND repair_seq IS NOT NULL
 ORDER BY repair_seq LIMIT 1 FOR UPDATE`
	if err := tx.Raw(head, tenant).Scan(&inc).Error; err != nil || inc.ID == uuid.Nil {
		return err
	}
	// 停用或换修订的历史窗口不能再计算，但旧发布必须留下滞后标记。
	// 否则事故转为 resolved 后会错误地把从未修复的旧发布重新标为 OK。
	const q = `SELECT w.id,(p.state='active' AND p.revision=w.policy_revision) AS recompute FROM rollup_window w
 JOIN coverage_gap g ON g.tenant_id=w.tenant_id AND g.id=?
 JOIN rollup_policy p ON p.tenant_id=w.tenant_id AND p.id=w.policy_id
 WHERE w.tenant_id=? AND w.id>? AND w.repair_seq<?
 AND ((p.state='active' AND p.revision=w.policy_revision) OR w.published_generation_id IS NOT NULL)
 AND (g.product_id IS NULL OR w.product_id=g.product_id)
 AND (g.property_path IS NULL OR jsonb_exists(w.paths,g.property_path))
 AND w.window_start<g.range_end AND w.window_start+
   CASE WHEN w.granularity='hour' THEN interval '1 hour' ELSE interval '24 hours' END>g.range_start
 ORDER BY w.id LIMIT 250 FOR UPDATE OF w`
	var entries []struct {
		ID        uuid.UUID
		Recompute bool
	}
	if err := tx.Raw(q, inc.ID, tenant, inc.Cursor, inc.RepairSeq).Scan(&entries).Error; err != nil {
		return err
	}
	if len(entries) > 0 {
		active := make([]uuid.UUID, 0, len(entries))
		historical := make([]uuid.UUID, 0, len(entries))
		for _, x := range entries {
			if x.Recompute {
				active = append(active, x.ID)
			} else {
				historical = append(historical, x.ID)
			}
		}
		if err := markRepair(tx, inc.RepairSeq, now, tenant, active, historical); err != nil {
			return err
		}
		inc.Cursor = entries[len(entries)-1].ID
	}
	const progress = `UPDATE coverage_gap SET repair_cursor=jsonb_build_object('after',?::uuid),
 state=CASE WHEN ? THEN 'resolved' ELSE 'repair' END,expanded_at=CASE WHEN ? THEN ?::timestamptz END,
 updated_at=? WHERE tenant_id=? AND id=? AND repair_seq=? AND state='repair'`
	complete := len(entries) < 250
	return aggregateCAS(tx.Exec(progress, inc.Cursor, complete, complete, now, now, tenant, inc.ID, inc.RepairSeq))
}

func markRepair(tx *gorm.DB, seq int64, now time.Time, tenant uuid.UUID, active, historical []uuid.UUID) error {
	if len(active) > 0 {
		const update = `UPDATE rollup_window SET repair_seq=greatest(?,repair_seq),state='pending',attempts=0,
  next_attempt_at=?,updated_at=? WHERE tenant_id=? AND id IN ?`
		if err := tx.Exec(update, seq, now, now, tenant, active).Error; err != nil {
			return err
		}
	}
	if len(historical) == 0 {
		return nil
	}
	const stale = `UPDATE rollup_window SET repair_seq=greatest(?,repair_seq),updated_at=?
 WHERE tenant_id=? AND id IN ?`
	return tx.Exec(stale, seq, now, tenant, historical).Error
}

func arrangePlans(tx *gorm.DB, s rollup.Schedule, p scheduleProgress, now time.Time) error {
	rows, err := listPlans(tx, s, p)
	if err != nil {
		return err
	}
	for i := range rows {
		if err := arrangePolicy(tx, s, p, rows[i], now); err != nil {
			return err
		}
	}
	if err := advanceProgress(tx, s, p, rows); err != nil {
		return err
	}
	return nil
}
