package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/ruleagg"
)

// 下列条件仅来自数据本身的正常生命周期。不把巡检发现作为删除依据。
func pruneQueries() []string {
	return []string{
		`DELETE FROM data_request WHERE tenant_id=? AND id IN (
 SELECT id FROM data_request WHERE tenant_id=? AND expires_at<=?
 ORDER BY expires_at,id LIMIT 100 FOR UPDATE SKIP LOCKED)`,
		`DELETE FROM rollup_occurrence WHERE tenant_id=? AND id IN (
 SELECT o.id FROM rollup_occurrence o JOIN rollup_schedule s ON s.tenant_id=o.tenant_id AND s.id=o.schedule_id
 WHERE o.tenant_id=? AND o.settled_at<=?::timestamptz-interval '35 days'
 AND coalesce(o.missing_end,o.seq)<=s.settled_seq
 ORDER BY o.settled_at,o.id LIMIT 100 FOR UPDATE OF o SKIP LOCKED)`,
		`DELETE FROM rollup_batch WHERE tenant_id=? AND id IN (
 SELECT b.id FROM rollup_batch b JOIN rollup_window w ON w.tenant_id=b.tenant_id AND w.id=b.window_id
 WHERE b.tenant_id=? AND b.cleaned_at IS NOT NULL AND b.closed_at<=?::timestamptz-interval '24 hours'
 ORDER BY b.closed_at,b.id LIMIT 100 FOR UPDATE OF b SKIP LOCKED)`,
		`DELETE FROM rollup_window WHERE tenant_id=? AND id IN (
 SELECT w.id FROM rollup_window w JOIN rollup_policy p ON p.tenant_id=w.tenant_id AND p.id=w.policy_id
 WHERE w.tenant_id=? AND w.window_start+
 (CASE WHEN w.granularity='hour' THEN interval '1 hour' ELSE interval '24 hours' END)
 <=?::timestamptz-interval '3650 days'
 AND w.state IN ('published','canceled','gap') AND w.lease_until IS NULL
 AND NOT EXISTS(SELECT 1 FROM rollup_batch b WHERE b.tenant_id=w.tenant_id AND b.window_id=w.id)
 ORDER BY w.window_start,w.id LIMIT 100 FOR UPDATE OF w SKIP LOCKED)`,
		`DELETE FROM rule_aggregate_batch WHERE tenant_id=? AND id IN (
 SELECT b.id FROM rule_aggregate_batch b JOIN rule_aggregate_read r ON r.tenant_id=b.tenant_id AND r.read_id=b.read_id
 WHERE b.tenant_id=? AND r.deadline<=? AND b.stage_id IS NULL AND b.retired_stage_id IS NULL AND b.plan IS NULL
 AND b.lease_until IS NULL AND NOT b.split_active ORDER BY r.deadline,b.id LIMIT 100 FOR UPDATE OF b SKIP LOCKED)`,
	}
}

func pruneRosters(tx *gorm.DB, tenant uuid.UUID, now time.Time) (int64, error) {
	// 与登记候选摘要的事务按相同顺序先锁策略，再检查候选代和已发布代。
	const free = `NOT EXISTS(SELECT 1 FROM rollup_window w WHERE w.tenant_id=r.tenant_id AND w.policy_id=r.policy_id
 AND (w.roster_digest=r.roster_digest OR w.published_roster_digest=r.roster_digest)) `
	const policies = `SELECT p.id FROM rollup_policy p WHERE p.tenant_id=? AND EXISTS(
 SELECT 1 FROM rollup_roster_page r WHERE r.tenant_id=p.tenant_id AND r.policy_id=p.id
 AND (r.unreferenced_at IS NULL OR r.unreferenced_at<=?) AND ` + free + `)
 ORDER BY p.id LIMIT 100 FOR UPDATE OF p SKIP LOCKED`
	var ids []uuid.UUID
	before := now.Add(-24 * time.Hour)
	if err := tx.Raw(policies, tenant, before).Scan(&ids).Error; err != nil || len(ids) == 0 {
		return 0, err
	}
	const unused = `SELECT r.id FROM rollup_roster_page r WHERE r.tenant_id=? AND r.policy_id IN ? AND ` + free
	const mark = `UPDATE rollup_roster_page SET unreferenced_at=? WHERE tenant_id=? AND id IN (` + unused +
		`AND r.unreferenced_at IS NULL ORDER BY r.id LIMIT 100 FOR UPDATE OF r SKIP LOCKED)`
	if err := tx.Exec(mark, now, tenant, tenant, ids).Error; err != nil {
		return 0, err
	}
	const prune = `DELETE FROM rollup_roster_page WHERE tenant_id=? AND id IN (` + unused +
		`AND r.unreferenced_at<=? ORDER BY r.unreferenced_at,r.id LIMIT 100 FOR UPDATE OF r SKIP LOCKED)`
	result := tx.Exec(prune, tenant, tenant, ids, before)
	return result.RowsAffected, result.Error
}

// PruneAnalytics 按主库条件分批清理已过期元数据。失效对象键单独留待删除确认，不能丢失重试依据。
func (c *Control) PruneAnalytics(ctx context.Context, tenant uuid.UUID) error {
	now := c.Clock.Now().UTC()
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		n, err := pruneRosters(tx, tenant, now)
		if err != nil {
			return err
		}
		for _, q := range pruneQueries() {
			res := tx.Exec(q, tenant, tenant, now)
			if res.Error != nil {
				return res.Error
			}
			n += res.RowsAffected
		}
		if n == 0 {
			return nil
		}
		return c.inspectionAudit(ctx, tx, tenant, idgen.New(), "data_coverage", "expired", n)
	})
	if err != nil {
		return err
	}
	return c.Prune(ctx, tenant)
}

// PruneInspections 仅清除平台租户已完成且超过保留期的检查。
func (c *Control) PruneInspections(ctx context.Context) error {
	tenant := uuid.MustParse(audit.PlatformTenantID)
	const q = `DELETE FROM data_orphan_check WHERE tenant_id=? AND id IN (
 SELECT id FROM data_orphan_check WHERE tenant_id=? AND finished_at<=? AND plan_day<(
 SELECT max(plan_day) FROM data_orphan_check WHERE tenant_id=? AND finished_at IS NOT NULL)
 ORDER BY plan_day LIMIT 100 FOR UPDATE SKIP LOCKED)`
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		return tx.Exec(q, tenant, tenant, c.Clock.Now().UTC().Add(-35*24*time.Hour), tenant).Error
	})
}

// CleanupAggregates 先撤销超时的读取租约和对象引用，事务提交后才按不可变尝试号删除私有对象。
func (c *Control) CleanupAggregates(ctx context.Context, tenant uuid.UUID,
	remove func(context.Context, ruleagg.Ref) error,
) error {
	now := c.Clock.Now().UTC()
	var retired []ruleagg.Ref
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const retire = `UPDATE rule_aggregate_batch SET retired_stage_id=stage_id,stage_id=NULL,stage_digest=NULL,
 plan=NULL,part_number=0,lease_version=lease_version+1,lease_until=NULL,split_active=false,updated_at=?
 WHERE tenant_id=? AND id IN (
 SELECT b.id FROM rule_aggregate_batch b JOIN rule_aggregate_read r ON r.tenant_id=b.tenant_id AND r.read_id=b.read_id
 WHERE b.tenant_id=? AND (b.lease_until IS NULL OR b.lease_until<=?) AND b.retired_stage_id IS NULL
 AND (b.updated_at<=? OR r.deadline<=?) AND (b.plan IS NOT NULL OR b.stage_id IS NOT NULL OR b.lease_until IS NOT NULL)
 ORDER BY b.updated_at,b.id LIMIT 100 FOR UPDATE OF b SKIP LOCKED)`
		if err := tx.Exec(retire, now, tenant, tenant, now, now.Add(-time.Hour), now).Error; err != nil {
			return err
		}
		const stale = `SELECT tenant_id,read_id,retired_stage_id AS attempt_id FROM rule_aggregate_batch
 WHERE tenant_id=? AND retired_stage_id IS NOT NULL AND retired_stage_id IS DISTINCT FROM stage_id
 ORDER BY updated_at,id LIMIT 100`
		return tx.Raw(stale, tenant).Scan(&retired).Error
	})
	if err != nil {
		return err
	}
	for _, ref := range retired {
		if err := remove(ctx, ref); err != nil {
			return err
		}
		err = c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
			const confirm = `UPDATE rule_aggregate_batch SET retired_stage_id=NULL
 WHERE tenant_id=? AND read_id=? AND retired_stage_id=? AND retired_stage_id IS DISTINCT FROM stage_id`
			return tx.Exec(confirm, tenant, ref.ReadID, ref.AttemptID).Error
		})
		if err != nil {
			return err
		}
	}
	return nil
}
