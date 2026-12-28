package pg

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

func (c *Control) inspectionAudit(ctx context.Context, tx *gorm.DB, tenant, id uuid.UUID, entity, action string,
	n int64,
) error {
	actor := audit.SystemActor("data")
	return c.Audit.Record(ctx, tx, audit.Entry{
		TenantID: tenant.String(), Entity: entity, Action: action, Actor: &actor,
		ResourceType: "data.iot/AnalyticsOperation", ResourceName: "analyticsOperations/" + id.String(),
		New: &datav1.AnalyticsAuditSummary{ResourceId: id.String(), ItemCount: n, State: action},
	})
}

// RegisterInspection 仅为最近的应运行日登记一次。旧投递幂等吸收，未完成的页不得被新计划覆盖。
func (c *Control) RegisterInspection(ctx context.Context, plan time.Time) error {
	now := c.Clock.Now().UTC()
	if !inspection.ValidPlan(plan, now) {
		return biz.ErrCoverageIncomplete
	}
	tenant := uuid.MustParse(audit.PlatformTenantID)
	day := inspection.Due(now).Truncate(24 * time.Hour)
	return c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		const lock = `SELECT pg_advisory_xact_lock(hashtextextended('data.orphan_check',0))`
		if err := tx.Exec(lock).Error; err != nil {
			return err
		}
		var last struct{ PlanDay, FinishedAt time.Time }
		const recent = `SELECT plan_day,finished_at FROM data_orphan_check WHERE tenant_id=?
 ORDER BY plan_day DESC LIMIT 1`
		if err := tx.Raw(recent, tenant).Scan(&last).Error; err != nil {
			return err
		}
		var gaps int64
		if !last.PlanDay.IsZero() {
			if !last.PlanDay.Before(day) || last.FinishedAt.IsZero() {
				return nil
			}
			gaps = int64(day.Sub(last.PlanDay)/(24*time.Hour)) - 1
		}
		const insert = `INSERT INTO data_orphan_check(id,tenant_id,plan_day,gap_days,
 created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,'system:data','system:data')`
		id := idgen.New()
		if err := one(tx.Exec(insert, id, tenant, day.Format(time.DateOnly), gaps, now, now)); err != nil {
			return err
		}
		return c.dailyAudit(ctx, tx, inspection.Lease{ID: id, PlanDay: day}, "registered", gaps, nil)
	})
}

// ClaimInspection 一次领取一个页租约。API 完成后等 writer 的独立完成日，不在等待期间反复查库。
func (c *Control) ClaimInspection(ctx context.Context) (inspection.Lease, error) {
	var l inspection.Lease
	tenant := uuid.MustParse(audit.PlatformTenantID)
	now := c.Clock.Now().UTC()
	const claim = `WITH item AS (
 SELECT id,lease_until IS NOT NULL AS takeover FROM data_orphan_check
 WHERE tenant_id=? AND plan_day<=? AND finished_at IS NULL
 AND (lease_until IS NULL OR lease_until<=?)
 AND (page_cursor->>'Done' IS DISTINCT FROM 'true' OR platform_day=plan_day OR NOT EXISTS(SELECT 1 FROM ingest_health))
 ORDER BY plan_day LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE data_orphan_check AS d SET started_at=coalesce(d.started_at,?),lease_until=?,
 lease_version=d.lease_version+1,updated_at=?,updated_by='system:data'
 FROM item WHERE d.id=item.id AND d.tenant_id=?
 RETURNING d.id,d.plan_day,d.started_at,d.lease_version,d.tenant_cursor,d.page_cursor,item.takeover`
	err := c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		var row struct {
			ID, TenantCursor   uuid.UUID
			PlanDay, StartedAt time.Time
			LeaseVersion       int64
			PageCursor         []byte
			Takeover           bool
		}
		query := tx.Raw(claim, tenant, inspection.Due(now).Format(time.DateOnly), now, now,
			now.Add(90*time.Second), now, tenant)
		res := query.Scan(&row)
		if res.Error != nil || res.RowsAffected == 0 {
			return res.Error
		}
		l = inspection.Lease{
			ID: row.ID, After: row.TenantCursor, PlanDay: row.PlanDay,
			StartedAt: row.StartedAt, Version: row.LeaseVersion,
		}
		if len(row.PageCursor) > 0 {
			if err := json.Unmarshal(row.PageCursor, &l.Cursor, json.RejectUnknownMembers(true)); err != nil {
				return err
			}
		}
		if row.Takeover {
			// 旧执行者可能已崩溃，故在接管事务内明确留下前一租期未完成的事实。
			return c.dailyAudit(ctx, tx, l, "resumed", 0, nil)
		}
		return nil
	})
	return l, err
}

// SaveInspection 条件提交本页数量、下一位置和完成审计，失去租约时不能重复累加。
func (c *Control) SaveInspection(ctx context.Context, l inspection.Lease, p inspection.Page) error {
	now := c.Clock.Now().UTC()
	tenant := uuid.MustParse(audit.PlatformTenantID)
	cursor, err := json.Marshal(p.Cursor)
	if err != nil {
		return err
	}
	const save = `UPDATE data_orphan_check SET tenant_cursor=NULLIF(?::uuid,?::uuid),page_cursor=?::jsonb,
 lease_until=NULL,findings=findings+?,updated_at=?,updated_by='system:data',
 finished_at=CASE WHEN ? AND (platform_day=plan_day OR NOT EXISTS(SELECT 1 FROM ingest_health)) THEN ?::timestamptz END
 WHERE id=? AND tenant_id=? AND lease_version=? AND lease_until>? AND finished_at IS NULL
 RETURNING finished_at,findings+platform_findings AS total`
	err = c.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		var row struct {
			FinishedAt time.Time
			Total      int64
		}
		args := tx.Raw(save, p.After, uuid.Nil, string(cursor), p.Findings.Total(), now, p.Cursor.Done, now,
			l.ID, tenant, l.Version, now)
		if err := checkScanLease(args.Scan(&row)); err != nil {
			return err
		}
		if row.FinishedAt.IsZero() {
			return nil
		}
		return c.dailyAudit(ctx, tx, l, "completed", row.Total, nil)
	})
	if err != nil || p.After == uuid.Nil || p.Cursor != (inspection.Cursor{}) || len(p.Windows) == 0 {
		return err
	}
	// 本页提交后才前移历史抽样，独立租户事务失败时下次只会重复核对，不能漏查。
	return c.withTenant(ctx, p.After, func(tx *gorm.DB) error {
		const next = `UPDATE data_prefix_checkpoint SET history_after=?,updated_at=?,updated_by='system:data'
 WHERE tenant_id=?`
		return tx.Exec(next, p.Windows[len(p.Windows)-1].ID, now, p.After).Error
	})
}

// LastInspection 返回最后一个两侧都已核对完成的 UTC 时刻。零时间表示从未完成。
func (c *Control) LastInspection(ctx context.Context) (time.Time, error) {
	var row struct{ FinishedAt time.Time }
	const q = `SELECT finished_at FROM data_orphan_check WHERE tenant_id=? AND
 (platform_day=plan_day OR NOT EXISTS(SELECT 1 FROM ingest_health)) AND finished_at IS NOT NULL
 ORDER BY plan_day DESC LIMIT 1`
	err := c.withTenant(ctx, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		return tx.Raw(q, audit.PlatformTenantID).Scan(&row).Error
	})
	return row.FinishedAt, err
}
