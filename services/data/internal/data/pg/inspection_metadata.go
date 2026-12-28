package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

// InspectionTenants 平台池只枚举已登记的租户 ID，业务核对始终切回受 RLS 约束的应用池。
func (c *Control) InspectionTenants(ctx context.Context, after uuid.UUID, limit int) ([]uuid.UUID, error) {
	if limit < 1 || limit > inspection.PageSize {
		return nil, biz.ErrCoverageIncomplete
	}
	var ids []uuid.UUID
	const q = `SELECT id FROM tenant_storage WHERE id>? ORDER BY id LIMIT ?`
	err := c.Platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return c.Platform.Conn(ctx).Raw(q, after, limit).Scan(&ids).Error
	}, db.ReadOnly())
	if err != nil {
		return nil, biz.ErrUnavailable.WithCause(err)
	}
	return ids, nil
}

type referenceCheck struct{ kind, query string }

// 每条查询只沿本行所在租户的索引核对引用，不取设备、条件、收件信息或私有对象正文。
func referenceChecks() []referenceCheck {
	return []referenceCheck{
		{"task", `SELECT x.id,(x.kind='export' AND NOT EXISTS
 (SELECT 1 FROM data_export_spec s WHERE s.tenant_id=x.tenant_id AND s.task_id=x.id)) AS bad FROM data_task x`},
		{"task", `SELECT x.id,NOT EXISTS (SELECT 1 FROM data_task t WHERE
 t.tenant_id=x.tenant_id AND t.id=x.task_id AND t.kind='export') AS bad FROM data_export_spec x`},
		{"policy", `SELECT x.id,NOT EXISTS (SELECT 1 FROM rollup_schedule s WHERE
 s.tenant_id=x.tenant_id AND s.id=x.schedule_id) AS bad FROM rollup_policy x`},
		{"policy", `SELECT x.id,(x.desired_enabled IS DISTINCT FROM EXISTS (SELECT 1 FROM rollup_policy p WHERE
 p.tenant_id=x.tenant_id AND p.schedule_id=x.id AND p.enabled) OR x.lease_until<clock_timestamp()-interval '1 hour')
 IS TRUE AS bad FROM rollup_schedule x`},
		{"policy", `SELECT x.id,NOT EXISTS (SELECT 1 FROM rollup_schedule s WHERE
 s.tenant_id=x.tenant_id AND s.id=x.schedule_id) AS bad FROM rollup_occurrence x`},
		{"batch", `SELECT x.id,(NOT EXISTS (SELECT 1 FROM rollup_window w WHERE w.tenant_id=x.tenant_id
 AND w.id=x.window_id AND w.product_id=x.product_id AND (x.closed_at IS NOT NULL OR w.generation_id=x.generation_id))
 OR x.lease_until<clock_timestamp()-interval '1 hour') IS TRUE AS bad FROM rollup_batch x`},
		{"batch", `SELECT x.id,(NOT EXISTS (SELECT 1 FROM rollup_policy p WHERE
 p.tenant_id=x.tenant_id AND p.id=x.policy_id AND p.product_id=x.product_id)
 OR x.lease_until<clock_timestamp()-interval '1 hour') IS TRUE AS bad FROM rollup_window x`},
		{"manifest", `SELECT x.id,(x.published_generation_id IS NOT NULL AND
 (x.published_roster_pages<>(x.published_roster_size+999)/1000 OR x.published_roster_pages<>
 (SELECT count(*) FROM rollup_roster_page p WHERE p.tenant_id=x.tenant_id AND p.policy_id=x.policy_id
 AND p.roster_digest=x.published_roster_digest))) AS bad FROM rollup_window x`},
		{"manifest", `SELECT x.id,(NOT EXISTS (SELECT 1 FROM rollup_policy p
 WHERE p.tenant_id=x.tenant_id AND p.id=x.policy_id)
 OR (x.unreferenced_at<clock_timestamp()-interval '24 hours' AND NOT EXISTS
 (SELECT 1 FROM rollup_window w WHERE w.tenant_id=x.tenant_id AND w.policy_id=x.policy_id
 AND (w.roster_digest=x.roster_digest OR w.published_roster_digest=x.roster_digest)))) IS TRUE AS bad
 FROM rollup_roster_page x`},
		{"aggregate", `SELECT x.id,(NOT EXISTS (SELECT 1 FROM rule_aggregate_read r WHERE
 r.tenant_id=x.tenant_id AND r.read_id=x.read_id) OR (x.stage_id IS NULL)<>(x.stage_digest IS NULL)
 OR (x.stage_id IS NOT NULL AND x.plan IS NULL)
 OR (x.split_active AND (x.lease_until IS NULL OR x.lease_until<clock_timestamp()-interval '1 hour'))) AS bad
 FROM rule_aggregate_batch x`},
		{"status", `SELECT x.id,((x.cut_at IS NULL AND x.updated_at<clock_timestamp()-interval '6 hours')
 OR (x.cut_at IS NOT NULL AND (x.empty_prefix<>(x.epoch=0) OR x.empty_prefix<>(x.rank=0)
 OR x.empty_prefix<>(x.effective_at IS NULL) OR x.effective_at>=x.cut_at))
 OR (x.bootstrap_batch_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM data_prefix_checkpoint c WHERE
 c.tenant_id=x.tenant_id AND c.source_epoch=x.source_epoch AND c.batch_id=x.bootstrap_batch_id AND c.cut_at=x.cut_at)))
 IS TRUE AS bad FROM status_prefix x`},
	}
}

func checkReferences(tx *gorm.DB, start time.Time, p *inspection.Page, check referenceCheck) error {
	const tail = ` WHERE x.tenant_id=? AND x.id>? AND x.created_at<=? ORDER BY x.id LIMIT ?`
	var rows []struct {
		ID  uuid.UUID
		Bad bool
	}
	q := tx.Raw(check.query+tail, p.Cursor.Tenant, p.Cursor.After, start, inspection.PageSize)
	if err := q.Scan(&rows).Error; err != nil {
		return err
	}
	for _, r := range rows {
		if r.Bad {
			p.Findings[check.kind]++
		}
		p.Cursor.After = r.ID
	}
	if len(rows) < inspection.PageSize {
		p.Cursor.Table++
		p.Cursor.After = uuid.Nil
	}
	return nil
}

func checkUsage(tx *gorm.DB, tenant uuid.UUID, p *inspection.Page) error {
	const query = `WITH scope AS (SELECT ?::uuid AS tenant),
 tasks AS (SELECT count(*) FILTER(WHERE kind='export') AS exports,
 count(*) FILTER(WHERE kind='dlq_replay') AS replay FROM data_task t,scope s
 WHERE t.tenant_id=s.tenant AND t.state IN ('queued','running')),
 policies AS (SELECT count(*) AS active,coalesce(sum(series_count),0) AS reserved FROM rollup_policy r,scope s
 WHERE r.tenant_id=s.tenant AND r.enabled)
 SELECT (coalesce(active_task_count,0)<>replay OR coalesce(active_export_count,0)<>exports
 OR coalesce(active_policies,0)<>active OR coalesce(reserved_series,0)<>reserved) AS bad
 FROM tasks CROSS JOIN policies CROSS JOIN scope s LEFT JOIN data_tenant_usage u ON u.tenant_id=s.tenant`
	var bad bool
	if err := tx.Raw(query, tenant).Scan(&bad).Error; err != nil {
		return err
	}
	if bad {
		p.Findings["quota"]++
	}
	p.Cursor.Table++
	return nil
}

// InspectionPage 每次只核对一类引用。平台租户的重放配额即使未登记时序档位也需核对。
func (c *Control) InspectionPage(ctx context.Context, l inspection.Lease) (inspection.Page, error) {
	p := inspection.Page{After: l.After, Cursor: l.Cursor, Findings: make(inspection.Findings)}
	if p.Cursor.Done {
		return p, nil
	}
	if p.Cursor.Tenant == uuid.Nil {
		ids, err := c.InspectionTenants(ctx, p.After, 1)
		if err != nil {
			return p, err
		}
		platform := uuid.MustParse(audit.PlatformTenantID)
		switch {
		case p.After.String() < platform.String() && (len(ids) == 0 || ids[0].String() > platform.String()):
			p.Cursor.Tenant = platform
		case len(ids) == 0:
			p.Cursor.Done = true
			return p, nil
		default:
			p.Cursor.Tenant = ids[0]
		}
	}
	checks := referenceChecks()
	err := c.withTenant(ctx, p.Cursor.Tenant, func(tx *gorm.DB) error {
		switch i := p.Cursor.Table; {
		case i < 0:
			return biz.ErrCoverageIncomplete
		case i < len(checks):
			return checkReferences(tx, l.StartedAt, &p, checks[i])
		case i == len(checks):
			return checkUsage(tx, p.Cursor.Tenant, &p)
		case i == len(checks)+1:
			return recentPublications(tx, l.PlanDay, &p)
		case i == len(checks)+2:
			return rotatedPublications(tx, l.PlanDay, &p)
		default:
			return biz.ErrCoverageIncomplete
		}
	})
	return p, err
}
