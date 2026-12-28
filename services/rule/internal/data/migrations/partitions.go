package migrations

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
)

const day = 24 * time.Hour

// PartitionSpecs 保持四个 UTC 月可写。仅父表路径允许业务写入，避免绕过父表授权和组策略。
func PartitionSpecs(r Roles, pool *db.DB, clk clock.Clock) []db.PartitionSpec {
	grants := []db.PartitionGrant{}
	for _, role := range []string{r.App, r.Platform, r.Sink} {
		if role != "" {
			grants = append(grants, db.PartitionGrant{
				Revoke: true, Role: role, Privileges: []string{"SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"},
			})
		}
	}
	specs := []db.PartitionSpec{
		{
			Table: "rule_execution_log", Retention: 30 * day,
			BeforeDetach: func(ctx context.Context, start, end time.Time) (bool, error) {
				return partitionClear(ctx, pool, `SELECT NOT EXISTS (
            SELECT 1 FROM rule_execution_log l
            LEFT JOIN rule_execution e ON e.tenant_id=l.tenant_id AND e.id=l.execution_id
            LEFT JOIN rule_action a ON a.tenant_id=l.tenant_id AND a.id=l.action_id
            WHERE l.created_at>=? AND l.created_at<?
              AND (e.completed_at IS NULL OR (l.action_id IS NOT NULL AND a.completed_at IS NULL)
                OR a.next_attempt_at IS NOT NULL
                OR a.reconcile_until>? OR EXISTS (
                SELECT 1 FROM rule_archive_pending p WHERE p.tenant_id=l.tenant_id
                  AND p.execution_id=l.execution_id AND p.status<>'MATCH')))`, start, end, clk.Now())
			},
		},
		{Table: "rule_diagnostic_event", Retention: day},
		{Table: "rule_delivery_closure", Retention: 30 * day},
		{
			Table: "rule_delivery_attempt", Retention: 61 * day,
			BeforeDetach: func(ctx context.Context, start, end time.Time) (bool, error) {
				return partitionClear(ctx, pool, `SELECT NOT EXISTS (
    SELECT 1 FROM rule_delivery_attempt a WHERE a.created_at>=? AND a.created_at<?
    AND EXISTS(SELECT 1 FROM rule_delivery d WHERE d.tenant_id=a.tenant_id AND d.id=a.delivery_id
    AND d.has_unresolved AND d.closed_at IS NULL))`, start, end)
			},
		},
		{
			Table: "rule_sub_gap", Retention: 30 * day,
			BeforeDetach: func(ctx context.Context, start, end time.Time) (bool, error) {
				return partitionClear(ctx, pool, `SELECT NOT EXISTS (
    SELECT 1 FROM rule_sub_gap WHERE created_at>=? AND created_at<?
    AND (resolved_at IS NULL OR resolved_at>=?))`, start, end, clk.Now().Add(-30*day))
			},
		},
	}
	for i := range specs {
		specs[i].RLS = &db.RLSOptions{}
		specs[i].Grants = grants
	}
	return specs
}

// 仅迁移账号拥有跨租户的清理策略。错误保持挂载，下一轮重查。
func partitionClear(ctx context.Context, pool *db.DB, sql string, args ...any) (bool, error) {
	var ok bool
	err := pool.InTx(ctx, func(ctx context.Context) error {
		if err := pool.Conn(ctx).Exec("SET LOCAL app.rule_retention='on'").Error; err != nil {
			return db.MapError(err)
		}
		return db.MapError(pool.Conn(ctx).Raw(sql, args...).Scan(&ok).Error)
	}, db.ReadOnly(), db.TenantOptional())
	return ok, err
}
