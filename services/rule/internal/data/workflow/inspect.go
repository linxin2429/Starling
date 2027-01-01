package workflow

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// Inspect 启动和每小时补检最近一个已到期的 UTC 计划日，登记缺口和孤儿，不执行级联删除。
func (s *Store) Inspect(ctx context.Context, tenant string, at time.Time) error {
	day := at.UTC().Add(-2 * time.Hour).Format(time.DateOnly)
	now := s.now()
	var count int64
	err := s.transaction(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		var key struct{ ID string }
		q := tx.Raw(`INSERT INTO rule_inspection(id,tenant_id,scheduled_date,created_at,updated_at)
            VALUES (?,?,?,?,?) ON CONFLICT (tenant_id,scheduled_date) DO UPDATE SET updated_at=excluded.updated_at
            WHERE rule_inspection.checked_at IS NULL RETURNING id`, s.id(), tenant, day, now, now).Scan(&key)
		if q.Error != nil || key.ID == "" {
			return q.Error
		}
		var rows []struct {
			Kind, ID string
			N        int64
		}
		if err := tx.Raw(orphanSQL, tenant).Scan(&rows).Error; err != nil {
			return err
		}
		for _, r := range rows {
			count += r.N
		}
		evidence, err := encode(rows)
		if err != nil {
			return err
		}
		err = one(tx.Exec(`UPDATE rule_inspection SET checked_at=?,updated_at=?,orphan_count=?,evidence=?
            WHERE tenant_id=? AND id=?`, now, now, count, evidence, tenant, key.ID))
		if err != nil {
			return err
		}
		return s.auditSystem(ctx, tx, tenant, key.ID, "inspection", "checked")
	})
	if err == nil && count > 0 {
		s.Metrics.Blocked(ctx, observe.OrphanReference)
	}
	return err
}

// 仅返回各类首个异常键和计数，避免将大租户的业务记录批量带出事务。
const orphanSQL = `WITH target AS (SELECT ?::uuid AS tenant_id), anomalies AS (
    SELECT 'execution' AS kind, e.id FROM rule_execution e JOIN target t USING (tenant_id)
    LEFT JOIN rule_input i ON i.id=e.input_id AND i.tenant_id=e.tenant_id
    LEFT JOIN rule_version v ON v.id=e.version_id AND v.tenant_id=e.tenant_id
    LEFT JOIN rule_binding b ON b.id=e.binding_id AND b.tenant_id=e.tenant_id
    LEFT JOIN rule_grant g ON g.id=e.grant_id AND g.tenant_id=e.tenant_id
    WHERE i.id IS NULL OR v.id IS NULL OR b.id IS NULL OR (e.grant_id IS NOT NULL AND g.id IS NULL)
    UNION ALL
    SELECT 'action',a.id FROM rule_action a JOIN target t USING (tenant_id)
    LEFT JOIN rule_execution e ON e.id=a.execution_id AND e.tenant_id=a.tenant_id
    LEFT JOIN rule_branch b ON b.action_id=a.id AND b.tenant_id=a.tenant_id
    WHERE e.id IS NULL OR b.id IS NULL
    UNION ALL
    SELECT 'count',e.id FROM rule_execution e JOIN target t USING (tenant_id)
    LEFT JOIN rule_action a ON a.execution_id=e.id AND a.tenant_id=e.tenant_id GROUP BY e.id HAVING
        e.action_count<>count(a.id)
    UNION ALL
    SELECT 'state',h.id FROM rule_state_head h JOIN target t USING (tenant_id)
    LEFT JOIN rule_state s ON s.id=h.state_id AND s.tenant_id=h.tenant_id AND s.state_epoch=h.state_epoch
    WHERE s.id IS NULL
    UNION ALL
    SELECT 'wait',w.id FROM rule_wait w JOIN target t USING (tenant_id)
    LEFT JOIN rule_state s ON s.id=w.state_id AND s.tenant_id=w.tenant_id
    LEFT JOIN rule_action a ON a.id=w.action_id AND a.tenant_id=w.tenant_id
    WHERE w.status NOT IN ('SETTLED','BLOCKED','CANCELED','ACTIVATE') AND s.id IS NULL AND a.id IS NULL
    UNION ALL
    SELECT 'signal',a.id FROM rule_alarm_signal a JOIN target t USING (tenant_id)
    LEFT JOIN rule_signal_cursor c ON c.id=a.cursor_id AND c.tenant_id=a.tenant_id
    WHERE c.id IS NULL OR c.signal_seq<a.signal_seq
    UNION ALL
    SELECT 'archive',r.id FROM rule_archive_pending r JOIN target t USING (tenant_id)
    LEFT JOIN rule_execution e ON e.id=r.execution_id AND e.tenant_id=r.tenant_id
    WHERE e.id IS NULL OR e.revision<r.execution_revision
) SELECT kind,min(id::text) AS id,count(*) AS n FROM anomalies GROUP BY kind ORDER BY kind`
