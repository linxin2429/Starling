package workflow

import (
	"context"
	"time"

	"gorm.io/gorm"
)

// Pending 一次查询发现各独立队列的到期提示，真正认领须在租户事务中重新检查租约和版本。
func (s *Store) Pending(ctx context.Context, tenant string) ([]string, error) {
	var keys []string
	now := s.now()
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(dueSQL, tenant, now, s.ReplayPolicy,
			now.UTC().Add(-2*time.Hour).Format(time.DateOnly)).Scan(&keys).Error
	})
	return keys, err
}

const dueSQL = `WITH q AS (SELECT ?::uuid AS tenant_id, ?::timestamptz AS at)
 SELECT DISTINCT a.work_class AS kind FROM rule_action a JOIN q USING (tenant_id)
 WHERE a.next_attempt_at<=q.at AND (a.lease_until IS NULL OR a.lease_until<=q.at)
 UNION ALL
 SELECT DISTINCT i.operation FROM rule_timer_intent i JOIN q USING (tenant_id)
 WHERE i.next_attempt_at<=q.at AND (i.lease_until IS NULL OR i.lease_until<=q.at)
 UNION ALL
 SELECT 'CRON' FROM q WHERE EXISTS(SELECT 1 FROM rule_cron c WHERE c.tenant_id=q.tenant_id
     AND c.next_attempt_at<=q.at AND NOT c.blocked AND (c.lease_until IS NULL OR c.lease_until<=q.at))
 UNION ALL
 SELECT 'OCCURRENCE' FROM q WHERE EXISTS(SELECT 1 FROM rule_occurrence o WHERE o.tenant_id=q.tenant_id
     AND o.next_attempt_at<=q.at AND (o.lease_until IS NULL OR o.lease_until<=q.at))
 UNION ALL
 SELECT 'CHANGE' FROM q JOIN rule_alarm_progress p USING (tenant_id)
 JOIN rule_alarm_change c ON c.tenant_id=p.tenant_id AND c.alarm_change_seq=p.applied_seq+1
 WHERE NOT p.blocked AND c.applied_at IS NULL
 UNION ALL
 SELECT 'ALARM_CHECK' FROM q LEFT JOIN rule_alarm_progress p USING (tenant_id)
 WHERE p.tenant_id IS NULL OR (NOT p.blocked AND p.next_check_at<=q.at)
 UNION ALL
 (SELECT lane.kind FROM q CROSS JOIN (VALUES ('ARCHIVE',true),('RECHECK',false)) lane(kind,initial)
     LEFT JOIN rule_quota k ON k.tenant_id=q.tenant_id AND k.quota_type='ARCHIVE'
     WHERE EXISTS(SELECT 1 FROM rule_archive_pending p WHERE p.tenant_id=q.tenant_id AND p.next_check_at<=q.at
         AND (p.checks=0)=lane.initial AND (p.lease_until IS NULL OR p.lease_until<=q.at)
         AND (p.replay_lease_until IS NULL OR p.replay_lease_until<=q.at)
         AND p.status IN ('PENDING','MISSING','UNKNOWN'))
     ORDER BY ((COALESCE(k.used,0)=1)=lane.initial))
 UNION ALL
 SELECT 'REPLAY' FROM q WHERE EXISTS(SELECT 1 FROM rule_replay r JOIN rule_archive_pending p
 ON p.tenant_id=r.tenant_id AND p.id=r.original_mid WHERE r.tenant_id=q.tenant_id
     AND r.next_attempt_at<=q.at AND r.status='PENDING' AND r.policy_revision=? AND r.deadline_at>q.at
     AND p.replay_approval=r.policy_revision AND r.reason='MISSING'
     AND p.status='MISSING' AND p.stream_epoch IS NOT NULL AND p.next_check_at>q.at
     AND (p.lease_until IS NULL OR p.lease_until<=q.at)
     AND (p.replay_lease_until IS NULL OR p.replay_lease_until<=q.at))
 UNION ALL
 SELECT 'CLEAN_ARCHIVE' FROM q WHERE NOT EXISTS(SELECT 1 FROM rule_quota k
     WHERE k.tenant_id=q.tenant_id AND k.quota_type='ARCHIVE_GC' AND k.reserved_at>q.at)
 UNION ALL
 SELECT 'INSPECT' FROM q WHERE NOT EXISTS(SELECT 1 FROM rule_inspection i
     WHERE i.tenant_id=q.tenant_id AND i.scheduled_date=?::date AND i.checked_at IS NOT NULL)`
