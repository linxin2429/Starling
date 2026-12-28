package workflow

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (s *Store) archiveAudit(ctx context.Context, tx *gorm.DB, tenant, execution, id, op string) error {
	actor := audit.SystemActor("rule")
	record, err := s.Audit.Build(ctx, audit.Entry{
		TenantID: tenant, Entity: "archive", Action: op, Actor: &actor, ResourceType: "rule.iot/RuleExecution",
		ResourceName: "ruleExecutions/" + execution, Permission: "data:ruleExecution:batchCheck",
		Method: "internal.rule.archive",
	})
	if err != nil {
		return err
	}
	record.Id = id
	mid, err := idgen.Parse(id)
	if err != nil {
		return err
	}
	tid, err := idgen.Parse(tenant)
	if err != nil {
		return err
	}
	return s.Writer.Add(ctx, tx, mq.Event{
		ID: mid, Tenant: tid, Subject: mq.AuditSubject("rule", "archive", op),
		Source: mq.SourceOf("rule"), Type: audit.CEType, Time: record.GetOccurTime().AsTime(), Payload: record,
	})
}

func (s *Store) planReplay(
	ctx context.Context, tx *gorm.DB, r wf.ArchiveRecord, execution string, no int64, at time.Time,
) error {
	auditID := s.id()
	tenant, err := idgen.Parse(r.TenantID)
	if err != nil {
		return err
	}
	var approved int64
	q := tx.Raw(`INSERT INTO rule_replay(id,tenant_id,original_mid,replay_no,subject,headers,payload,wire_digest,
        policy_revision,reason,audit_id,deadline_at,status,next_attempt_at,created_at,updated_at)
        SELECT ?,tenant_id,id,?,subject,headers,payload,wire_digest,?,'MISSING',?,record_time+INTERVAL '30 days',
        'PENDING',?,?,?
        FROM rule_archive_pending WHERE tenant_id=? AND id=? AND replay_no=? AND status='MISSING'
          AND subject=? AND headers IS NOT NULL AND payload IS NOT NULL AND encode(sha256(payload),'hex')=wire_digest
        ON CONFLICT (tenant_id,original_mid) WHERE status='PENDING' DO UPDATE SET
            policy_revision=excluded.policy_revision,audit_id=excluded.audit_id,updated_at=excluded.updated_at,
            next_attempt_at=GREATEST(rule_replay.next_attempt_at,excluded.next_attempt_at)
            WHERE rule_replay.reason='MISSING' AND rule_replay.policy_revision<excluded.policy_revision
              AND rule_replay.replay_no=excluded.replay_no-1 AND rule_replay.wire_digest=excluded.wire_digest
              AND rule_replay.headers=excluded.headers AND rule_replay.payload=excluded.payload
              AND rule_replay.subject=excluded.subject AND rule_replay.deadline_at>excluded.updated_at
            RETURNING replay_no`, s.id(), no, s.ReplayPolicy, auditID,
		at, at, at, r.TenantID, r.ID, no-1, mq.RuleExecSubject(tenant)).Scan(&approved)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	err = one(tx.Exec("UPDATE rule_archive_pending SET replay_no=? WHERE tenant_id=? AND id=? AND replay_no=?",
		approved, r.TenantID, r.ID, no-1))
	if err != nil {
		return err
	}
	return s.archiveAudit(ctx, tx, r.TenantID, execution, auditID, "approved")
}

// ClaimReplay 使用租户额度限制补偿流量，重新发送同一编号前等待原通信窗口。
func (s *Store) ClaimReplay(ctx context.Context, tenant string) (wf.Replay, bool, error) {
	var r wf.Replay
	if s.ReplayPolicy <= 0 {
		return r, false, nil
	}
	now := s.now()
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		err := tx.Raw(`SELECT p.id,p.tenant_id,p.rule_id,p.record_time AS record_at,p.wire_digest AS digest,
            p.published_at,p.replayed_at,p.stream_epoch,p.stream_sequence,p.replay_sequence,p.lease,
            r.replay_no AS number,r.policy_revision AS policy,r.subject,
        r.headers,r.payload AS data
            FROM rule_replay r JOIN rule_archive_pending p ON r.tenant_id=p.tenant_id AND r.original_mid=p.id
            WHERE r.tenant_id=? AND r.next_attempt_at<=? AND r.status='PENDING' AND r.policy_revision=?
            AND r.deadline_at>? AND r.replay_no=p.replay_no AND p.status='MISSING' AND r.wire_digest=p.wire_digest
            AND r.reason='MISSING' AND p.stream_epoch IS NOT NULL AND p.stream_sequence IS NOT NULL
            AND p.replay_approval=r.policy_revision AND p.next_check_at>?
            AND r.headers=p.headers AND r.payload=p.payload AND r.subject=p.subject
            AND (p.replay_lease_until IS NULL OR p.replay_lease_until<=?)
            AND (p.lease_until IS NULL OR p.lease_until<=?) ORDER BY r.next_attempt_at,r.id LIMIT 1
            FOR UPDATE OF p,r SKIP LOCKED`, tenant, now, s.ReplayPolicy, now, now, now, now).Scan(&r).Error
		if err != nil || r.ID == "" {
			return err
		}
		return s.reserve(tx, &r, now)
	})
	return r, r.ID != "", err
}

func (s *Store) reserve(tx *gorm.DB, r *wf.Replay, now time.Time) error {
	if r.Digest != wireDigest(r.Data) || !r.MayReplay(now) {
		return corrupt()
	}
	second := now.Truncate(time.Second)
	q := tx.Exec(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,reserved_at,created_at,updated_at)
        VALUES (?,?,'REPLAY',1,?,?,?) ON CONFLICT (tenant_id,quota_type) DO UPDATE SET
        used=CASE WHEN rule_quota.reserved_at<excluded.reserved_at THEN 1 ELSE rule_quota.used+1 END,
        reserved_at=excluded.reserved_at,updated_at=excluded.updated_at
        WHERE rule_quota.reserved_at<excluded.reserved_at OR (rule_quota.reserved_at=excluded.reserved_at AND
        rule_quota.used<2)`,
		s.id(), r.TenantID, second, now, now)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected == 0 {
		r.ID = ""
		return nil
	}
	err := one(tx.Exec(`UPDATE rule_replay SET next_attempt_at=?,updated_at=?
        WHERE tenant_id=? AND original_mid=? AND replay_no=? AND status='PENDING'`,
		now.Add(leaseDuration), now, r.TenantID, r.ID, r.Number))
	if err != nil {
		return err
	}
	r.Lease++
	return one(tx.Exec(`UPDATE rule_archive_pending SET lease=?,replay_lease_until=?,updated_at=?
        WHERE tenant_id=? AND id=?`,
		r.Lease, now.Add(leaseDuration), now, r.TenantID, r.ID))
}

// Sent 只登记补偿的 PubAck，核销必须等下一次精确内容核查。
func (s *Store) Sent(ctx context.Context, r wf.Replay, ack time.Time) error {
	return s.transaction(ctx, r.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := one(tx.Exec(`UPDATE rule_archive_pending SET replayed_at=?,replay_sequence=?,next_check_at=?,
            replay_lease_until=NULL,replay_approval=0,updated_at=?
            WHERE tenant_id=? AND id=? AND replay_no=? AND lease=? AND replay_lease_until>? AND status='MISSING'`,
			ack, r.ReplaySequence, ack.Add(time.Minute), ack, r.TenantID, r.ID, r.Number, r.Lease, ack))
		if err != nil {
			return err
		}
		return one(tx.Exec(`UPDATE rule_replay SET status='CONFIRMED',confirmed_at=?,updated_at=?,next_attempt_at=NULL,
            headers=''::bytea,payload=''::bytea
            WHERE tenant_id=? AND original_mid=? AND replay_no=? AND status='PENDING'`,
			ack, ack, r.TenantID, r.ID, r.Number))
	})
}

// DeferReplay 仅释放本次明确未发出的单键租约。未知通信结果须保持重试编号和等待期。
func (s *Store) DeferReplay(ctx context.Context, r wf.Replay) error {
	at := s.now()
	return s.transaction(ctx, r.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := one(tx.Exec(`UPDATE rule_archive_pending SET replay_lease_until=NULL,updated_at=?
            WHERE tenant_id=? AND id=? AND replay_no=? AND lease=? AND replay_lease_until>? AND status='MISSING'`,
			at, r.TenantID, r.ID, r.Number, r.Lease, at))
		if err != nil {
			return err
		}
		return one(tx.Exec(`UPDATE rule_replay SET next_attempt_at=?,updated_at=? WHERE tenant_id=? AND original_mid=?
            AND replay_no=? AND policy_revision=? AND reason='MISSING' AND status='PENDING'`,
			at.Add(5*time.Second), at, r.TenantID, r.ID, r.Number, r.Policy))
	})
}
