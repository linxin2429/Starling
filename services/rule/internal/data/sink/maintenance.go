package sink

import (
	"context"
	"time"

	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
)

// Sweep 每批只在一个租户内处理有界记录。过期不改变任何已经写出的不确定性。
func (s *Store) Sweep(ctx context.Context, tenant string) error {
	if s.Registry[tenant].Group == "" {
		return biz.ErrDenied
	}
	if err := s.expire(ctx, tenant); err != nil {
		return err
	}
	if err := s.auditTests(ctx, tenant); err != nil {
		return err
	}
	if err := s.archive(ctx, tenant); err != nil {
		return err
	}
	return s.compact(ctx, tenant)
}

func (s *Store) expire(ctx context.Context, tenant string) error {
	return s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		now := s.now()
		if err := s.expirePointers(tx, tenant, now); err != nil {
			return err
		}
		err := tx.Exec(`UPDATE rule_replay r SET status='EXPIRED',next_attempt_at=NULL,updated_at=?
            FROM rule_sink_dispatch f WHERE r.tenant_id=? AND f.tenant_id=r.tenant_id
            AND r.original_mid=f.action_id AND f.state='EXPIRED' AND f.replay_count=r.replay_no
            AND r.status='PENDING' AND r.reason='SINK_MISSING'`, now, tenant).Error
		if err != nil {
			return db.MapError(err)
		}
		err = tx.Exec(`WITH stale AS (SELECT id FROM rule_sink_dispatch
            WHERE tenant_id=? AND deadline<=? AND payload_cipher IS NOT NULL
            ORDER BY deadline,id LIMIT 1000 FOR UPDATE SKIP LOCKED)
            UPDATE rule_sink_dispatch f SET payload_cipher=NULL,updated_by=?
            FROM stale WHERE f.tenant_id=? AND f.id=stale.id`, tenant, now, system, tenant).Error
		if err != nil {
			return db.MapError(err)
		}
		err = tx.Exec(`UPDATE rule_sink_test SET state='EXPIRED',reason='PROBE_TIMEOUT',updated_at=?,updated_by=?
            WHERE tenant_id=? AND deadline<=? AND state IN ('QUEUED','RUNNING')`, now, system, tenant, now).Error
		if err != nil {
			return db.MapError(err)
		}
		return db.MapError(tx.Exec(`WITH stale AS (SELECT c.id FROM rule_sink_credential c
            WHERE c.tenant_id=? AND c.state='DRAINING' AND c.updated_at<=?
            AND NOT EXISTS (SELECT 1 FROM rule_sink_dispatch f WHERE f.tenant_id=c.tenant_id
                AND f.target_id=c.target_id AND f.signature_version=c.credential_version
                AND (f.released_at IS NULL OR f.payload_cipher IS NOT NULL))
            ORDER BY c.updated_at,c.id LIMIT 1000 FOR UPDATE OF c SKIP LOCKED)
            UPDATE rule_sink_credential c SET state='REVOKED',revoked_at=?,updated_at=?,updated_by=?
            FROM stale WHERE c.tenant_id=? AND c.id=stale.id`,
			tenant, now.Add(-biz.LeasePeriod), now, now, system, tenant).Error)
	})
}

// 分两条语句处理超期，取得短锁后重新观察接管证据。若另一事务正接管或发布，则留到下一轮。
// 单条 CTE 即使取得锁仍使用等待前的快照，可能错过刚提交的接管记录。
func (s *Store) expirePointers(tx *gorm.DB, tenant string, now time.Time) error {
	var ids []string
	err := tx.Raw(`WITH candidates AS MATERIALIZED(
        SELECT f.id,f.action_id FROM rule_sink_dispatch f WHERE f.tenant_id=? AND f.deadline<=?
        AND f.state IN ('PENDING','PUBLISHED') AND f.handoff_at IS NULL
        AND (f.lease_until IS NULL OR f.lease_until<=?)
        AND (f.publish_seq=0 OR NOT EXISTS(SELECT 1 FROM rule_delivery d
            WHERE d.tenant_id=f.tenant_id AND d.action_id=f.action_id))
        ORDER BY f.deadline,f.id LIMIT 1000 FOR UPDATE OF f SKIP LOCKED)
        SELECT id FROM candidates WHERE pg_try_advisory_xact_lock(
            hashtextextended(? || '/sink/' || action_id::text,0))`, tenant, now, now, tenant).Scan(&ids).Error
	if err != nil || len(ids) == 0 {
		return db.MapError(err)
	}
	return db.MapError(tx.Exec(`UPDATE rule_sink_dispatch f SET state='EXPIRED',reason='HANDOFF_EXPIRED',
        payload_cipher=NULL,transport_revision=transport_revision+1,updated_at=?,updated_by=?
        WHERE f.tenant_id=? AND f.id IN ? AND (f.publish_seq=0 OR NOT EXISTS(SELECT 1 FROM rule_delivery d
            WHERE d.tenant_id=f.tenant_id AND d.action_id=f.action_id))`, now, system, tenant, ids).Error)
}

func (s *Store) compact(ctx context.Context, tenant string) error {
	return s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		now := s.now()
		week := now.Add(-7 * 24 * time.Hour)
		err := tx.Exec(`DELETE FROM rule_sink_request WHERE tenant_id=? AND id IN
            (SELECT id FROM rule_sink_request WHERE tenant_id=? AND created_at<=?
             ORDER BY created_at,id LIMIT 1000 FOR UPDATE SKIP LOCKED)`, tenant, tenant, now.Add(-24*time.Hour)).Error
		if err != nil {
			return db.MapError(err)
		}
		err = tx.Exec(`DELETE FROM rule_sink_test WHERE tenant_id=? AND id IN
            (SELECT id FROM rule_sink_test WHERE tenant_id=? AND updated_at<=? AND audit_id IS NOT NULL
            AND state IN ('PASSED','FAILED','EXPIRED') ORDER BY updated_at,id LIMIT 1000 FOR UPDATE SKIP LOCKED)`,
			tenant, tenant, week).Error
		if err != nil {
			return db.MapError(err)
		}
		// 同一批先删除已经解除引用的工作项，再删除其原意图。保留期从责任移交后计算。
		return db.MapError(tx.Exec(`WITH settled AS (
            SELECT f.action_id FROM rule_sink_dispatch f
            WHERE f.tenant_id=? AND f.released_at<=? AND f.applied_revision>0
            AND NOT EXISTS (SELECT 1 FROM rule_action a WHERE a.tenant_id=f.tenant_id AND a.id=f.action_id)
            AND NOT EXISTS (SELECT 1 FROM rule_delivery d WHERE d.tenant_id=f.tenant_id
                AND d.action_id=f.action_id AND d.has_unresolved AND d.closed_at IS NULL)
            ORDER BY f.released_at,f.id LIMIT 1000 FOR UPDATE OF f SKIP LOCKED),
            removed AS (DELETE FROM rule_delivery d USING settled
                WHERE d.tenant_id=? AND d.action_id=settled.action_id)
            DELETE FROM rule_sink_dispatch f USING settled WHERE f.tenant_id=? AND f.action_id=settled.action_id`,
			tenant, week, tenant, tenant).Error)
	})
}

func (s *Store) auditTests(ctx context.Context, tenant string) error {
	return s.tx(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		var rows []struct {
			ID, TargetID, State, CreatedBy    string
			TargetRevision, CredentialVersion int64
		}
		err := tx.Raw(`SELECT id,target_id,state,created_by,target_revision,credential_version FROM rule_sink_test
            WHERE tenant_id=? AND audit_id IS NULL AND state IN ('PASSED','FAILED','EXPIRED')
            ORDER BY updated_at,id LIMIT 32 FOR UPDATE SKIP LOCKED`, tenant).Scan(&rows).Error
		if err != nil {
			return db.MapError(err)
		}
		for _, r := range rows {
			proof, err := structpb.NewStruct(map[string]any{
				"test_id": r.ID, "state": r.State, "initiated_by": r.CreatedBy,
				"target_revision": r.TargetRevision, "credential_version": r.CredentialVersion,
			})
			if err != nil {
				return biz.ErrCorrupt.WithCause(err)
			}
			id, err := s.Audit.RecordID(ctx, tx, audit.Entry{
				TenantID: tenant, Entity: "sink", Action: "test_finished", ResourceType: "rule.iot/RuleSink",
				ResourceName: "ruleSinks/" + r.TargetID, Actor: new(audit.SystemActor("rule")), New: proof,
			})
			if err != nil {
				return err
			}
			// updated_at 是成功证明的有效期起点，审计移交不得延长它。
			if err := updated(tx.Exec(`UPDATE rule_sink_test SET audit_id=?
                WHERE tenant_id=? AND id=? AND audit_id IS NULL`, id, tenant, r.ID)); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) archive(ctx context.Context, tenant string) error {
	var actions []string
	err := s.tx(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		return db.MapError(tx.Raw(`SELECT action_id FROM rule_delivery WHERE tenant_id=? AND state='UNKNOWN'
            AND has_unresolved AND closed_at IS NULL AND last_write_at<=?
            ORDER BY last_write_at,id LIMIT 32`, tenant, s.now().Add(-biz.EvidenceWindow)).Scan(&actions).Error)
	})
	if err != nil {
		return err
	}
	for _, action := range actions {
		if err := s.closeUnresolved(ctx, tenant, action); err != nil {
			return err
		}
	}
	return nil
}

type closure struct {
	ActionID, TargetID, DeliveryID, AttemptID, GrantID, Reason string
	TargetRevision, ReservedBytes                              int64
	PayloadDigest, EvidenceDigest                              []byte
	IsSerial                                                   bool
	HasAttempt                                                 bool
}

func (s *Store) closeUnresolved(ctx context.Context, tenant, action string) error {
	return s.tx(ctx, tenant, func(ctx context.Context, tx *gorm.DB) error {
		now := s.now()
		var v closure
		res := tx.Raw(`SELECT f.action_id,f.target_id,f.target_revision,f.reserved_bytes,f.grant_id,f.payload_digest,
            d.id AS delivery_id,d.attempt_id,d.reason,a.evidence_digest,r.is_serial,a.id IS NOT NULL AS has_attempt
            FROM rule_sink_dispatch f JOIN rule_delivery d ON d.tenant_id=f.tenant_id AND d.action_id=f.action_id
            LEFT JOIN rule_delivery_attempt a ON a.tenant_id=d.tenant_id AND a.delivery_id=d.id
                AND a.created_at=d.attempt_at AND a.id=d.attempt_id
            JOIN rule_sink_runtime r ON r.tenant_id=f.tenant_id AND r.target_id=f.target_id
                AND r.target_revision=f.target_revision
            WHERE f.tenant_id=? AND f.action_id=? AND f.released_at IS NULL AND f.handoff_at IS NOT NULL
                AND d.state='UNKNOWN' AND d.has_unresolved AND d.closed_at IS NULL AND d.last_write_at<=?
            FOR UPDATE OF f,d SKIP LOCKED`, tenant, action, now.Add(-biz.EvidenceWindow)).Scan(&v)
		if res.Error != nil || res.RowsAffected == 0 {
			return db.MapError(res.Error)
		}
		if !v.HasAttempt || len(v.PayloadDigest) != 32 {
			return biz.ErrCorrupt
		}
		if err := s.writeClosure(ctx, tx, tenant, &v, now); err != nil {
			return err
		}
		if err := s.adjust(tx, tenant, v.TargetID, v.ReservedBytes, -1, 0); err != nil {
			return err
		}
		if err := updated(tx.Exec(`UPDATE rule_delivery SET closed_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND id=? AND closed_at IS NULL`, now, now, system, tenant, v.DeliveryID)); err != nil {
			return err
		}
		return updated(tx.Exec(`
            UPDATE rule_sink_dispatch SET payload_cipher=NULL,released_at=?,updated_at=?,updated_by=?
            WHERE tenant_id=? AND action_id=? AND released_at IS NULL`, now, now, system, tenant, action))
	})
}

func (s *Store) writeClosure(ctx context.Context, tx *gorm.DB, tenant string, v *closure, now time.Time) error {
	proof, err := structpb.NewStruct(map[string]any{
		"delivery_id": v.DeliveryID, "action_id": v.ActionID, "attempt_id": v.AttemptID,
		"target_revision": v.TargetRevision, "grant_id": v.GrantID, "reason": v.Reason, "serial": v.IsSerial,
	})
	if err != nil {
		return biz.ErrCorrupt.WithCause(err)
	}
	id, err := s.Audit.RecordID(ctx, tx, audit.Entry{
		TenantID: tenant, Entity: "sink", Action: "unknown_closed", ResourceType: "rule.iot/RuleSink",
		ResourceName: "ruleSinks/" + v.TargetID, Actor: new(audit.SystemActor("rule")), New: proof,
	})
	if err != nil {
		return err
	}
	if v.IsSerial {
		if err := stopSerial(tx, tenant, v, now); err != nil {
			return err
		}
	}
	return updated(tx.Exec(`INSERT INTO rule_delivery_closure
        (id,tenant_id,target_id,target_revision,action_id,delivery_id,grant_id,payload_digest,attempt_id,
         reason,evidence_digest,closed_at,audit_id,created_at,updated_at,created_by,updated_by)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, idgen.NewString(), tenant, v.TargetID, v.TargetRevision,
		v.ActionID, v.DeliveryID, v.GrantID, v.PayloadDigest, v.AttemptID, v.Reason, v.EvidenceDigest,
		now, id, now, now, system, system))
}

func stopSerial(tx *gorm.DB, tenant string, v *closure, now time.Time) error {
	err := updated(tx.Exec(`UPDATE rule_sink SET state='DISABLED',revision=revision+1,
        send_epoch=send_epoch+1,updated_at=?,updated_by=?
        WHERE tenant_id=? AND id=? AND active_revision=?`, now, system, tenant, v.TargetID, v.TargetRevision))
	if err != nil {
		return err
	}
	return updated(tx.Exec(`UPDATE rule_sink_runtime SET is_enabled=false,send_epoch=send_epoch+1,
        serial_stop=target_revision,updated_at=?,updated_by=?
        WHERE tenant_id=? AND target_id=? AND target_revision=? AND is_serial`,
		now, system, tenant, v.TargetID, v.TargetRevision))
}
