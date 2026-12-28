package data

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

const repairMethod = "notify.repair-intake.v1"

func recorded(tx *gorm.DB, o *biz.RepairOrder) (bool, error) {
	var row struct{ Approval []byte }
	err := one(tx.Raw(`SELECT approval_sha256 AS approval FROM notify_intake_repair
 WHERE tenant_id=? AND request_id=?`, o.TenantID, o.RequestID), &row)
	if errors.Is(err, biz.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !bytes.Equal(row.Approval, o.ApprovalDigest[:]) {
		return false, biz.ErrConflict
	}
	return true, nil
}

// RepairRecorded 只认可同一份已验签工单。不同审批内容不能复用请求 ID。
func (s *Store) RepairRecorded(ctx context.Context, o *biz.RepairOrder) (bool, error) {
	return read(ctx, s, o.TenantID, func(_ context.Context, tx *gorm.DB) (bool, error) {
		return recorded(tx, o)
	})
}

type repairCandidate struct {
	ID, NotificationID, ActionID uuid.UUID
	Source                       string
	CreatedAt                    time.Time
}

func candidateForRepair(tx *gorm.DB, o *biz.RepairOrder) (*repairCandidate, error) {
	var row repairCandidate
	// 与原接管、冲突流水、原 inbox、原 resolve 工作项逐一匹配。禁止凭工单重建任何缺失证据。
	err := one(tx.Raw(`SELECT i.id,i.notification_id,i.action_id,i.source,i.created_at
 FROM notification_intake i
 JOIN notify_issue q ON q.tenant_id=i.tenant_id AND q.object_id=i.mid
 JOIN notify_work w ON w.tenant_id=i.tenant_id AND w.object_id=i.mid
 JOIN mq_inbox m ON m.consumer='notify-send' AND m.mid=i.mid
 WHERE i.tenant_id=? AND i.mid=? AND i.state='quarantined' AND i.payload_cipher IS NULL
 AND i.request_digest=? AND i.updated_at=? AND i.created_at<=i.updated_at
 AND q.id=? AND q.stage='intake_conflict' AND q.resolved_at IS NULL
 AND w.kind='resolve' AND w.finished_at IS NOT NULL AND w.lease_until IS NULL
 FOR UPDATE OF i,q,w FOR KEY SHARE OF m`, o.TenantID, o.Intent.MID, o.CandidateDigest[:],
		o.QuarantinedAt, o.IssueID), &row)
	if err != nil {
		return nil, err
	}
	// 只在未绑定时更换隔离候选。新旧两组身份任一已占用都不能通过修复改写。
	for _, p := range []struct {
		id, action uuid.UUID
		source     string
	}{
		{row.NotificationID, row.ActionID, row.Source},
		{o.Intent.ID, o.Intent.ActionID, o.Intent.Source},
	} {
		var exists bool
		err := one(tx.Raw(`SELECT EXISTS(SELECT 1 FROM notification_identity WHERE tenant_id=?
 AND (notification_id=? OR (source=? AND action_id=?)))
 OR EXISTS(SELECT 1 FROM notification WHERE tenant_id=? AND id=?)`,
			o.TenantID, p.id, p.source, p.action, o.TenantID, p.id), &exists)
		if err != nil {
			return nil, err
		}
		if exists {
			return nil, biz.ErrConflict
		}
	}
	return &row, nil
}

// RestoreIntake 对原工作项换代，确保隔离前已经领走的旧任务不能再提交。检查模式只取锁核验。
func (s *Store) RestoreIntake(ctx context.Context, o *biz.RepairOrder, apply bool,
	valid func() bool,
) (biz.RepairResult, error) {
	var result biz.RepairResult
	err := s.Tx(ctx, o.TenantID, func(ctx context.Context) error {
		tx, err := s.tx(ctx, o.TenantID)
		if err != nil {
			return err
		}
		if err := claimKey(tx, &biz.Call{
			Actor:  biz.Actor{TenantID: o.TenantID},
			Method: repairMethod, RequestID: o.RequestID,
		}); err != nil {
			return err
		}
		done, err := recorded(tx, o)
		if err != nil {
			return err
		}
		if done {
			result = biz.RepairRecorded
			return nil
		}
		row, err := candidateForRepair(tx, o)
		if err != nil {
			return err
		}
		if !valid() {
			return biz.ErrDenied
		}
		result = biz.RepairChecked
		if !apply {
			return nil
		}
		if err := s.restoreCandidate(ctx, tx, row, o); err != nil {
			return err
		}
		if !valid() {
			return biz.ErrDenied
		}
		result = biz.RepairApplied
		return nil
	})
	if err != nil {
		return "", err
	}
	return result, nil
}

func (s *Store) restoreCandidate(ctx context.Context, tx *gorm.DB, row *repairCandidate, o *biz.RepairOrder) error {
	t, by, now := o.TenantID, o.Approver.String(), s.now()
	saved := o.Intent
	saved.IntakeAt = row.CreatedAt
	cipher, version, err := s.encrypt(ctx, aad(t, row.ID, "notification_intake", "payload"), &saved)
	if err != nil {
		return err
	}
	if err := changed(tx.Exec(`UPDATE notification_intake SET state='pending',source=?,notification_id=?,
 action_id=?,request_digest=?,expires_at=?,payload_cipher=?,key_version=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND state='quarantined' AND request_digest=? AND updated_at=?`,
		saved.Source, saved.ID, saved.ActionID, saved.Digest, saved.ExpiresAt, cipher, version, now, by,
		t, row.ID, o.CandidateDigest[:], o.QuarantinedAt)); err != nil {
		return err
	}
	if err := changed(tx.Exec(`UPDATE notify_work SET finished_at=NULL,due_at=?,trace_parent=NULL,
 generation=generation+1,updated_at=?,updated_by=? WHERE tenant_id=? AND kind='resolve' AND object_id=?
 AND finished_at IS NOT NULL AND lease_until IS NULL`, now, now, by, t, saved.MID)); err != nil {
		return err
	}
	if err := changed(tx.Exec(`UPDATE notify_issue SET resolved_at=?,updated_at=?,updated_by=?
 WHERE tenant_id=? AND id=? AND resolved_at IS NULL`, now, now, by, t, o.IssueID)); err != nil {
		return err
	}
	if err := s.refresh(tx, t, false); err != nil {
		return err
	}
	return s.recordRepair(ctx, tx, o)
}

func (s *Store) recordRepair(ctx context.Context, tx *gorm.DB, o *biz.RepairOrder) error {
	t, by, now := o.TenantID, o.Approver.String(), s.now()
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(grpcx.HeaderRequestID, o.RequestID.String()))
	after := &structpb.Struct{Fields: map[string]*structpb.Value{
		"state":           structpb.NewStringValue("pending"),
		"inspector_id":    structpb.NewStringValue(o.Inspector.String()),
		"mid":             structpb.NewStringValue(o.Intent.MID.String()),
		"approval_sha256": structpb.NewStringValue(hex.EncodeToString(o.ApprovalDigest[:])),
		"external_denied": structpb.NewBoolValue(o.Intent.ExternalDenied),
	}}
	auditID, err := s.auditor.RecordID(ctx, tx, audit.Entry{
		TenantID: t.String(), Entity: "integrity", Action: "repaired",
		Actor:        &audit.Actor{Type: principal.TypeUser, ID: by, TenantID: t.String()},
		ResourceType: "notify.iot/IntegrityIssue", ResourceName: "integrityIssues/" + o.Intent.MID.String(),
		Method: repairMethod, Permission: "notify:route:publish",
		Old: auditState("quarantined"), New: after, ChangedFields: []string{"state"},
	})
	if err != nil {
		return err
	}
	return changed(tx.Exec(`INSERT INTO notify_intake_repair(id,tenant_id,request_id,issue_id,mid,inspector_id,
 approver_id,audit_id,candidate_digest,request_digest,wire_sha256,approval_sha256,isolation_sha256,external_denied,
 created_at,updated_at,created_by,updated_by) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		s.ids.New(), t, o.RequestID, o.IssueID, o.Intent.MID, o.Inspector, o.Approver, auditID,
		o.CandidateDigest[:], o.Intent.Digest, o.WireDigest[:], o.ApprovalDigest[:], o.IsolationDigest[:],
		o.Intent.ExternalDenied, now, now, by, by))
}
