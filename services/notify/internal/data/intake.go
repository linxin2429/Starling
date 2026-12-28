package data

import (
	"context"
	"crypto/hmac"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq/inbox"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// Stage 原子接管合法信封。只登记传输消息，来源业务身份必须留待回源成功后占用。
func (s *Store) Stage(ctx context.Context, t uuid.UUID, in *biz.Intent) (string, error) {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return "", err
	}
	first, err := inbox.MarkTx(ctx, tx, "notify-send", in.MID)
	if err != nil {
		return "", err
	}
	if !first {
		return s.repeated(ctx, tx, t, in)
	}
	id, now := s.ids.New(), s.now()
	saved := *in
	saved.IntakeAt = now
	cipher, version, err := s.encrypt(ctx, aad(t, id, "notification_intake", "payload"), &saved)
	if err != nil {
		return "", err
	}
	q := tx.Exec(`INSERT INTO notification_intake(id,tenant_id,mid,source,notification_id,action_id,
 request_digest,state,expires_at,payload_cipher,key_version,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,'pending',?,?,?,?,?,?,?) ON CONFLICT(tenant_id,mid) DO NOTHING`,
		id, t, in.MID, in.Source, in.ID, in.ActionID, in.Digest, in.ExpiresAt, cipher,
		version, now, now, system, system)
	if q.Error != nil {
		return "", q.Error
	}
	if q.RowsAffected == 0 {
		return s.repeated(ctx, tx, t, in)
	}
	if err := s.schedule(tx, t, "resolve", in.MID, now); err != nil {
		return "", err
	}
	return "accepted", nil
}

func (s *Store) repeated(ctx context.Context, tx *gorm.DB, t uuid.UUID, in *biz.Intent) (string, error) {
	var row struct {
		RequestDigest []byte
		State         string
	}
	err := one(tx.Raw(`SELECT request_digest,state FROM notification_intake WHERE tenant_id=? AND mid=? FOR UPDATE`,
		t, in.MID), &row)
	if err != nil && !errors.Is(err, biz.ErrNotFound) {
		return "", err
	}
	if err == nil && hmac.Equal(in.Digest, row.RequestDigest) {
		return "duplicate", nil
	}
	if row.State == "pending" {
		now := s.now()
		err = tx.Exec(`UPDATE notification_intake SET state='quarantined',payload_cipher=NULL,updated_at=?
 WHERE tenant_id=? AND mid=? AND state='pending'`, now, t, in.MID).Error
		if err != nil {
			return "", err
		}
		err = tx.Exec(`UPDATE notify_work SET finished_at=?,lease_until=NULL,updated_at=?
 WHERE tenant_id=? AND kind='resolve' AND object_id=? AND finished_at IS NULL`, now, now, t, in.MID).Error
		if err != nil {
			return "", err
		}
	}
	return "quarantined", s.issue(ctx, tx, t, in.MID, "intake_conflict")
}

func (s *Store) issue(ctx context.Context, tx *gorm.DB, t, id uuid.UUID, stage string) error {
	now := s.now()
	q := tx.Exec(`INSERT INTO notify_issue(id,tenant_id,stage,object_id,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING`, s.ids.New(), t, stage, id, now, now, system, system)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	who := audit.SystemActor("notify")
	return s.auditor.Record(ctx, tx, audit.Entry{
		TenantID: t.String(), Entity: "integrity", Action: "quarantined",
		ResourceType: "notify.iot/IntegrityIssue",
		ResourceName: "integrityIssues/" + id.String(), Actor: &who, New: auditState(stage),
	})
}

// Staged 未经来源确认前只按 mid 读取。
func (s *Store) Staged(ctx context.Context, t, mid uuid.UUID) (*biz.Intent, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Intent, error) {
		var row encrypted
		err := one(tx.Raw(`SELECT id,payload_cipher AS cipher FROM notification_intake
 WHERE tenant_id=? AND mid=? AND state='pending'`, t, mid), &row)
		if err != nil {
			return nil, err
		}
		return unpack[biz.Intent](ctx, s, t, "notification_intake", "payload", row)
	})
}

// CompleteStage 以摘要和状态复核预处理结果，清除暂存正文并保留幂等证据。
func (s *Store) CompleteStage(ctx context.Context, t, mid uuid.UUID, digest []byte, status string) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if status == "quarantined" {
		if err := s.issue(ctx, tx, t, mid, "untrusted_source"); err != nil {
			return err
		}
	}
	return changed(tx.Exec(`UPDATE notification_intake SET state=?,payload_cipher=NULL,updated_at=?
 WHERE tenant_id=? AND mid=? AND request_digest=? AND state='pending'`, status, s.now(), t, mid, digest))
}

// Bind 只有已核验的来源可调用。跨月按通知 ID 与来源动作分别去重，冲突绝不重建业务目标。
func (s *Store) Bind(ctx context.Context, t uuid.UUID, n *biz.Notification) (bool, error) {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return false, err
	}
	q := tx.Exec(`INSERT INTO notification_identity(id,tenant_id,source,action_id,notification_id,
 notification_at,request_digest,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING`,
		s.ids.New(), t, n.Source, n.ActionID, n.ID, n.CreatedAt, n.Digest, n.CreatedAt,
		n.UpdatedAt, system, system)
	if q.Error != nil {
		return false, q.Error
	}
	if q.RowsAffected == 0 {
		return false, s.matchOriginal(ctx, tx, t, n)
	}
	if err := s.persistNotification(ctx, tx, t, n, true); err != nil {
		return false, err
	}
	return true, nil
}

func (s *Store) matchOriginal(ctx context.Context, tx *gorm.DB, t uuid.UUID, n *biz.Notification) error {
	var same bool
	err := one(tx.Raw(`SELECT EXISTS(SELECT 1 FROM notification_identity WHERE tenant_id=?
 AND notification_id=? AND source=? AND action_id=? AND request_digest=?)`, t, n.ID,
		n.Source, n.ActionID, n.Digest), &same)
	if err != nil || same {
		return err
	}
	if err := s.issue(ctx, tx, t, n.ID, "identity_conflict"); err != nil {
		return err
	}
	return tx.Exec(`UPDATE notification_intake SET state='quarantined',updated_at=?
 WHERE tenant_id=? AND mid=? AND request_digest=?`, s.now(), t, n.MID, n.Digest).Error
}
