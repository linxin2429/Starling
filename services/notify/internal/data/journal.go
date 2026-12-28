package data

import (
	"context"
	"crypto/hmac"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func caller(c *biz.Call) string {
	if c.UserID != uuid.Nil {
		return "user:" + c.UserID.String()
	}
	return "service:" + c.Source
}

func claimKey(tx *gorm.DB, c *biz.Call) error {
	key := c.TenantID.String() + "/" + c.Method + "/" + c.RequestID.String()
	var won bool
	if err := one(tx.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?,0))", key), &won); err != nil {
		return err
	}
	if !won {
		return biz.ErrConflict
	}
	return nil
}

// Previous 先验明同一主体和同一规范请求。提交事务再次取锁，防止并发重入。
func (s *Store) Previous(ctx context.Context, c *biz.Call, locked bool) (*biz.Change, error) {
	t := c.TenantID
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Change, error) {
		if locked {
			if err := claimKey(tx, c); err != nil {
				return nil, err
			}
		}
		var row struct {
			ID                        uuid.UUID
			Actor                     string
			RequestHMAC, ResultCipher []byte
		}
		err := one(tx.Raw(`SELECT id, actor, request_hmac, result_cipher FROM notify_request
 WHERE tenant_id=? AND method=? AND request_id=? AND expires_at>?`, t, c.Method, c.RequestID, s.now()), &row)
		if errors.Is(err, biz.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if row.Actor != caller(c) || !hmac.Equal(c.Digest, row.RequestHMAC) {
			return nil, errorx.InvalidField("request_id", "同一请求标识不能更换调用方或参数")
		}
		out, err := unpack[biz.Change](ctx, s, t, "notify_request", "result", encrypted{
			row.ID,
			row.ResultCipher,
		})
		if err != nil {
			return nil, err
		}
		return s.visibleReplay(ctx, c.Actor, out)
	})
}

func replayResult(c *biz.Change) *biz.Change {
	out := *c
	if c.Resource != nil {
		value := *c.Resource
		value.Definition.Endpoint = dispatch.Endpoint{}
		value.Definition.Address = ""
		value.Grants = nil
		value.Approval.Query = nil
		value.Approval.AccountHash = nil
		value.Approval.Targets = nil
		out.Resource = &value
	}
	if c.Challenge != nil {
		item := *c.Challenge
		item.CodeHash = nil
		item.AddressHash = nil
		item.ConsentRef = ""
		out.Challenge = &item
	}
	if c.Inbox != nil {
		item := *c.Inbox
		item.Title, item.Body = "", ""
		out.Inbox = &item
	}
	if c.Notification != nil {
		n := *c.Notification
		n.Grants = nil
		n.Variables = nil
		out.Notification = &n
	}
	return &out
}

// Record 在同一事务写入幂等结果与无敏感内容的审计。首次失败验证码亦保留计次审计。
func (s *Store) Record(ctx context.Context, c *biz.Call, v *biz.Change) error {
	t := c.TenantID
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if !v.Noop {
		entry, err := auditChange(c, v)
		if err != nil {
			return err
		}
		if err := s.auditor.Record(ctx, tx, entry); err != nil {
			return err
		}
	}
	if c.RequestID == uuid.Nil {
		return nil
	}
	id, now, who := s.ids.New(), s.now(), caller(c)
	cipher, version, err := s.encrypt(ctx, aad(t, id, "notify_request", "result"), replayResult(v))
	if err != nil {
		return err
	}
	return changed(tx.Exec(`INSERT INTO notify_request
 (id,tenant_id,method,request_id,actor,request_hmac,result_cipher,key_version,expires_at,
 created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(tenant_id,method,request_id) DO UPDATE SET
 id=EXCLUDED.id,actor=EXCLUDED.actor,request_hmac=EXCLUDED.request_hmac,
 result_cipher=EXCLUDED.result_cipher,key_version=EXCLUDED.key_version,expires_at=EXCLUDED.expires_at,
 created_at=EXCLUDED.created_at,updated_at=EXCLUDED.updated_at,
 created_by=EXCLUDED.created_by,updated_by=EXCLUDED.updated_by
 WHERE notify_request.expires_at<=EXCLUDED.created_at`,
		id, t, c.Method, c.RequestID, who, c.Digest, cipher, version, now.Add(24*time.Hour),
		now, now, who, who))
}

func auditState(v string) proto.Message {
	if v == "" {
		return nil
	}
	return &structpb.Struct{Fields: map[string]*structpb.Value{"state": structpb.NewStringValue(v)}}
}

func auditChange(c *biz.Call, v *biz.Change) (audit.Entry, error) {
	noun, ok := map[string][2]string{
		"channel": {"Channel", "notificationChannels"}, "template": {"Template", "notificationTemplates"},
		"contact": {"Contact", "notificationContacts"}, "route": {"NotificationRoute", "notificationRoutes"},
		"inbox": {"InboxMessage", "inboxMessages"}, "announcement": {"Announcement", "announcements"},
		"preference": {"MyPreference", "notificationPreferences"}, "notification": {
			"Notification",
			"notifications",
		},
	}[v.Entity]
	action, valid := map[string]string{
		"create": "created", "update": "updated", "delete": "deleted", "submit": "submitted",
		"publish": "published", "reject": "rejected", "disable": "disabled", "withdraw": "withdrawn",
		"rotateSecret": "secret_rotated", "test": "tested", "send_test": "test_sent",
		"read": "read", "request_verification": "verification_requested", "verify": "verified",
		"retry": "retried",
	}[v.Action]
	if !ok || !valid {
		return audit.Entry{}, biz.ErrIntegrity
	}
	name := v.Name
	if v.Entity == "preference" {
		name = c.UserID.String()
	}
	e := audit.Entry{
		TenantID: c.TenantID.String(), Entity: v.Entity, Action: action, Method: c.Method,
		ResourceType: "notify.iot/" + noun[0], ResourceName: noun[1] + "/" + name,
		Old: auditState(v.Before), New: auditState(v.After),
	}
	if v.VerificationFailed {
		e.Result = eventv1.AuditRecord_RESULT_FAILED
		e.ErrorReason = "NOTIFY_TARGET_UNVERIFIED"
	}
	return e, nil
}

func (s *Store) visibleReplay(ctx context.Context, a biz.Actor, out *biz.Change) (*biz.Change, error) {
	var err error
	if out.Inbox != nil && out.Action == "read" {
		out.Inbox, err = s.Inbox(ctx, a, out.Inbox.ID, false)
		if err != nil {
			return nil, err
		}
		if !out.Inbox.DeletedAt.IsZero() {
			return nil, biz.ErrNotFound
		}
	}
	return out, nil
}
