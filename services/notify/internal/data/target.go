package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

// InsertTargets 在同一事务内批量登记跨月去重键和逻辑目标，避免等待数百次数据库往返。
func (s *Store) InsertTargets(ctx context.Context, t uuid.UUID, targets []*biz.Target) error {
	if len(targets) == 0 || len(targets) > 500 {
		return biz.ErrSelector
	}
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	keys := make([]map[string]any, 0, len(targets))
	rows := make([]map[string]any, 0, len(targets))
	for _, v := range targets {
		key := string(v.Protocol)
		if v.Protocol == dispatch.AliSMS || v.Protocol == dispatch.TencentSMS {
			key = "SMS"
		}
		version := monthOf(v.CreatedAt)
		keys = append(keys, map[string]any{
			"id": s.ids.New(), "tenant_id": t, "notification_id": v.NotificationID, "branch_key": key,
			"fingerprint_version": version, "recipient_hmac": s.blind(t, "recipient", version,
				v.Recipient.AddressHash),
			"delivery_id": v.ID, "delivery_at": v.CreatedAt, "dispatch_id": nullable(v.DispatchID),
			"created_at": v.CreatedAt, "updated_at": v.UpdatedAt, "created_by": system,
			"updated_by": system,
		})
		values, err := s.targetFields(ctx, t, v)
		if err != nil {
			return err
		}
		values["id"], values["tenant_id"], values["notification_id"] = v.ID, t, v.NotificationID
		values["branch"], values["channel_id"], values["channel_kind"] = v.Branch, v.Channel.ID, v.Protocol
		values["delivery_capable"] = v.DeliveryCapable
		values["sli_due_at"] = nullable(v.SLIDueAt)
		values["created_at"], values["created_by"] = v.CreatedAt, system
		rows = append(rows, values)
	}
	if err := tx.Table("notify_target_key").Create(&keys).Error; err != nil {
		return err
	}
	return tx.Table("notification_delivery").Create(&rows).Error
}

func (s *Store) targetFields(ctx context.Context, t uuid.UUID, v *biz.Target) (map[string]any, error) {
	cipher, version, err := s.encrypt(ctx, aad(t, v.ID, "notification_delivery", "recipient"), v)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"recipient_cipher": cipher, "key_version": version, "state": v.State, "reason": v.Reason,
		"dispatch_id": nullable(v.DispatchID), "retryable": v.Retryable, "receipt_pending": v.ReceiptPending,
		"accepted_at": nullable(v.AcceptedAt), "delivered_at": nullable(v.DeliveredAt),
		"reconcile_until": nullable(v.ReconcileUntil), "updated_at": v.UpdatedAt, "updated_by": system,
	}, nil
}

// UpdateTarget 按目标与固定派发身份落结论。未发出的目标剔除后也必须解除映射。
func (s *Store) UpdateTarget(ctx context.Context, t uuid.UUID, v *biz.Target) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	values, err := s.targetFields(ctx, t, v)
	if err != nil {
		return err
	}
	if err := s.settleLocal(tx, t, v); err != nil {
		return err
	}
	q := tx.Table("notification_delivery").Where("tenant_id=? AND id=? AND created_at=? AND notification_id=?",
		t, v.ID, v.CreatedAt, v.NotificationID)
	if v.DispatchID != uuid.Nil {
		return changed(q.Where("dispatch_id=?", v.DispatchID).Updates(values))
	}
	if err := changed(q.Where("state='processing'").Updates(values)); err != nil {
		return err
	}
	return changed(tx.Exec(`UPDATE notify_target_key SET dispatch_id=NULL,updated_at=?
 WHERE tenant_id=? AND notification_id=? AND delivery_id=?`, v.UpdatedAt, t, v.NotificationID, v.ID))
}

// Targets 父通知与所有目标同事务创建，按父记录精确时刻裁剪分区。
func (s *Store) Targets(ctx context.Context, t, id uuid.UUID, p biz.Page) ([]*biz.Target, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) ([]*biz.Target, error) {
		at, err := s.noticeTime(tx, t, id)
		if err != nil {
			return nil, err
		}
		q := tx.Table("notification_delivery AS m").Select("m.id,m.recipient_cipher AS cipher").
			Where("m.tenant_id=? AND m.notification_id=? AND m.created_at=?", t, id, at)
		var rows []encrypted
		if err := page(q, p, s.now()).Scan(&rows).Error; err != nil {
			return nil, err
		}
		out := make([]*biz.Target, 0, len(rows))
		for _, row := range rows {
			v, err := unpack[biz.Target](ctx, s, t, "notification_delivery", "recipient", row)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	})
}

// Members 先按通知、目标 ID 升序锁定，再解密该派发确有的成员，禁止跨派发回写。
func (s *Store) Members(ctx context.Context, t, group uuid.UUID, locked bool) ([]biz.Member, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) ([]biz.Member, error) {
		var rows []struct {
			NotificationID, DeliveryID     uuid.UUID
			RequestCipher, RecipientCipher []byte
		}
		q := `SELECT k.notification_id,k.delivery_id,n.request_cipher,d.recipient_cipher
 FROM notify_target_key k
 JOIN notification n ON n.tenant_id=k.tenant_id AND n.id=k.notification_id AND n.created_at=k.delivery_at
 JOIN notification_delivery d ON d.tenant_id=k.tenant_id AND d.id=k.delivery_id AND d.created_at=k.delivery_at
 AND d.dispatch_id=k.dispatch_id AND d.notification_id=n.id
 WHERE k.tenant_id=? AND k.dispatch_id=? AND k.delivery_at>=?
 ORDER BY k.notification_id,k.delivery_id LIMIT 51`
		if locked {
			q += " FOR UPDATE OF n,d,k"
		}
		if err := tx.Raw(q, t, group, s.now().Add(-retention)).Scan(&rows).Error; err != nil {
			return nil, err
		}
		if len(rows) > 50 {
			return nil, biz.ErrIntegrity
		}
		out := make([]biz.Member, 0, len(rows))
		for _, r := range rows {
			n, err := unpack[biz.Notification](ctx, s, t, "notification", "request",
				encrypted{r.NotificationID, r.RequestCipher})
			if err != nil {
				return nil, err
			}
			v, err := unpack[biz.Target](ctx, s, t, "notification_delivery", "recipient",
				encrypted{r.DeliveryID, r.RecipientCipher})
			if err != nil {
				return nil, err
			}
			if n.ID != v.NotificationID || v.DispatchID != group {
				return nil, biz.ErrIntegrity
			}
			out = append(out, biz.Member{Request: n, Target: v})
		}
		return out, nil
	})
}
