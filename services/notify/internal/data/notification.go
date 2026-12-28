package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

func (s *Store) persistNotification(ctx context.Context, tx *gorm.DB, t uuid.UUID,
	n *biz.Notification, insert bool,
) error {
	cipher, version, err := s.encrypt(ctx, aad(t, n.ID, "notification", "request"), n)
	if err != nil {
		return err
	}
	c := n.Counts
	values := map[string]any{
		"request_cipher": cipher, "key_version": version, "updated_at": n.UpdatedAt, "updated_by": system,
		"state": n.State, "reason": n.Reason, "revision": n.Revision, "total_count": c.Total,
		"pending_count":  c.Pending,
		"accepted_count": c.Accepted, "delivered_count": c.Delivered, "failed_count": c.Failed,
		"suppressed_count": c.Suppressed, "unknown_count": c.Unknown, "retryable_count": c.Retryable,
		"ever_accepted_count": c.EverAccepted, "receipt_pending": n.ReceiptPending,
		"reconcile_until": nullable(n.ReconcileUntil),
	}
	q := tx.Table("notification")
	if !insert {
		return changed(q.Where("tenant_id=? AND id=? AND created_at=? AND revision=?",
			t, n.ID, n.CreatedAt, n.Revision-1).Updates(values))
	}
	values["id"], values["tenant_id"] = n.ID, t
	values["created_at"], values["created_by"] = n.CreatedAt, system
	values["source"], values["action_id"], values["category"] = n.Source, n.ActionID, n.Category
	values["actor_id"], values["root_mid"] = nullable(n.ActorID), nullable(n.RootMID)
	values["route_id"], values["route_revision"] = nullable(n.Route.ID), n.Route.Version
	values["occurred_at"], values["expires_at"] = n.OccurredAt, n.ExpiresAt
	return q.Create(values).Error
}

// Publish 创建时已有第一版快照，其后以修订 CAS 推进业务结果与 outbox。
func (s *Store) Publish(ctx context.Context, t uuid.UUID, n *biz.Notification) error {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return err
	}
	if n.Revision > 1 {
		if err := s.persistNotification(ctx, tx, t, n, false); err != nil {
			return err
		}
	}
	return s.publishResult(ctx, t, n)
}

func (s *Store) noticeTime(tx *gorm.DB, t, id uuid.UUID) (time.Time, error) {
	var row struct{ NotificationAt time.Time }
	err := one(tx.Raw(`SELECT notification_at FROM notification_identity
 WHERE tenant_id=? AND notification_id=? AND notification_at>=?`, t, id, s.now().Add(-retention)), &row)
	return row.NotificationAt, err
}

// Notification 按非分区索引定位精确分区。传入锁标记时必须由上层提供业务事务。
func (s *Store) Notification(ctx context.Context, t, id uuid.UUID, locked bool) (*biz.Notification, error) {
	return read(ctx, s, t, func(ctx context.Context, tx *gorm.DB) (*biz.Notification, error) {
		at, err := s.noticeTime(tx, t, id)
		if err != nil {
			return nil, err
		}
		var row encrypted
		err = one(tx.Raw(lock(`SELECT id,request_cipher AS cipher FROM notification
 WHERE tenant_id=? AND id=? AND created_at=?`, locked), t, id, at), &row)
		if err != nil {
			return nil, err
		}
		return unpack[biz.Notification](ctx, s, t, "notification", "request", row)
	})
}

func notificationColumns() map[string]db.FilterColumn {
	return map[string]db.FilterColumn{
		"source": {Name: "m.source", Kind: db.ColText, Values: enumValues("NOTIFICATION_SOURCE_",
			biz.SourceAlarm, biz.SourceRule, biz.SourceTest)},
		"state": {Name: "m.state", Kind: db.ColText, Values: enumValues("NOTIFICATION_STATE_",
			"queued", "processing", "accepted", "delivered", "failed", "suppressed", "unknown", "partial")},
		"route":       {Name: "m.route_id", Kind: db.ColUUID},
		"root_mid":    {Name: "m.root_mid", Kind: db.ColUUID},
		"create_time": {Name: "m.created_at", Kind: db.ColTime},
	}
}

// NotificationPage 在数据库分页之前限制来源、平台安全可见性和测试发起人。
func (s *Store) NotificationPage(ctx context.Context, a biz.Actor, sources []string, security bool, p biz.Page) (
	[]*biz.Notification, error,
) {
	return read(ctx, s, a.TenantID, func(ctx context.Context, tx *gorm.DB) ([]*biz.Notification, error) {
		q := tx.Table("notification AS m").Select("m.id,m.request_cipher AS cipher").
			Where("m.tenant_id=?", a.TenantID).
			Where("((m.source IN ? AND (m.category IN ? OR (m.category=? AND ?))) OR (m.source=? AND m.actor_id=?))",
				sources, []string{biz.CategoryAlarm, biz.CategoryRule}, biz.CategorySecurity,
				security, biz.SourceTest, a.UserID)
		q, err := filtered(q, p.Filter, notificationColumns())
		if err != nil {
			return nil, err
		}
		var rows []encrypted
		if err := page(q, p, s.now()).Scan(&rows).Error; err != nil {
			return nil, err
		}
		out := make([]*biz.Notification, 0, len(rows))
		for i := range rows {
			n, err := unpack[biz.Notification](ctx, s, a.TenantID, "notification", "request", rows[i])
			if err != nil {
				return nil, err
			}
			out = append(out, n)
		}
		return out, nil
	})
}

// CountTargets 从目标的最小字段投影计算计数，不解密收件材料。
func (s *Store) CountTargets(ctx context.Context, t uuid.UUID, n *biz.Notification) (biz.Outcome, error) {
	tx, err := s.tx(ctx, t)
	if err != nil {
		return biz.Outcome{}, err
	}
	var rows []struct {
		State                      biz.State
		Reason                     string
		Retryable, ReceiptPending  bool
		AcceptedAt, ReconcileUntil time.Time
	}
	err = tx.Raw(`SELECT state,reason,retryable,receipt_pending,accepted_at,reconcile_until
 FROM notification_delivery WHERE tenant_id=? AND notification_id=? AND created_at=? ORDER BY id LIMIT 501`,
		t, n.ID, n.CreatedAt).Scan(&rows).Error
	if err != nil {
		return biz.Outcome{}, err
	}
	if len(rows) != int(n.Counts.Total) || len(rows) > 500 {
		return biz.Outcome{}, biz.ErrIntegrity
	}
	targets := make([]*biz.Target, 0, len(rows))
	for _, r := range rows {
		targets = append(targets, &biz.Target{
			State: r.State, Reason: r.Reason, Retryable: r.Retryable,
			ReceiptPending: r.ReceiptPending, AcceptedAt: r.AcceptedAt.UTC(),
			ReconcileUntil: r.ReconcileUntil.UTC(),
		})
	}
	return biz.Reduce(targets)
}
