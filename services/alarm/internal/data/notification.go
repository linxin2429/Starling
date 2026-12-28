package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/notifyclient"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

func request(n biz.Notification) *eventv1.NotificationRequested {
	return &eventv1.NotificationRequested{
		Mid: n.Mid, TenantId: n.TenantID, NotificationId: n.ID, ActionId: n.ActionID, BusinessKey: n.BusinessKey,
		Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM, RouteId: n.Route.ID,
		RouteRevision: n.Route.Revision,
		OccurredAt:    contract.Stamp(n.OccurredAt), ExpiresAt: contract.Stamp(n.ExpiresAt),
		RootMid: n.Cause.RootMid, CausationMid: n.Cause.CausationMid, Hop: n.Cause.Hop,
		Variables: []*eventv1.NotificationVariable{
			{Key: "count", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: n.Count}},
			{Key: "severity", Value: &eventv1.NotificationVariable_IntegerValue{IntegerValue: int64(n.Level)}},
		},
	}
}

// Issue 以原始通知字节、规范化摘要和成员集合一次性交付到 NOTIFY 发件箱。
func (r *Repository) Issue(ctx context.Context, n biz.Notification, members []biz.Candidate) error {
	if len(members) == 0 || n.Count != int64(len(members)) || n.TenantID != tenantID(ctx) {
		return biz.ErrSignal
	}
	msg := request(n)
	digest, err := notifyclient.Digest(msg)
	if err != nil {
		return fmt.Errorf("alarm: 通知业务摘要: %w", err)
	}
	n.Digest = digest[:]
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return fmt.Errorf("alarm: 通知编码: %w", err)
	}
	row, err := notificationFields(n)
	if err != nil {
		return err
	}
	row["action_id"], row["outbox_id"], row["request_digest"], row["body"] = n.ActionID, n.Mid, n.Digest, body
	row["group_no"], row["bucket_id"], row["expires_at"] = n.Group, optional(n.BucketID), n.ExpiresAt
	if n.BucketID == "" {
		row["candidate_id"] = members[0].ID
	} else {
		stage, count := stageName(n.Stage), len(members)
		afterCommit(ctx, func(ctx context.Context) {
			r.Metrics.Bucket(ctx, stage, count)
			if count > 1 {
				r.Metrics.Decision(ctx, stage, "merged")
			}
		})
	}
	if err := r.store(ctx, "alarm_notification", n.ID, system, row, true); err != nil {
		return err
	}
	if err := r.assign(ctx, n, members); err != nil {
		return err
	}
	tenant := uuid.MustParse(n.TenantID)
	return r.Writer.Add(ctx, r.tx(ctx), mq.Event{
		Subject: mq.NotifySubject(tenant, "request"), Type: mq.CETypeNotificationRequested, ID: uuid.MustParse(n.Mid),
		Tenant: tenant, Time: n.OccurredAt, Data: body,
	})
}

func (r *Repository) assign(ctx context.Context, n biz.Notification, members []biz.Candidate) error {
	at := r.now()
	ids := make([]string, len(members))
	alarms := make([]string, len(members))
	rows := make([]map[string]any, len(members))
	for index := range members {
		c := &members[index]
		ids[index], alarms[index] = c.ID, c.AlarmID
		rec := biz.Record{
			ID: r.id(), AlarmID: c.AlarmID, PolicyID: c.PolicyID, PolicyRevision: c.OpeningRevision, Object: c.Object,
			Change: "NOTIFICATION", Reason: "QUEUED", Actor: system, Cause: c.Cause, ActionID: c.OriginActionID,
			NotificationID: n.ID, CreatedAt: at, Level: c.Level, Stage: c.Stage, Disposition: "QUEUED",
		}
		row, err := recordFields(ctx, rec)
		if err != nil {
			return err
		}
		rows[index] = row
	}
	result := r.tx(ctx).Exec(`UPDATE alarm_candidate SET notification_id=?,disposition='QUEUED',updated_at=?,
	recheck_at=NULL WHERE tenant_id=? AND id IN ? AND notification_id IS NULL`, n.ID, at, tenantID(ctx), ids)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != n.Count {
		return biz.ErrConflict
	}
	if n.Stage != biz.ClearStage {
		if err := r.tx(ctx).Exec(`UPDATE alarm_instance SET notified=true,updated_at=? WHERE tenant_id=? AND id IN ?`,
			at, tenantID(ctx), alarms).Error; err != nil {
			return err
		}
	}
	return r.tx(ctx).Table("alarm_record").Create(rows).Error
}

func notificationFields(n biz.Notification) (map[string]any, error) {
	n.Body = nil
	body, err := encode(n)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"snapshot": string(body), "next_check_at": stamp(n.NextCheck), "result_revision": n.Delivery.Revision,
		"receipt_pending": n.Delivery.Pending, "reconcile_until": stamp(n.Delivery.ReconcileUntil),
	}, nil
}

// Notification 读取当前意图及结果，不向普通查询暴露成员组信息。
func (r *Repository) Notification(ctx context.Context, id string, mode biz.Lock) (biz.Notification, error) {
	stmt := "SELECT snapshot FROM alarm_notification WHERE tenant_id=? AND id=?" + lock(mode)
	return snapshot[biz.Notification](r.tx(ctx).Raw(stmt, tenantID(ctx), id).Row())
}

// PendingOutbox 只区分仍在本地待发布的意图。已清理的发件箱行仍需向 notify 查询结果。
func (r *Repository) PendingOutbox(ctx context.Context, id string) (bool, error) {
	var pending bool
	err := r.tx(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM mq_outbox
        WHERE tenant_id=? AND id=? AND published_at IS NULL AND dead_at IS NULL)`,
		tenantID(ctx), id).Row().Scan(&pending)
	return pending, err
}

// SaveReceipt 保存新结果完整快照和成员流水。仅更新下次核实时间不产生新流水和计数。
func (r *Repository) SaveReceipt(ctx context.Context, n biz.Notification, record bool) error {
	row, err := notificationFields(n)
	if err != nil {
		return err
	}
	if err := r.store(ctx, "alarm_notification", n.ID, system, row, false); err != nil {
		return err
	}
	if !record {
		return nil
	}
	members, err := collect(r.tx(ctx).Raw(`SELECT snapshot FROM alarm_candidate
        WHERE tenant_id=? AND notification_id=? ORDER BY id LIMIT 1001`, tenantID(ctx), n.ID), snapshot[biz.Candidate])
	if err != nil {
		return err
	}
	if len(members) == 0 || int64(len(members)) != n.Count {
		return biz.ErrHistory
	}
	at := r.now()
	records := make([]map[string]any, len(members))
	for i := range members {
		records[i], err = recordFields(ctx, members[i].DeliveryRecord(r.id(), n, at))
		if err != nil {
			return err
		}
	}
	if err := r.tx(ctx).Table("alarm_record").Create(records).Error; err != nil {
		return err
	}
	state, raw := n.DeliveryStatus()
	reason := receiptMetric(state, raw)
	afterCommit(ctx, func(ctx context.Context) { r.Metrics.Notification(ctx, state, reason) })
	return nil
}
