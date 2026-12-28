package service

import (
	"context"
	"math"
	"strings"

	"github.com/google/uuid"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
	"github.com/linxin2429/Starling/services/notify/internal/mapping"
)

func noticeView(n *biz.Notification) *v1.Notification {
	out := &v1.Notification{
		Name: "notifications/" + n.ID.String(), Source: n.Source, Route: nameOf(biz.Route, n.Route.ID),
		RouteRevision: n.Route.Version, State: mapping.State(n.State), Counts: mapping.Counts(n.Counts),
		ReceiptPending: n.ReceiptPending, ReconcileEndTime: mapping.Timestamp(n.ReconcileUntil),
		Reason: n.Reason, Revision: n.Revision, CreateTime: mapping.Timestamp(n.CreatedAt),
		UpdateTime: mapping.Timestamp(n.UpdatedAt),
	}
	if n.RootMID != uuid.Nil {
		out.RootMid = n.RootMID.String()
	}
	return out
}

func targetView(t *biz.Target) *v1.Delivery {
	return &v1.Delivery{
		Name:        "notifications/" + t.NotificationID.String() + "/deliveries/" + t.ID.String(),
		ChannelType: channelType(t.Protocol), TargetHint: "target-" + t.ID.String()[28:],
		State: mapping.State(t.State), Reason: t.Reason, Retryable: t.Retryable,
		AcceptTime: mapping.Timestamp(t.AcceptedAt), CreateTime: mapping.Timestamp(t.CreatedAt),
		UpdateTime: mapping.Timestamp(t.UpdatedAt),
	}
}

// GetNotification 经来源和通知权限交集检查后返回通知聚合。
func (a *API) GetNotification(ctx context.Context, in *v1.GetNotificationRequest) (*v1.Notification, error) {
	user, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(in.GetName(), "notifications")
	if err != nil {
		return nil, err
	}
	item, err := a.system.Notification(ctx, user, id)
	if err != nil {
		return nil, err
	}
	return noticeView(item), nil
}

// ListNotifications 查询当前许可范围内的通知，不返回变量或实际目标。
func (a *API) ListNotifications(ctx context.Context,
	in *v1.ListNotificationsRequest,
) (*v1.ListNotificationsResponse, error) {
	user, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, err
	}
	c, err := a.page(ctx, user, "notifications", in)
	if err != nil {
		return nil, err
	}
	msgs, err := a.system.Notifications(ctx, user, c.Page)
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(c, convert(msgs, noticeView))
	if err != nil {
		return nil, err
	}
	return &v1.ListNotificationsResponse{Notifications: rows, NextPageToken: next}, nil
}

// ListDeliveries 校验父通知后读取匿名目标。
func (a *API) ListDeliveries(ctx context.Context, in *v1.ListDeliveriesRequest) (*v1.ListDeliveriesResponse, error) {
	user, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, err
	}
	id, err := idFromName(in.GetParent(), "notifications")
	if err != nil {
		return nil, err
	}
	c, err := a.page(ctx, user, in.GetParent()+"/deliveries", in)
	if err != nil {
		return nil, err
	}
	msgs, err := a.system.Targets(ctx, user, id, c.Page)
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(c, convert(msgs, targetView))
	if err != nil {
		return nil, err
	}
	return &v1.ListDeliveriesResponse{Deliveries: rows, NextPageToken: next}, nil
}

// ListAttempts 校验通知与投递关系后列出物理尝试的脱敏结论。
func (a *API) ListAttempts(ctx context.Context, in *v1.ListAttemptsRequest) (*v1.ListAttemptsResponse, error) {
	user, err := biz.Direct(ctx, true)
	if err != nil {
		return nil, err
	}
	parent, child, ok := strings.Cut(in.GetParent(), "/deliveries/")
	if !ok {
		return nil, biz.ErrNotFound
	}
	id, err := idFromName(parent, "notifications")
	if err != nil {
		return nil, err
	}
	delivery, err := objectID(child)
	if err != nil {
		return nil, err
	}
	c, err := a.page(ctx, user, in.GetParent()+"/attempts", in)
	if err != nil {
		return nil, err
	}
	attempts, err := a.system.Attempts(ctx, user, id, delivery, c.Page)
	if err != nil {
		return nil, err
	}
	items, err := parseList(attempts, func(t dispatch.Attempt) (*v1.Attempt, error) {
		if t.Number < 1 || t.Number > math.MaxInt32 {
			return nil, biz.ErrIntegrity
		}
		return &v1.Attempt{
			Name: in.GetParent() + "/attempts/" + t.ID, Number: int32(t.Number),
			Operation: string(t.Operation), Result: t.Result,
			EvidenceKind: t.EvidenceKind, CreateTime: mapping.Timestamp(t.CreateTime),
			UpdateTime: mapping.Timestamp(t.UpdateTime),
		}, nil
	})
	if err != nil {
		return nil, err
	}
	rows, next, err := finish(c, items)
	if err != nil {
		return nil, err
	}
	return &v1.ListAttemptsResponse{Attempts: rows, NextPageToken: next}, nil
}
