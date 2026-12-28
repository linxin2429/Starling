// Package mapping 统一内部结果查询和领域消息的投递快照，防止两条读路径产生差异。
package mapping

import (
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

// Timestamp 保留未发生的时刻为缺席值。
func Timestamp(at time.Time) *timestamppb.Timestamp {
	if at.IsZero() {
		return nil
	}
	return timestamppb.New(at.UTC())
}

// State 将领域状态转换为 API 结论。
func State(s biz.State) v1.NotificationState {
	return v1.NotificationState(v1.NotificationState_value["NOTIFICATION_STATE_"+strings.ToUpper(string(s))])
}

// Counts 同时携带互斥统计、可补偿数量和历史受理数量。
func Counts(c biz.Counts) *v1.DeliveryCounts {
	return &v1.DeliveryCounts{
		Total: c.Total, Pending: c.Pending, Accepted: c.Accepted, Delivered: c.Delivered,
		Failed: c.Failed, Suppressed: c.Suppressed, Unknown: c.Unknown, Retryable: c.Retryable,
		EverAccepted: c.EverAccepted,
	}
}

// Result 供原来源核对业务键。仅转换完整的业务通知，不允许返回渠道测试或匿名结果。
func Result(n *biz.Notification) (*v1.DeliveryChanged, error) {
	source := eventv1.NotificationSource(eventv1.NotificationSource_value["NOTIFICATION_SOURCE_"+n.Source])
	state := State(n.State)
	if source == 0 || state == 0 || n.ReceiptPending < 0 || n.ReceiptPending > n.Counts.Accepted+n.Counts.Unknown {
		return nil, biz.ErrIntegrity
	}
	return &v1.DeliveryChanged{
		NotificationId: n.ID.String(), Source: source, ActionId: n.ActionID.String(),
		BusinessKey: n.BusinessKey,
		RouteId:     n.Route.ID.String(), RouteRevision: n.Route.Version, Revision: n.Revision,
		State: state, Counts: Counts(n.Counts),
		ReceiptPending: uint32(n.ReceiptPending), ReconcileUntil: Timestamp(n.ReconcileUntil),
		Reason: n.Reason, UpdatedAt: Timestamp(n.UpdatedAt), DeliveryCapable: n.DeliveryCapable,
	}, nil
}
