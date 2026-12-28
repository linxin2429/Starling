package contract

import (
	"crypto/sha256"
	"fmt"
	"strings"

	"buf.build/go/protovalidate"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func validCounts(c *notifyv1.DeliveryCounts, pending uint32) bool {
	if c == nil || len(c.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	var sum int64
	for _, v := range []int32{
		c.GetAccepted(), c.GetDelivered(), c.GetFailed(),
		c.GetUnknown(), c.GetPending(), c.GetSuppressed(),
	} {
		if v < 0 {
			return false
		}
		sum += int64(v)
	}
	return sum == int64(c.GetTotal()) && int64(pending) <= int64(c.GetAccepted())+int64(c.GetUnknown()) &&
		c.GetRetryable() >= 0 && c.GetRetryable() <= c.GetFailed() && c.GetEverAccepted() >= 0 &&
		c.GetEverAccepted() <= c.GetTotal()
}

// Receipt 保留完整结果快照摘要，对同修订冲突进行检测。
func Receipt(v *notifyv1.DeliveryChanged) (biz.Receipt, error) {
	if v.GetSource() != eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM ||
		v.GetState() == notifyv1.NotificationState_NOTIFICATION_STATE_UNSPECIFIED ||
		v.GetUpdatedAt().CheckValid() != nil ||
		protovalidate.Validate(v) != nil || !validCounts(v.GetCounts(), v.GetReceiptPending()) ||
		len(v.ProtoReflect().GetUnknown()) != 0 {
		return biz.Receipt{}, biz.ErrSignal
	}
	body, err := proto.MarshalOptions{Deterministic: true}.Marshal(v)
	if err != nil {
		return biz.Receipt{}, fmt.Errorf("alarm: 规范化通知回执: %w", err)
	}
	sum := sha256.Sum256(body)
	return biz.Receipt{
		NotificationID: v.GetNotificationId(), ActionID: v.GetActionId(), BusinessKey: v.GetBusinessKey(),
		RouteID: v.GetRouteId(), RouteRevision: v.GetRouteRevision(), Revision: v.GetRevision(),
		State: strings.TrimPrefix(v.GetState().String(), "NOTIFICATION_STATE_"), Reason: v.GetReason(),
		Pending: v.GetReceiptPending(), Retryable: v.GetCounts().GetRetryable(), UpdatedAt: Time(v.GetUpdatedAt()),
		ReconcileUntil: Time(v.GetReconcileUntil()), Digest: sum[:], Body: body,
	}, nil
}
