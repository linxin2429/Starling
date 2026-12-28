package workflowwire

import (
	"crypto/sha256"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Notification 从完整结果投影恢复受理和业务结论。部分、抑制和未知不折算为成功。
func Notification(d *notifyv1.DeliveryChanged) (wf.Result, error) {
	if !validDelivery(d) {
		return wf.Result{}, invalid()
	}
	at := d.GetUpdatedAt().AsTime()
	r := wf.Result{
		Revision: d.GetRevision(), DownstreamID: d.GetNotificationId(), Reason: d.GetReason(),
		Retryable: d.GetCounts().GetRetryable() > 0, ReconcileUntil: Optional(d.GetReconcileUntil()),
	}
	if d.GetCounts().GetEverAccepted() == d.GetCounts().GetTotal() && d.GetCounts().GetTotal() > 0 {
		r.AcceptedAt = at
	}
	switch d.GetState() {
	case notifyv1.NotificationState_NOTIFICATION_STATE_PROCESSING, notifyv1.NotificationState_NOTIFICATION_STATE_QUEUED:
		r.Status = wf.Waiting
		return r, nil
	case notifyv1.NotificationState_NOTIFICATION_STATE_ACCEPTED:
		r.AcceptedAt = at
		if d.GetDeliveryCapable() && d.GetReceiptPending() > 0 {
			r.Status = wf.Accepted
			return r, nil
		}
		r.Status = wf.Succeeded
	case notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED:
		r.AcceptedAt = at
		r.Status = wf.Succeeded
	case notifyv1.NotificationState_NOTIFICATION_STATE_FAILED:
		r.Status = wf.Failed
	case notifyv1.NotificationState_NOTIFICATION_STATE_UNKNOWN:
		r.Status = wf.Unknown
	case notifyv1.NotificationState_NOTIFICATION_STATE_PARTIAL:
		r.Status = wf.Partial
	case notifyv1.NotificationState_NOTIFICATION_STATE_SUPPRESSED:
		r.Status = wf.Skipped
	default:
		return wf.Result{}, invalid()
	}
	r.CompletedAt = at
	return r, nil
}

func validDelivery(d *notifyv1.DeliveryChanged) bool {
	return d != nil && protovalidate.Validate(d) == nil &&
		d.GetSource() == eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE &&
		d.GetBusinessKey() == d.GetActionId() && d.GetUpdatedAt().IsValid() && validCounts(d.GetCounts())
}

func validCounts(c *notifyv1.DeliveryCounts) bool {
	if c == nil || c.GetTotal() < 0 || c.GetRetryable() < 0 || c.GetEverAccepted() < 0 ||
		c.GetEverAccepted() > c.GetTotal() {
		return false
	}
	var sum int64
	for _, n := range []int32{
		c.GetPending(), c.GetAccepted(), c.GetDelivered(), c.GetFailed(), c.GetSuppressed(),
		c.GetUnknown(),
	} {
		if n < 0 {
			return false
		}
		sum += int64(n)
	}
	return sum == int64(c.GetTotal())
}

// Feedback 对照 DomainEvent 聚合身份和动作来源，其他合法来源不交给规则实例。
func Feedback(d *eventv1.DomainEvent, raw []byte) (wf.Feedback, bool, error) {
	var c notifyv1.DeliveryChanged
	if !Domain(d, "notify", "delivery", "changed") || d.GetPayload().UnmarshalTo(&c) != nil ||
		c.GetNotificationId() != d.GetAggregateId() || c.GetRevision() != d.GetAggregateVersion() {
		return wf.Feedback{}, false, invalid()
	}
	if c.GetSource() == eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM {
		return wf.Feedback{}, false, nil
	}
	r, err := Notification(&c)
	if err != nil {
		return wf.Feedback{}, false, err
	}
	return wf.Feedback{
		TenantID: d.GetTenantId(), ActionID: c.GetActionId(), MID: d.GetId(), Consumer: "rule-notify", Kind: "NOTIFY",
		Digest: sha256.Sum256(raw), Result: r, RouteID: c.GetRouteId(), RouteRevision: c.GetRouteRevision(),
	}, true, nil
}
