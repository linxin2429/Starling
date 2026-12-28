package data

import (
	"context"
	"crypto/sha256"
	"slices"
	"time"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
)

var _ biz.Peers = (*Clients)(nil)

// Route 只允许经审批且接受告警最小变量集的修订，拒绝把任意模板变量带入外发。
func (c *Clients) Route(ctx context.Context, tenant string, r biz.Route) (biz.Route, error) {
	ctx, cancel := service(ctx, time.Second)
	defer cancel()
	v, err := c.Notify.GetRoute(ctx, &notifyv1.GetRouteRequest{
		TenantId: tenant,
		RouteId:  r.ID, RouteRevision: r.Revision,
	})
	if err != nil {
		return biz.Route{}, err
	}
	category := notifyv1.Category_CATEGORY_ALARM
	if r.Security {
		category = notifyv1.Category_CATEGORY_SECURITY
	}
	if v.GetCategory() != category || !v.GetEnabled() || v.GetRouteId() != r.ID || v.GetRouteRevision() != r.Revision ||
		len(v.GetDigest()) != sha256.Size ||
		!slices.Contains(v.GetSources(), eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM) ||
		!variablesAllowed(v.GetVariables()) {
		return biz.Route{}, biz.ErrRoute
	}
	r.TTL = v.GetMaxAge().AsDuration()
	if r.TTL < time.Minute || r.TTL > 24*time.Hour {
		return biz.Route{}, biz.ErrRoute
	}
	return r, nil
}

func variablesAllowed(items []*notifyv1.Variable) bool {
	required := map[string]int64{"count": 1000, "severity": 5}
	for _, v := range items {
		maximum, ok := required[v.GetKey()]
		if !ok {
			if v.GetRequired() && v.GetDefaultValue() == nil {
				return false
			}
			continue
		}
		if v.GetType() != notifyv1.VariableType_VARIABLE_TYPE_INTEGER ||
			v.GetMinimum() > 1 || v.GetMaximum() < maximum {
			return false
		}
		if len(v.GetSources()) != 0 && !slices.Contains(v.GetSources(),
			eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM) {
			return false
		}
		delete(required, v.GetKey())
	}
	return len(required) == 0
}

// Receipt 按原意图查证或对明确失败项请求受控重试。未知结果禁止直接重发。
func (c *Clients) Receipt(ctx context.Context, n biz.Notification, retry string) (biz.Receipt, error) {
	ctx, cancel := service(ctx, 3*time.Second)
	defer cancel()
	var out *notifyv1.DeliveryChanged
	var err error
	if retry != "" {
		out, err = c.Notify.RetryNotification(ctx, &notifyv1.RetryNotificationRequest{
			TenantId: n.TenantID, NotificationId: n.ID, ActionId: n.ActionID,
			ExpectedRevision: n.Delivery.Revision, RequestId: retry,
		})
	} else {
		out, err = c.Notify.GetNotificationResult(ctx, &notifyv1.GetNotificationResultRequest{
			TenantId: n.TenantID, NotificationId: n.ID, ActionId: n.ActionID,
		})
	}
	if err != nil {
		return biz.Receipt{}, err
	}
	return contract.Receipt(out)
}
