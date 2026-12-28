//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
	"github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

func (f *flow) Retry(ctx context.Context, tenant, dispatchID, requestID string) error {
	if _, ok := f.business.Tx(ctx); !ok || tenant != f.tenant.String() || requestID == "" {
		return biz.ErrIntegrity
	}
	if dispatchID != f.jobs[len(f.jobs)-1].DispatchID {
		return biz.ErrNotFound
	}
	f.retries++
	return nil
}

func (f *flow) Attempts(_ context.Context, tenant, dispatchID string) ([]dispatch.Attempt, error) {
	if tenant != f.tenant.String() || dispatchID != f.jobs[len(f.jobs)-1].DispatchID {
		return nil, biz.ErrNotFound
	}
	return []dispatch.Attempt{
		{
			ID: idgen.NewString(), Number: 1, Operation: dispatch.Send, Result: "FAILED",
			EvidenceKind: "NOT_SENT",
			CreateTime:   f.clock.Now(), UpdateTime: f.clock.Now(),
		},
	}, nil
}

func retryFlow(t *testing.T, f *flow) {
	ch := f.smtp(t)
	contact := f.acceptedContact(t, ch)
	sel := &v1.Selector{Target: &v1.Selector_Contact{Contact: &v1.ContactReference{
		Contact: contact.GetName(), Revision: contact.GetRevision(),
	}}}
	route := f.mailRoute(t, ch, sel)
	req := f.request(route)
	f.accept(t, req)
	f.drain(t, 1)
	f.drain(t, 1)
	job := f.lastJob(t, "BUSINESS")
	requireOK(t, f.store.Tx(t.Context(), f.tenant, func(ctx context.Context) error {
		return f.system.Settle(ctx, dispatch.Update{
			Ref: job.Ref, State: "FAILED", Reason: "NOT_SENT", Retryable: true,
		})
	}))
	f.checkAttempts(t, req.GetNotificationId())
	alarm := internal(t.Context(), "alarm")
	result, err := f.GetNotificationResult(alarm, &v1.GetNotificationResultRequest{
		TenantId: req.GetTenantId(), NotificationId: req.GetNotificationId(), ActionId: req.GetActionId(),
	})
	requireOK(t, err)
	require.Equal(t, int32(1), result.GetCounts().GetRetryable())
	retry := &v1.RetryNotificationRequest{
		TenantId: req.GetTenantId(), NotificationId: req.GetNotificationId(), ActionId: req.GetActionId(),
		RequestId: uuid.NewString(), ExpectedRevision: result.GetRevision() - 1,
	}
	_, err = f.RetryNotification(alarm, retry)
	require.ErrorIs(t, err, biz.ErrConflict)
	retry.ExpectedRevision = result.GetRevision()
	_, err = f.RetryNotification(internal(alarm, "rule"), retry)
	require.ErrorIs(t, err, biz.ErrMissingResult)
	_, err = f.RetryNotification(internal(alarm, "notify-egress"), retry)
	require.ErrorIs(t, err, biz.ErrDenied)
	n, err := f.RetryNotification(alarm, retry)
	requireOK(t, err)
	require.Zero(t, n.GetCounts().GetRetryable())
	replay, err := f.RetryNotification(alarm, retry)
	requireOK(t, err)
	require.True(t, proto.Equal(n, replay))
	require.Equal(t, 1, f.retries)
	f.settle(t, job)
}

func (f *flow) checkAttempts(t *testing.T, id string) {
	t.Helper()
	ctx := user(t.Context(), f.tenant, f.owner)
	list, err := f.ListDeliveries(ctx, &v1.ListDeliveriesRequest{Parent: "notifications/" + id})
	requireOK(t, err)
	require.Len(t, list.GetDeliveries(), 1)
	failed := list.GetDeliveries()[0]
	require.True(t, failed.GetRetryable())
	attempts, err := f.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: failed.GetName()})
	requireOK(t, err)
	require.Len(t, attempts.GetAttempts(), 1)
	require.Equal(t, "SEND", attempts.GetAttempts()[0].GetOperation())
	require.Equal(t, "NOT_SENT", attempts.GetAttempts()[0].GetEvidenceKind())
	_, err = f.ListAttempts(ctx, &v1.ListAttemptsRequest{Parent: failed.GetName(), Filter: "unsupported"})
	require.Error(t, err)
	_, err = f.ListDeliveries(ctx, &v1.ListDeliveriesRequest{Parent: "notifications/" + id, Filter: "unsupported"})
	require.Error(t, err)
}
