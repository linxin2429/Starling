package workflow

import (
	"context"
	"testing"
	"uuid"

	"github.com/stretchr/testify/require"

	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func (s *testStore) ListExecutions(context.Context, Query) ([]ExecutionView, error) {
	return []ExecutionView{s.execution.View}, nil
}

func (s *testStore) ListActions(context.Context, Query) ([]ActionView, error) {
	return []ActionView{s.action.View}, nil
}

func (s *testStore) ListWaits(context.Context, Query) ([]WaitView, error) {
	return []WaitView{{ActionID: s.action.View.ID}}, nil
}

func (s *testStore) Retry(context.Context, RetryRequest, RetryApproval) (ActionView, error) {
	return s.action.View, nil
}

func (s *testStore) Signal(context.Context, SignalKey) (SignalRecord, error) {
	return SignalRecord{ActionID: s.action.View.ID, Signal: s.action.Wire}, nil
}

func (s *testStore) Differences(context.Context, string, string, string, string, int) ([]Difference, error) {
	return []Difference{{Revision: 2}}, nil
}

func TestScopedViews(t *testing.T) {
	h := fresh(t)
	a := h.runAction(t, actionNode(re.Notify))
	ctx := t.Context()
	q := Query{
		TenantID: h.b.TenantID, RuleID: h.b.RuleID, BindingID: h.b.BindingID,
		ExecutionID: a.View.ExecutionID, ActionID: a.View.ID, Limit: 1,
	}
	_, err := h.e.GetAction(ctx, q)
	require.Error(t, err)
	_, err = h.e.GetExecution(ctx, q)
	require.Error(t, err)
	waits, err := h.e.ListWaits(ctx, q)
	require.NoError(t, err)
	require.Empty(t, waits)
	q.All = true
	action, err := h.e.GetAction(ctx, q)
	require.NoError(t, err)
	require.Equal(t, a.View.ID, action.ID)
	execution, err := h.e.GetExecution(ctx, q)
	require.NoError(t, err)
	require.Equal(t, q.ExecutionID, execution.ID)
	waits, err = h.e.ListWaits(ctx, q)
	require.NoError(t, err)
	require.Len(t, waits, 1)
	q.AfterID = "bad"
	_, err = h.e.ListActions(ctx, q)
	require.Error(t, err)
	_, err = h.e.ListExecutions(ctx, q)
	require.Error(t, err)
	_, err = h.e.ListWaits(ctx, q)
	require.Error(t, err)
	diff, err := h.e.ListDifferences(ctx, h.b.TenantID, id(), id(), "", 2)
	require.NoError(t, err)
	require.Len(t, diff, 1)
}

func TestRetryOnlyApprovedDestinations(t *testing.T) {
	h := fresh(t)
	a := h.runAction(t, actionNode(re.Notify))
	ctx := t.Context()
	r := RetryRequest{
		TenantID: h.b.TenantID, ExecutionID: a.View.ExecutionID, ActionID: a.View.ID,
		ActorID: id(), Reason: "仅重试当前失败动作", ExpectedRevision: 1, RequestID: uuid.NewV4().String(),
	}
	v, err := h.e.RetryAction(ctx, r)
	require.NoError(t, err)
	require.Equal(t, a.View.ID, v.ID)
	h.s.action.Intent.Kind = re.M2M
	_, err = h.e.RetryAction(ctx, r)
	require.Error(t, err)
	r.ExecutionID = id()
	_, err = h.e.RetryAction(ctx, r)
	require.Error(t, err)
}

func TestManagedOriginalSignal(t *testing.T) {
	h := fresh(t)
	a := h.pending(re.ManagedSignal)
	h.s.action.Wire = []byte("signal")
	tenant, device, policy := h.b.TenantID, a.Dispatch.DeviceID, a.Dispatch.DestinationID
	ctx := t.Context()
	ok, err := h.e.CheckManagedAction(ctx, tenant, policy, 1, device, a.View.ID)
	require.NoError(t, err)
	require.True(t, ok)
	ok, err = h.e.CheckManagedAction(ctx, tenant, policy, 2, device, a.View.ID)
	require.NoError(t, err)
	require.False(t, ok)
	key := SignalKey{
		TenantID: tenant, PolicyID: policy, PolicyRevision: 1, ObjectType: "DEVICE", ObjectID: device,
		Sequence: 1,
	}
	h.e.Internal = nil
	rec, err := h.e.GetAlarmSignal(ctx, key)
	require.NoError(t, err)
	require.Equal(t, h.s.action.Wire, rec.Signal)
	require.True(t, h.checked.ReadOnly)
	h.denied = forbidden()
	_, err = h.e.GetAlarmSignal(ctx, key)
	require.Error(t, err)
}
