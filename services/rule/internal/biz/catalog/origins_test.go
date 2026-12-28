package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestAuthorityOfContinuingIncident(t *testing.T) {
	f := setup(t)
	f.devices()
	p := f.policy()
	r := f.release(t, p)
	first := f.original(r, "alarm-A", "A")
	second := f.original(r, "alarm-B", "B")
	third := first
	third.ActionID = "same-origin"
	wrong := first
	wrong.ActionID = "different-policy"
	wrong.DestinationID = "other"
	moved := second
	moved.ActionID = "rejoined"
	moved.Members = append([]workflow.Member(nil), second.Members...)
	moved.Members[0].MembershipSegmentID = "old"
	f.lines.actions = map[string]workflow.Dispatch{
		first.ActionID: first, second.ActionID: second, third.ActionID: third, wrong.ActionID: wrong, moved.ActionID: moved,
	}
	f.store.clk.Advance(48 * time.Hour)
	f.SetRollout(nil, nil)
	devices := []string{"A", "B", "A", "A", "A", "B", "B"}
	ids := []string{first.ActionID, second.ActionID, third.ActionID, wrong.ActionID, "never", first.ActionID, moved.ActionID}
	f.scope.deviceBatches = 0
	checks := func() ([]MemberProof, error) {
		return f.CheckMembers(t.Context(), p.TenantID, p.PolicyID, p.Revision, devices, ids)
	}
	out, err := checks()
	require.NoError(t, err)
	for i := range out {
		require.True(t, out[i].Active)
		require.Equal(t, i < 3, out[i].Allowed)
	}
	require.Equal(t, 1, f.lines.originCalls)
	require.Equal(t, 1, f.scope.deviceBatches)
	require.Equal(t, 1, f.scope.originBatches)
	require.Equal(t, 1, f.scope.originChecks)
	f.scope.revoked = true
	out, err = checks()
	require.NoError(t, err)
	for _, item := range out {
		require.False(t, item.Allowed)
	}
	f.scope.revoked = false
	second.Initiator = workflow.Grant{AuthorizerID: "revoked"}
	f.lines.actions[second.ActionID] = second
	out, err = checks()
	require.NoError(t, err)
	require.True(t, out[0].Allowed)
	require.False(t, out[1].Allowed)
	f.scope.originLease = testLease(false)
	_, err = checks()
	require.ErrorIs(t, err, ErrIncomplete)
	f.scope.originLease = nil
	f.scope.proof.Seq++
	_, err = checks()
	require.ErrorIs(t, err, ErrIncomplete)
}

func TestAlarmScopeAndActionChecks(t *testing.T) {
	f := setup(t)
	f.devices()
	p := f.policy()
	r := f.release(t, p)
	ctx := t.Context()
	check := func(ids, actions []string) ([]MemberProof, error) {
		return f.CheckMembers(ctx, p.TenantID, p.PolicyID, p.Revision, ids, actions)
	}
	_, err := check(nil, nil)
	require.ErrorIs(t, err, ErrDenied)
	_, err = check([]string{"A"}, []string{"a", "b"})
	require.ErrorIs(t, err, ErrDenied)
	out, err := check([]string{"A", "B", "missing"}, nil)
	require.NoError(t, err)
	require.True(t, out[0].Active)
	require.Empty(t, out[2].SegmentID)
	require.Zero(t, f.lines.originCalls)
	require.Zero(t, f.scope.originBatches)
	original := f.original(r, "signal", "A")
	f.lines.actions = map[string]workflow.Dispatch{"signal": original}
	p.Change = f.change()
	p.Revision, p.Draft.Managed.Revision = 2, 2
	p.Grant.ID = "new"
	f.release(t, p)
	p.Revision = 1
	out, err = check([]string{"A"}, []string{"signal"})
	require.NoError(t, err)
	require.True(t, out[0].Allowed)
	p.Disable = true
	p.Revision = 3
	p.Change = f.change()
	p.Grant.Permissions = []string{"alarm:alarmPolicy:disable"}
	f.release(t, p)
	p.Revision = 1
	out, err = check([]string{"A"}, []string{"signal"})
	require.NoError(t, err)
	require.False(t, out[0].Allowed)
}

func TestExpansionGuard(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	p := f.plan(t, r, b)
	f.lines.capacity = ErrBudget
	_, err := f.Publish(ctx, p)
	require.ErrorIs(t, err, ErrBudget)
	require.Empty(t, f.store.tasks)
	f.lines.capacity = nil
	task, err := f.Publish(ctx, p)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	f.lines.capacity = ErrBudget
	p = f.plan(t, r, b)
	p.Operation = "DISABLE"
	task, err = f.Publish(ctx, p)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	p.Change = f.change()
	p.Expected = r.Revision
	p.Operation = "ENABLE"
	_, err = f.Publish(ctx, p)
	require.ErrorIs(t, err, ErrBudget)
	require.True(t, contained(Selector{Devices: []string{"A"}}, Selector{All: true}))
	require.True(t, contained(Selector{Devices: []string{"B"}}, Selector{Devices: []string{"A", "B"}}))
	require.False(t, contained(Selector{ProductID: "B"}, Selector{ProductID: "A"}))
	require.False(t, contained(Selector{Groups: []string{"a", "b"}}, Selector{Groups: []string{"a"}}))
	require.False(t, contained(Selector{ProductID: "A"}, Selector{Devices: []string{"A"}}))
	require.False(t, contained(Selector{}, Selector{All: true}))
	require.False(t, contained(Selector{Apps: []string{"guest"}}, Selector{Apps: []string{"operator"}}))
}

func TestCheckMemberCallChain(t *testing.T) {
	f := setup(t)
	f.devices()
	p := f.policy()
	r := f.release(t, p)
	d := f.original(r, "signal", "A")
	d.Ancestors = []workflow.Dispatch{f.original(r, "root", "B"), f.original(r, "caller", "A")}
	title := func(want bool) {
		t.Helper()
		f.lines.actions = map[string]workflow.Dispatch{"signal": d}
		out, err := f.CheckMembers(t.Context(), p.TenantID, p.PolicyID, p.Revision, []string{"A"}, []string{"signal"})
		require.NoError(t, err)
		require.Equal(t, want, out[0].Allowed)
	}
	title(true)
	d.Ancestors[0].Initiator = workflow.Grant{AuthorizerID: "revoked"}
	title(false)
	d.Ancestors[0].Initiator = workflow.Grant{}
	d.Ancestors[0].Members[0].MembershipSegmentID = "expired"
	title(false)
	d.Ancestors[0].TenantID = "foreign"
	f.lines.actions = map[string]workflow.Dispatch{"signal": d}
	_, err := f.CheckMembers(t.Context(), p.TenantID, p.PolicyID, p.Revision, []string{"A"}, []string{"signal"})
	require.ErrorIs(t, err, ErrIncomplete)
}
