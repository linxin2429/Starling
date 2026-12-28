package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (f *rig) devices() {
	view := &f.store.view
	f.scope.model.Signatures = map[string]string{"property/temperature": "range"}
	view.Ready = true
	view.ScopeSeq = 1
	view.CheckedAt = f.now()
	for _, key := range []string{"A", "B"} {
		view.Segments = append(view.Segments, Segment{
			ID: idgen.NewString(), Key: deviceKey(key), Seq: 1,
			Data: Metadata{ProductID: "model", Since: f.now()}, From: f.now(),
		})
	}
}

func (f *rig) policy() Policy {
	p := appliance()
	p.Change = f.change()
	p.Grant.AuthorizerID = p.ID
	p.Grant.Permissions = []string{"alarm:alarmPolicy:publish", "data:property:read", "device:device:read", "product:thingModel:read"}
	p.Grant.ID = idgen.NewString()
	return p
}

func (f *rig) release(t *testing.T, p Policy) Release {
	t.Helper()
	ctx := t.Context()
	request, err := f.Manage(ctx, p)
	require.NoError(t, err)
	again, err := f.Manage(ctx, p)
	require.NoError(t, err)
	require.Equal(t, request.ID, again.ID)
	return f.advance(t, request.ID)
}

func TestManagedRevisions(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	p := f.policy()
	initial := f.release(t, p)
	b := initial.Items[0]
	require.True(t, initial.Sealed)
	changes := make([]Fence, 0, len(p.Selector.Devices))
	for _, id := range p.Selector.Devices {
		changes = append(changes, Fence{
			ObjectType: "DEVICE", ObjectID: id, GrantID: initial.Grant.ID, Epoch: b.band(id).ID, Sequence: 1,
		})
	}
	f.store.fences = changes
	p.Change = f.change()
	p.Grant.ID = idgen.NewString()
	p.Revision, p.Draft.Managed.Revision = 2, 2
	p.Template.Overrides["B"] = Settings{Threshold: new(9.0), Recovery: new(0.0)}
	updated := f.release(t, p)
	require.Equal(t, b.Binding.ID, updated.Items[0].Binding.ID)
	require.NotEqual(t, initial.Version.ID, updated.Version.ID)
	q := Query{Actor: p.Actor, RuleID: p.PolicyID, Limit: 10}
	fences, previous, err := f.Fences(ctx, q, 2)
	require.NoError(t, err)
	require.Equal(t, int64(1), previous)
	require.Len(t, fences, 2)
	require.True(t, fences[0].Compatible)
	require.False(t, fences[1].Compatible)
	f.lines.actions = map[string]workflow.Dispatch{"ready": f.original(updated, "ready", "A")}
	proof, err := f.CheckMembers(ctx, p.TenantID, p.PolicyID, 2, []string{"A", "missing"}, []string{"ready", ""})
	require.NoError(t, err)
	require.True(t, proof[0].Allowed)
	require.False(t, proof[1].Active)
	p.Digest[0] = 42
	_, err = f.Manage(ctx, p)
	require.ErrorIs(t, err, ErrConflict)
	p.Change = f.change()
	p.Disable, p.Revision = true, 3
	p.Grant.Permissions = []string{"alarm:alarmPolicy:disable"}
	f.SetRollout(nil, nil)
	last := f.release(t, p)
	require.Equal(t, "DISABLE", last.Operation)
	require.False(t, last.Items[0].Enabled)
}

func TestManagedMissing(t *testing.T) {
	f := setup(t)
	f.devices()
	p := f.policy()
	p.Template.Kind = "MISSING_POINT"
	p.Template.Base = Settings{RaiseAfter: new(90 * time.Second), FirstGrace: new(120 * time.Second), Lateness: new(5 * time.Second)}
	p.Template.Overrides = nil
	start := f.now()
	sample := func(at int) ManagedSample {
		point := start.Add(time.Duration(at) * time.Second)
		return ManagedSample{DeviceID: "A", Identifier: p.Template.Identifier, EventTime: point, ReceiveTime: point, ID: idgen.NewString()}
	}
	samples := []ManagedSample{sample(60), sample(110), sample(140), sample(170)}
	samples[1].Simulated, samples[2].Backfill = true, true
	for _, tc := range []struct {
		end, points int
		want        []string
	}{
		{154999, 3, nil}, {155000, 3, []string{"RAISE"}}, {176000, 4, []string{"RAISE", "CLEAR"}},
	} {
		result, err := f.ManagedTest(t.Context(), p, samples[:tc.points], ruleengine.Simulation{Start: start, End: start.Add(time.Duration(tc.end) * time.Millisecond)})
		require.NoError(t, err)
		var got []string
		for i := range result.Trace {
			v := &result.Trace[i]
			if v.Action == string(ruleengine.ManagedSignal) {
				want := map[string]time.Duration{"RAISE": 150 * time.Second, "CLEAR": 170 * time.Second}
				require.Equal(t, start.Add(want[v.State]), v.EventTime)
				got = append(got, v.State)
			}
		}
		require.Equal(t, tc.want, got, result.Trace)
	}
	f.release(t, p)
	require.Equal(t, []bool{true, true}, f.lines.schedules)
}

func (f *rig) original(r Release, action, device string) workflow.Dispatch {
	i := r.Items[0]
	for idx := range f.store.view.Segments {
		d := &f.store.view.Segments[idx]
		if d.Key.ID != device {
			continue
		}
		return workflow.Dispatch{
			TenantID: r.TenantID, ActionID: action, RuleID: r.Version.RuleID, VersionID: r.Version.ID,
			TargetRevision: r.Version.Spec.Draft.Managed.Revision, DestinationID: r.Version.Spec.Draft.Managed.PolicyID,
			BindingID: i.Binding.ID, BindingRevision: i.Binding.Revision, DeviceID: device, Grant: r.Grant,
			MembershipSegmentID: d.ID, Members: []workflow.Member{member("SOURCE", i.Binding, *d, f.scope.model)},
			Deadline: r.CreatedAt.Add(24 * time.Hour), Kind: string(ruleengine.ManagedSignal),
		}
	}
	return workflow.Dispatch{}
}
