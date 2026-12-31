package catalog

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type testLease bool

func (l testLease) Valid() bool       { return bool(l) }
func (l testLease) CanDispatch() bool { return bool(l) }

type scopeAccess struct {
	Access
	model                                      Model
	proof                                      Proof
	revoked                                    bool
	originBatches, deviceBatches, originChecks int
	originLease                                Lease
}

func (*scopeAccess) TenantLimit(context.Context, string, string) (int64, error) { return 100, nil }

func (a *scopeAccess) Check(_ context.Context, _ string, batch []Check) ([]workflow.Grant, Lease, error) {
	if a.revoked {
		return nil, nil, ErrDenied
	}
	grants := make([]workflow.Grant, len(batch))
	for i := range batch {
		g := &batch[i]
		grants[i] = g.Grant
		grants[i].TenantEpoch, grants[i].PrincipalEpoch, grants[i].GrantEpoch = 1, 1, 1
	}
	return grants, testLease(!a.revoked), nil
}

func (a *scopeAccess) CheckOrigins(_ context.Context, _ string, checks []Check) ([]bool, Lease, error) {
	a.originBatches++
	a.originChecks += len(checks)
	passed := make([]bool, len(checks))
	for i := range checks {
		passed[i] = !a.revoked && checks[i].Grant.AuthorizerID != "revoked"
	}
	if a.originLease != nil {
		return passed, a.originLease, nil
	}
	return passed, testLease(true), nil
}

func (a *scopeAccess) Model(context.Context, string, string, int64) (Model, error) {
	return a.model, nil
}

func (a *scopeAccess) Verify(context.Context, string, []string, []string) (Proof, error) {
	a.deviceBatches++
	return a.proof, nil
}

type auditStore struct {
	Store
	count int
}

func (s *auditStore) Audit(context.Context, Change, string) error { s.count++; return nil }

func appliance() Policy {
	return Policy{
		Change: Change{Actor: Actor{ID: "owner", TenantID: "tenant", Type: "USER", All: true, Direct: true}},
		Grant: workflow.Grant{
			ID:            "grant",
			AuthorizerID:  "owner",
			PrincipalType: "USER",
			Permissions:   []string{"alarm:alarmPolicy:publish"},
		},
		PolicyID: "policy",
		Revision: 1,
		Draft:    Draft{Managed: Managed{PolicyID: "policy", ModelVersion: 1, Revision: 1}},
		Selector: Selector{ProductID: "model", Devices: []string{"A", "B"}},
		Template: AlarmTemplate{
			Kind: "THRESHOLD", Identifier: "temperature", Unit: "℃",
			Base: Settings{
				Threshold: new(8.0), Recovery: new(5.0), RaiseAfter: new(300 * time.Second),
				ClearAfter: new(time.Minute), MaxGap: new(90 * time.Second), Lateness: new(time.Duration(0)),
			},
			Overrides: map[string]Settings{"B": {Threshold: new(6.0), Recovery: new(4.0)}},
		},
	}
}

func fridgeAccess() *scopeAccess {
	return &scopeAccess{
		model: Model{ProductID: "model", Version: 1, Fields: map[string]ruleengine.Field{
			"temperature": {Type: ruleengine.Double, Unit: "℃"},
		}},
		proof: Proof{Seq: 1, Active: map[string]Metadata{"A": {ProductID: "model"}, "B": {ProductID: "model"}}},
	}
}

func TestManagedRefrigerator(t *testing.T) {
	start := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name                     string
		gap, simulated, backfill bool
		want                     []string
	}{
		{name: "连续样本", want: []string{"B RAISE 300", "B CLEAR 420"}},
		{name: "中间超时", gap: true},
		{name: "模拟不产生动作", simulated: true},
		{name: "回填不产生动作", backfill: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := new(auditStore)
			c := New(store, fridgeAccess(), clock.NewFake(start), "eval", nil)
			var samples []ManagedSample
			for i := range 8 {
				for _, device := range []string{"A", "B"} {
					if tc.gap && device == "B" && (i == 2 || i == 3) {
						continue
					}
					at := start.Add(time.Duration(i) * time.Minute)
					v := 7.0
					if i >= 6 {
						v = 4
					}
					samples = append(samples, ManagedSample{
						ID:          fmt.Sprint(device, i),
						DeviceID:    device,
						Identifier:  "temperature",
						Value:       v,
						EventTime:   at,
						ReceiveTime: at,
						Simulated:   tc.simulated,
						Backfill:    tc.backfill,
					})
				}
			}
			in := ruleengine.Simulation{Start: start, End: start.Add(7 * time.Minute)}
			out, err := c.ManagedTest(t.Context(), appliance(), samples, in)
			require.NoError(t, err)
			require.Equal(t, "COMPLETE", out.Status, out.Reason)
			var got []string
			for _, v := range out.Trace {
				if v.Kind == "ACTION" && v.Action == string(ruleengine.ManagedSignal) {
					got = append(got, fmt.Sprintf("%s %s %.0f", v.Object, v.State, v.EventTime.Sub(start).Seconds()))
				}
			}
			assert.Equal(t, tc.want, got)
			assert.Equal(t, 1, store.count)
		})
	}
}

func TestChangedOverrideKeepsOtherEpoch(t *testing.T) {
	p := appliance()
	model := fridgeAccess().model
	makePlan := func(p Policy) (compiled, Binding) {
		require.NoError(t, p.Template.apply(model, &p))
		plan, diags := compile(t.Context(), "rule", Spec{Draft: p.Draft, SourceFields: model.Fields}, ruleengine.Runtime{})
		require.Empty(t, diags)
		return plan, Binding{Selector: p.Selector}
	}
	plan, b := makePlan(p)
	first, err := bands(plan, b, nil, bandInputs{})
	require.NoError(t, err)
	old := Item{Binding: b, Bands: first, Enabled: true}
	markStart(&old, time.Unix(10, 0))
	p.Template.Overrides["B"] = Settings{Threshold: new(7.0), Recovery: new(4.0), RaiseAfter: new(120 * time.Second)}
	plan, b = makePlan(p)
	next, err := bands(plan, b, &old, bandInputs{})
	require.NoError(t, err)
	newItem := Item{Binding: b, Bands: next, Enabled: true}
	markStart(&newItem, time.Unix(250, 0))
	assert.Equal(t, old.band("A"), newItem.band("A"))
	assert.NotEqual(t, old.band("B").ID, newItem.band("B").ID)
	assert.Equal(t, time.Unix(250, 0), newItem.band("B").Since)
}

func TestCarryWaitingStateAt299Seconds(t *testing.T) {
	p := appliance()
	model := fridgeAccess().model
	prepare := func(old *Item, at time.Time) (compiled, Item) {
		require.NoError(t, p.Template.apply(model, &p))
		plan, ds := compile(t.Context(), "rule", Spec{Draft: p.Draft, SourceFields: model.Fields}, ruleengine.Runtime{})
		require.Empty(t, ds)
		b := Binding{Selector: p.Selector}
		next, err := bands(plan, b, old, bandInputs{})
		require.NoError(t, err)
		item := Item{Binding: b, Enabled: true, Bands: next}
		markStart(&item, at)
		return plan, item
	}
	start := time.Unix(1750000000, 0).UTC()
	plan, item := prepare(nil, start)
	state := make(map[string]ruleengine.Snapshot)
	key := func(device string, b Band) ruleengine.Snapshot {
		return ruleengine.Snapshot{
			Key: ruleengine.StateKey{
				TenantID: "tenant", BindingID: "binding", ObjectType: "DEVICE",
				ObjectID: device, NodeID: "monitor", Epoch: b.ID,
			}, ValidFrom: b.Since, Semantic: b.Digest,
		}
	}
	feed := func(device string, at time.Time, value float64) []ruleengine.Intent {
		band := item.band(device)
		before := state[device]
		if before.Key.Epoch != band.ID {
			before = key(device, band)
		}
		frame, ds := plan.bind(item.Binding.Selector, device)
		require.Empty(t, ds)
		point := ruleengine.Envelope{
			TenantID: "tenant", BindingID: "binding", ProductID: "model", DeviceID: device,
			Source: ruleengine.Property, MID: fmt.Sprint(device, at.Unix()), EventTime: at, ReceiveTime: at,
			Fields: map[string]ruleengine.Reading{"temperature": {
				Value: ruleengine.Value{Type: ruleengine.Double, Double: value},
				Unit:  "℃", SampleTime: at, ModelVersion: 1, Eligible: true,
			}},
		}
		step, err := plan.plan(device).Step(t.Context(), ruleengine.Frame{Params: frame}, before,
			ruleengine.Stimulus{Kind: ruleengine.Observe, Now: at, Envelope: point})
		require.NoError(t, err)
		require.True(t, step.Changed)
		state[device] = step.Next
		return step.Actions
	}
	for i := range 5 {
		at := start.Add(time.Duration(i) * time.Minute)
		require.Empty(t, feed("A", at, 9))
		require.Empty(t, feed("B", at, 7))
	}
	a, b := item.band("A"), item.band("B")
	p.Template.Overrides["B"] = Settings{Threshold: new(9.0), Recovery: new(0.0)}
	plan, item = prepare(&item, start.Add(299*time.Second))
	require.Equal(t, a, item.band("A"))
	require.NotEqual(t, b.ID, item.band("B").ID)
	due := start.Add(300 * time.Second)
	require.Empty(t, feed("A", due, 9))
	last := state["A"]
	require.Equal(t, due, last.FireTime)
	frame, ds := plan.bind(item.Binding.Selector, "A")
	require.Empty(t, ds)
	next, err := plan.main.Step(t.Context(), ruleengine.Frame{Params: frame}, last,
		ruleengine.Stimulus{
			Kind: ruleengine.Wake, Now: due, FireTime: due, Generation: last.Generation,
			Envelope: ruleengine.Envelope{TenantID: "tenant", BindingID: "binding", DeviceID: "A", MID: "wake"},
		})
	require.NoError(t, err)
	raised := next.Actions
	require.Len(t, raised, 1)
	require.Equal(t, "RAISE", raised[0].Signal)
	require.Equal(t, due, raised[0].EventTime)
	require.Empty(t, feed("B", due, 7))
}
