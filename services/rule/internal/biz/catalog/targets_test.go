package catalog

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type dependentAccess struct {
	*scopeAccess
	signal   SignalTarget
	approved bool
	checks   int
}

func (a *dependentAccess) Command(context.Context, string, Model, ruleengine.Action) (Risk, error) {
	a.checks++
	if !a.approved {
		return Risk{}, ErrDenied
	}
	return Risk{Revision: 11, Dangerous: true}, nil
}

func (a *dependentAccess) Signal(context.Context, string, ruleengine.Action) (SignalTarget, error) {
	if !a.approved {
		return SignalTarget{}, ErrDenied
	}
	return a.signal, nil
}

func (a *dependentAccess) Target(_ context.Context, _ string, action ruleengine.Action) (ruleengine.Target, error) {
	if !a.approved {
		return ruleengine.Target{}, ErrMissing
	}
	return ruleengine.Target{Revision: action.Revision, CanComplete: true}, nil
}

func TestCommandProjections(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	f.devices()
	access := &dependentAccess{scopeAccess: f.scope}
	f.access = access
	f.scope.model.Writable = map[string]bool{"temperature": true}
	f.scope.model.Services = map[string]map[string]ruleengine.Field{"adjust": f.scope.model.Fields}
	v, err := f.load(ctx, f.store.actor.TenantID, true, true)
	require.NoError(t, err)
	r := Rule{Stamp: stamp(f.store.actor, f.now()), Draft: Draft{Definition: stop(ruleengine.Manual)}}
	cmd := ruleengine.Action{Kind: ruleengine.SetProperty, Target: "current", Inputs: []ruleengine.Assignment{
		{Key: "temperature", Type: ruleengine.Double, Unit: "℃"},
	}}
	b := []Binding{{Selector: Selector{Devices: []string{"A"}}}}
	r.Draft.Definition.Nodes = []ruleengine.Node{{ID: "set", Action: &cmd}}
	preflight, err := f.resolvePlan(ctx, v, r, b, true)
	require.NoError(t, err)
	require.Zero(t, access.checks)
	require.Empty(t, preflight.Risks)
	_, err = f.resolve(ctx, v, r, b)
	require.ErrorIs(t, err, ErrDenied)
	require.Equal(t, 1, access.checks)
	access.approved = true
	invoke := cmd
	invoke.Kind, invoke.Target, invoke.Method = ruleengine.InvokeService, "B", "adjust"
	r.Draft.Definition.Nodes = append(r.Draft.Definition.Nodes, ruleengine.Node{ID: "invoke", Action: &invoke})
	r.Draft.Definition.Reads = []ruleengine.Read{{Kind: ruleengine.Latest, DeviceID: "B", Path: "temperature"}}
	spec, err := f.resolve(ctx, v, r, b)
	require.NoError(t, err)
	require.Equal(t, "model", spec.DeviceProducts["B"])
	require.Contains(t, spec.References, Dependency{Kind: "DEVICE", ID: "B"})
	require.Contains(t, spec.Targets, ruleengine.NodeTarget("invoke"))
	require.Equal(t, spec.Risks["set/model"], spec.Risks["invoke/model"])
	require.EqualValues(t, 11, spec.Risks["invoke/model"].Revision)
	invoke.Method = "delete"
	_, err = f.resolve(ctx, v, r, b)
	require.Error(t, err)
	invoke.Method = "adjust"
	f.scope.model.Writable = nil
	_, err = f.resolve(ctx, v, r, b)
	require.Error(t, err)
	cmd.Inputs[0].Unit = "K"
	require.Error(t, checkCommand(invoke, f.scope.model, nil))
	require.NoError(t, checkCommand(ruleengine.Action{Kind: ruleengine.PublishTopic}, f.scope.model, nil))
	r.Draft.Definition.Reads[0].DeviceID = "C"
	_, err = f.resolve(ctx, v, r, b)
	require.ErrorIs(t, err, ErrMissing)
	_, err = f.command(ctx, &resolution{}, "set", cmd)
	require.Error(t, err)
}

func TestSceneAndScriptTargets(t *testing.T) {
	f := setup(t)
	ctx := t.Context()
	child, b := f.save(t, stop(ruleengine.Child), Selector{})
	task, err := f.Publish(ctx, f.plan(t, child, b))
	require.NoError(t, err)
	ready := f.advance(t, task.ReleaseID)
	v, err := f.load(ctx, child.TenantID, false, true)
	require.NoError(t, err)
	call := ruleengine.Action{
		Kind:      ruleengine.CallScene,
		Target:    child.ID,
		VersionID: ready.Version.ID,
		BindingID: b.ID,
		Revision:  b.Revision,
	}
	node := ruleengine.Node{ID: "child", Action: &call}
	s := &resolution{
		Spec:     Spec{Targets: map[string]ruleengine.Target{}, Children: map[string]Child{}},
		rule:     idgen.NewString(),
		bindings: []Binding{{}},
	}
	require.NoError(t, f.resolveNode(ctx, v, s, node))
	require.Equal(t, child.ID, s.Children[ruleengine.NodeTarget(node.ID)].RuleID)
	require.Contains(t, s.References, Dependency{Kind: "BINDING", ID: b.ID, Revision: b.Revision})
	s.bindings[0].Selector.Devices = []string{"A"}
	require.Error(t, f.resolveNode(ctx, v, s, node))
	require.False(t, contained(Selector{}, Selector{Devices: []string{"A"}}))
	require.True(t, contained(Selector{Devices: []string{"A"}}, Selector{Devices: []string{"A", "B"}}))
	s.bindings[0].Selector = Selector{}
	s.rule = child.ID
	require.Error(t, f.resolveNode(ctx, v, s, node))
	call.Revision++
	require.ErrorIs(t, f.resolveNode(ctx, v, s, node), ErrMissing)
	transform := ruleengine.Node{ID: "script", Transform: &ruleengine.Transform{Script: "script", Digest: "frozen"}}
	require.Error(t, f.resolveNode(ctx, v, s, transform))
	s.Draft.Scripts = map[string]string{"script": "frozen"}
	require.NoError(t, f.resolveNode(ctx, v, s, transform))
	require.True(t, s.Targets[ruleengine.NodeTarget("script")].CanComplete)
}

func TestFixedSignalMembership(t *testing.T) {
	f := setup(t)
	f.devices()
	ctx := t.Context()
	access := &dependentAccess{
		scopeAccess: f.scope,
		signal: SignalTarget{
			ProductID:  "model",
			DeviceIDs:  []string{"A"},
			Dimensions: []workflow.Dimension{{Constant: "zone"}},
		},
	}
	f.access = access
	v, err := f.load(ctx, f.store.actor.TenantID, true, true)
	require.NoError(t, err)
	action := &ruleengine.Action{Kind: ruleengine.Signal, Target: "policy", Revision: 4}
	n := ruleengine.Node{ID: "raise", Action: action}
	s := &resolution{
		Spec:     Spec{Targets: map[string]ruleengine.Target{}},
		at:       f.now(),
		scope:    v.scope,
		bindings: []Binding{{}},
	}
	require.ErrorIs(t, f.resolveNode(ctx, v, s, n), ErrDenied)
	access.approved = true
	require.Error(t, f.resolveNode(ctx, v, s, n))
	s.bindings[0].Selector = Selector{Devices: []string{"A", "B"}}
	require.ErrorIs(t, f.resolveNode(ctx, v, s, n), ErrDenied)
	s.bindings[0].Selector.Devices = []string{"A"}
	require.NoError(t, f.resolveNode(ctx, v, s, n))
	require.Equal(t, access.signal.Dimensions, dimensions(s.Spec)["raise"])
	require.EqualValues(t, 4, s.Targets["policy"].Revision)
	action.Kind, action.Target = ruleengine.Notify, "route"
	require.NoError(t, f.resolveNode(ctx, v, s, n))
	action.Revision++
	require.Error(t, f.resolveNode(ctx, v, s, n))
	access.approved = false
	require.ErrorIs(t, f.resolveNode(ctx, v, s, n), ErrMissing)
}

func TestAPIEntryRestrictions(t *testing.T) {
	f := setup(t)
	v := &view{}
	rule := Rule{Stamp: stamp(f.store.actor, f.now())}
	b := Binding{Stamp: stamp(f.store.actor, f.now()), RuleID: rule.ID}
	x := candidate{rule: rule, bindings: []Binding{b}}
	require.NoError(t, checkAPIEntry(v, x, ruleengine.Manual))
	for _, sel := range []Selector{
		{ProductID: "p"}, {All: true}, {Devices: []string{"D", "E"}}, {Groups: []string{"g"}},
	} {
		x.bindings[0].Selector = sel
		require.Error(t, checkAPIEntry(v, x, ruleengine.Manual))
		require.Error(t, checkAPIEntry(v, x, ruleengine.Webhook))
	}
	x.bindings[0].Selector = Selector{Devices: []string{"D"}}
	require.NoError(t, checkAPIEntry(v, x, ruleengine.Manual))
	x.bindings[0].Selector = Selector{Apps: []string{"app"}}
	require.NoError(t, checkAPIEntry(v, x, ruleengine.Webhook))
	second := Binding{Stamp: stamp(f.store.actor, f.now()), RuleID: rule.ID}
	x.bindings = append(x.bindings, second)
	require.Error(t, checkAPIEntry(v, x, ruleengine.Webhook))
	x.bindings = x.bindings[:1]
	r := Release{Version: Version{RuleID: rule.ID, Spec: Spec{Draft: Draft{Definition: stop(ruleengine.Webhook)}}}}
	v.entries = []entry{{release: &r, item: &Item{Enabled: true, Binding: second}}}
	require.Error(t, checkAPIEntry(v, x, ruleengine.Webhook))
	v.entries[0].item.Until = f.now()
	require.NoError(t, checkAPIEntry(v, x, ruleengine.Webhook))
}
