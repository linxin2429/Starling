package catalog

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func enumCommand(value int64) ruleengine.Action {
	return ruleengine.Action{
		Kind: ruleengine.SetProperty, Target: "current", Method: "mode",
		Inputs: []ruleengine.Assignment{{
			Key: "mode", Type: ruleengine.Enum, Literal: &ruleengine.Value{Type: ruleengine.Enum, Int: value},
		}},
	}
}

func advancedCommand(t *testing.T, action ruleengine.Action) (*rig, Publish) {
	t.Helper()
	f := setup(t)
	f.devices()
	f.engine.Advanced = true
	f.access = &dependentAccess{scopeAccess: f.scope, approved: true}
	m := &f.scope.model
	m.Fields["mode"] = ruleengine.Field{Type: ruleengine.Enum, Members: []int64{1, 2}}
	m.Writable = map[string]bool{"mode": true}
	m.Services = map[string]map[string]ruleengine.Field{
		"adjust": {"mode": {Type: ruleengine.Enum, Members: []int64{4, 5}}},
	}
	m.Signatures["property/mode"], m.Signatures["service/adjust/mode"] = "mode", "adjust"
	m.Synchronous = map[string]bool{"adjust": true}
	d := secondDraft()
	d.Definition.Nodes[0] = ruleengine.Node{ID: "write", Version: 1, Action: &action}
	d.Definition.EntryID = "write"
	r, err := f.SaveRule(t.Context(), f.change(), Rule{Kind: "SCENE", DisplayName: "调节", Draft: d}, nil)
	require.NoError(t, err)
	require.Empty(t, r.Diagnostics)
	_, err = f.SaveBinding(t.Context(), f.change(), Binding{
		RuleID: r.ID, DisplayName: "当前设备", Selector: Selector{Devices: []string{"A"}},
	})
	require.NoError(t, err)
	p := Publish{
		Change: f.change(), RuleID: r.ID, Operation: "PUBLISH",
		CapabilityDigest: ruleengine.CapabilityDigest(d.RequiredCapabilities),
	}
	p.Expected = r.Revision
	return f, p
}

func TestAdvancedCommandRejectsUnknownEnum(t *testing.T) {
	for _, kind := range []ruleengine.ActionKind{ruleengine.SetProperty, ruleengine.InvokeService} {
		t.Run(string(kind), func(t *testing.T) {
			action := enumCommand(3)
			if kind == ruleengine.InvokeService {
				action = enumCommand(1)
				action.Kind, action.Target, action.Method = kind, "B", "adjust"
			}
			f, p := advancedCommand(t, action)
			ds, err := f.Validate(t.Context(), p)
			require.NoError(t, err)
			want := ruleengine.Diagnostic{NodeID: "write", Path: "inputs.mode", Reason: "INVALID_LITERAL"}
			assert.Contains(t, ds, want)
			preview, err := f.Preview(t.Context(), p)
			require.NoError(t, err)
			assert.False(t, preview.Complete)
			assert.Contains(t, preview.Diagnostics, want)
			p.Preview = preview.Digest
			_, err = f.Publish(t.Context(), p)
			assert.Error(t, err)
			assert.Empty(t, f.store.tasks)
		})
	}
}

func TestAdvancedCommandPinsEnum(t *testing.T) {
	f, p := advancedCommand(t, enumCommand(2))
	preview, err := f.Preview(t.Context(), p)
	require.NoError(t, err)
	require.True(t, preview.Complete, preview.Diagnostics)
	p.Preview = preview.Digest
	task, err := f.Publish(t.Context(), p)
	require.NoError(t, err)
	release := f.advance(t, task.ReleaseID)
	spec := release.Version.Spec
	target := spec.Targets[ruleengine.NodeTarget("write")]
	require.Equal(t, map[string]ruleengine.Field{"mode": {Type: ruleengine.Enum, Members: []int64{1, 2}}}, target.Inputs)
	plan, ds := compile(t.Context(), p.RuleID, spec, f.engine)
	require.Empty(t, ds)
	require.Equal(t, []int64{1, 2}, plan.main.Definition().Nodes[0].Action.Inputs[0].Members)
	require.Empty(t, spec.Draft.Definition.Nodes[0].Action.Inputs[0].Members)
}

func TestCommandEnumProducts(t *testing.T) {
	f := setup(t)
	product := func(domain ...int64) Model {
		return Model{
			Fields:   map[string]ruleengine.Field{"mode": {Type: ruleengine.Enum, Members: domain}},
			Writable: map[string]bool{"mode": true},
		}
	}
	s := &resolution{
		validateOnly: true,
		products:     map[string]bool{"a": true, "b": true},
		Spec:         Spec{Draft: secondDraft(), Models: map[string]Model{"a": product(1, 2), "b": product(2, 1)}},
	}
	action := enumCommand(1)
	target, err := f.command(t.Context(), s, "write", action)
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 2}, target.Inputs["mode"].Members)
	assert.Equal(t, []int64{2, 1}, s.Models["b"].Fields["mode"].Members)
	for _, other := range []Model{product(1, 3), product(), product(1, 1, 2)} {
		s.Models["b"] = other
		_, err = f.command(t.Context(), s, "write", action)
		assert.Error(t, err)
	}
	s.Draft = Draft{Definition: stop(ruleengine.Manual)}
	target, err = f.command(t.Context(), s, "write", action)
	require.NoError(t, err)
	require.Equal(t, ruleengine.Target{CanComplete: true}, target)
}
