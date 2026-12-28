package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func linkCandidate(id string, sel Selector, t ruleengine.Trigger, a ruleengine.Action) candidate {
	return candidate{
		bindings: []Binding{{Stamp: Stamp{ID: id}, Selector: sel}},
		spec: Spec{Draft: Draft{Definition: ruleengine.Definition{
			Trigger: t, Nodes: []ruleengine.Node{{Action: &a}},
		}}},
	}
}

func TestFeedbackGraph(t *testing.T) {
	a := linkCandidate("a", Selector{Devices: []string{"a1"}}, ruleengine.Trigger{
		Kind: ruleengine.Command, Method: "thing.service.toggle",
	}, ruleengine.Action{Kind: ruleengine.Signal, Target: "alarm1"})
	b := linkCandidate("b", Selector{Devices: []string{"a1"}}, ruleengine.Trigger{
		Kind: ruleengine.Alarm, PolicyID: "alarm1",
	}, ruleengine.Action{Kind: ruleengine.CallScene, BindingID: "c"})
	c := linkCandidate("c", Selector{}, ruleengine.Trigger{Kind: ruleengine.Child},
		ruleengine.Action{Kind: ruleengine.InvokeService, Method: "toggle", Target: "a1"})
	v := previous(b)
	v.entries = append(v.entries, previous(c).entries...)
	require.Error(t, checkFeedback(v, a))
	a.bindings[0].Selector = Selector{Devices: []string{"a2"}}
	require.NoError(t, checkFeedback(v, a))
	a.bindings[0].Selector = Selector{Groups: []string{"unknown"}}
	require.Error(t, checkFeedback(v, a))
	v.entries[0].item.Until = time.Unix(1, 0)
	require.NoError(t, checkFeedback(v, a))
	v.entries[0].item.Until = time.Time{}
	for _, kind := range []ruleengine.ActionKind{ruleengine.CallScene, ruleengine.EnableScene, ruleengine.DisableScene} {
		*a.spec.Draft.Definition.Nodes[0].Action = ruleengine.Action{Kind: kind, BindingID: "c"}
		require.Error(t, checkFeedback(v, a))
	}
	a.bindings[0].ID = "c"
	a.spec.Draft.Definition.Nodes[0].Action = nil
	require.NoError(t, checkFeedback(v, a))
}

func TestFeedbackScope(t *testing.T) {
	cmd := ruleengine.Trigger{Kind: ruleengine.Command, Method: "thing.property.set"}
	set := ruleengine.Action{Kind: ruleengine.SetProperty, Target: "device"}
	x := linkCandidate("binding", Selector{ProductID: "product"}, cmd, set)
	x.spec.DeviceProducts = map[string]string{"device": "other"}
	require.NoError(t, checkFeedback(&view{}, x))
	x.spec.DeviceProducts["device"] = "product"
	require.Error(t, checkFeedback(&view{}, x))
	d := &x.spec.Draft.Definition
	d.Trigger = ruleengine.Trigger{Kind: ruleengine.Property, Fields: []string{"temperature"}}
	d.Nodes[0].Action.Inputs = []ruleengine.Assignment{{Key: "pressure"}, {Key: "temperature"}}
	require.Error(t, checkFeedback(&view{}, x))
	d.Guard.Cooldown = time.Minute
	require.NoError(t, checkFeedback(&view{}, x))
	d.Guard.Cooldown = 0
	d.Nodes = append(d.Nodes, ruleengine.Node{Window: &ruleengine.Window{Kind: ruleengine.Quiet}})
	require.NoError(t, checkFeedback(&view{}, x))
	d.Nodes[0].Action.Kind = ruleengine.ManagedSignal
	x.spec.Draft.Managed.PolicyID = "policy"
	d.Trigger = ruleengine.Trigger{Kind: ruleengine.Alarm, PolicyID: "policy"}
	require.Error(t, checkFeedback(&view{}, x))
	d.Nodes[0].Action.Kind = ruleengine.Notify
	require.NoError(t, checkFeedback(&view{}, x))
}
