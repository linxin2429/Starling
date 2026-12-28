package ruleengine

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestNodeTargetIsolation(t *testing.T) {
	d := Definition{FormatVersion: 1, Trigger: Trigger{Kind: Manual}, EntryID: "run", Nodes: []Node{
		{ID: "run", Version: 1, Action: &Action{
			Kind: InvokeService, Target: "current", Method: "switch", Next: "set",
			Inputs: []Assignment{{Key: "state", Type: Bool, Literal: new(boolean(false))}},
		}},
		{ID: "set", Version: 1, Action: &Action{
			Kind: SetProperty, Target: "current", Method: "mode",
			Inputs: []Assignment{{Key: "mode", Type: Enum, Literal: new(Value{Type: Enum, Int: 1})}},
		}},
	}}
	schema := Schema{Targets: map[string]Target{
		NodeTarget("run"): {Inputs: map[string]Field{"state": {Type: Bool}}},
		NodeTarget("set"): {Inputs: map[string]Field{"mode": {Type: Enum, Members: []int64{1, 2}}}},
		"current":         {Inputs: map[string]Field{"other": {Type: Text}}},
	}}
	caps := Capabilities{RequireSchema: true}
	p, ds := Compile(t.Context(), d, schema, caps)
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	before := p.Digest()
	schema.Targets[NodeTarget("set")].Inputs["mode"].Members[0] = 3
	assertDiagnostic(t, d, "INVALID_LITERAL", schema, caps)
	delete(schema.Targets, NodeTarget("set"))
	assertDiagnostic(t, d, "INCOMPATIBLE_RESULT", schema, caps)
	if p.Digest() != before || d.Nodes[1].Action.Inputs[0].Members != nil {
		t.Fatal("caller data changed")
	}
}

func TestSchemaEnumeration(t *testing.T) {
	d := Definition{
		FormatVersion: 1, Trigger: Trigger{Kind: Property, Fields: []string{"mode"}},
		Reads: []Read{{Kind: Point, Type: Enum, Alias: "mode", Path: "mode"}}, EntryID: "select", Nodes: []Node{
			{ID: "select", Version: 1, Branch: &Branch{Mode: "FIRST", Cases: []Case{{ID: "yes", When: "obs.mode == 1", Next: "one"}}, Otherwise: "other"}},
			notifyNode("one"), notifyNode("other"),
		},
	}
	schema := Schema{Fields: map[string]Field{"mode": {Type: Enum, Members: []int64{2, 1}}}}
	p, ds := Compile(t.Context(), d, schema, Capabilities{})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	schema.Fields["mode"].Members[0] = 3
	e := pointAt("enum", 0, 0, Value{})
	e.Fields["mode"] = Reading{Eligible: true, SampleTime: wall(0), ModelVersion: 1, Value: Value{Type: Enum, Int: 3}}
	got := stepOnce(t, p, e, Frame{})
	if !reason(got, "FIELD_TYPE") || len(got.Actions) > 0 {
		t.Fatal(got)
	}
	b, ds := Compile(t.Context(), d, schema, Capabilities{})
	if len(ds) > 0 || p.Digest() == b.Digest() {
		t.Fatal(ds)
	}
	d.Nodes[0].Branch.Cases[0].When = "obs.mode == 10"
	assertDiagnostic(t, d, "EXPRESSION_TYPE", schema, Capabilities{})
}

func TestWindowPrefixAndCompatibility(t *testing.T) {
	d := fridge()
	d.EntryID = "calibrated"
	d.Reads = append(d.Reads, Read{Alias: "adjusted", Kind: Output, Path: "calibrated.n", Type: Double, Unit: "℃"})
	d.Nodes = append(d.Nodes, Node{ID: "calibrated", Version: 1, Map: &Mapping{
		Outputs: []Assignment{{Key: "n", Type: Double, Unit: "℃", Expression: "obs.temp * 2.0"}}, Next: "hot",
	}})
	w := d.Nodes[0].Window
	w.Enter, w.Exit = "obs.adjusted >= params.high", "obs.adjusted <= params.low"
	w.EnterFor, w.ExitFor = time.Second, time.Second
	w.LastReads = []string{"adjusted"}
	d.Nodes[1].Action.Inputs = []Assignment{{Key: "value", Type: Double, Unit: "℃", Expression: "obs.adjusted"}}
	p := compileTest(t, d)
	h := host(t, p)
	h.feed(0, 5)
	h.invalid(500)
	h.through(1_000)
	if len(h.actions) > 0 || !h.state.FireTime.IsZero() {
		t.Fatal(h.actions)
	}
	h.feed(2_000, 5)
	h.through(3_000)
	if len(h.actions) != 1 || h.actions[0].Inputs["value"] != decimal(10) {
		t.Fatal(h.actions)
	}
	original := p.StateDigest(h.frame.Params)
	d.Nodes[1].Action.Inputs = nil
	if compileTest(t, d).StateDigest(h.frame.Params) != original {
		t.Fatal("downstream changed state")
	}
	d.Nodes[3].Map.Outputs[0].Expression = "obs.temp * 3.0"
	if compileTest(t, d).StateDigest(h.frame.Params) == original {
		t.Fatal("changed input reused state")
	}
}

func TestInputBudgetAndFrozenParameters(t *testing.T) {
	d := Definition{FormatVersion: 1, EntryID: "accept", Trigger: Trigger{Kind: Manual}, Nodes: []Node{notifyNode("accept")}}
	large := Value{Type: Text, Text: strings.Repeat("v", 4096)}
	values := make(map[string]Value)
	for i := range 9 {
		key := fmt.Sprintf("v%d", i)
		d.Parameters = append(d.Parameters, Parameter{Key: key, Type: Text, Required: true})
		values[key] = large
	}
	p := compileTest(t, d)
	if _, ds := p.Bind(nil, values); len(ds) != 1 || ds[0].Reason != "RULE_BUDGET_EXCEEDED" {
		t.Fatal(ds)
	}
	in := Stimulus{Kind: Observe, Now: wall(0), Envelope: manual()}
	for _, v := range []map[string]Value{nil, values, {"v0": integer(1)}, {"other": large}} {
		f := Frame{Params: Parameters{Values: v}}
		if _, err := p.Step(t.Context(), f, Snapshot{}, in); !errors.Is(err, ErrInvalid) {
			t.Fatal(err)
		}
	}
	d.Parameters = nil
	e := manual()
	e.Fields = make(map[string]Reading)
	for i := range 9 {
		k := fmt.Sprintf("f%d", i)
		d.Reads = append(d.Reads, Read{Alias: k, Path: k, Kind: Point, Type: Text})
		e.Fields[k] = Reading{Value: large}
	}
	p = compileTest(t, d)
	in.Envelope = e
	if _, err := p.Step(t.Context(), Frame{}, Snapshot{}, in); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
}

func TestLiveProjectionLimit(t *testing.T) {
	d := pairGraph("EACH")
	outputs := make([]Assignment, 4)
	for i := range outputs {
		outputs[i] = Assignment{Key: fmt.Sprintf("x%d", i), Type: Text, Literal: new(Value{Type: Text, Text: strings.Repeat("v", 4096)})}
	}
	d.Nodes[1].Map.Outputs = outputs
	d.Nodes[0].Fork.Paths[1].Next = "another"
	d.Nodes = append(d.Nodes, Node{ID: "another", Version: 1, Map: &Mapping{Outputs: outputs, Next: "right"}})
	p := compileTest(t, d)
	in := Stimulus{Kind: Observe, Envelope: manual(), Now: wall(0)}
	if _, err := p.Step(t.Context(), Frame{}, Snapshot{}, in); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
}

func TestCycleAndFeedbackProtection(t *testing.T) {
	d := branches("FIRST")
	d.Nodes[1].Action = &Action{Kind: SetProperty, Target: "current", Method: "temperature"}
	assertDiagnostic(t, d, "UNGUARDED_FEEDBACK", Schema{}, Capabilities{})
	d.Guard.Cooldown = time.Minute
	compileTest(t, d)
	d.Nodes[1].Action = &Action{Kind: CallScene, Target: "second", Revision: 1, VersionID: "v", BindingID: "b"}
	assertDiagnostic(t, d, "RULE_CYCLE", Schema{RuleID: "first", Dependencies: map[string][]string{"second": {"first"}}}, Capabilities{})
	d.Nodes[1].Action.BindingID = ""
	assertDiagnostic(t, d, "UNPINNED_SCENE", Schema{}, Capabilities{})
}
