package ruleengine

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCompileFieldContracts(t *testing.T) {
	celsius := Field{Type: Double, Unit: "℃"}
	wholeCelsius := Field{Type: Int, Unit: "℃"}
	fahrenheit := Field{Type: Double, Unit: "℉"}
	mode := Field{Type: Enum, Members: []int64{1, 0}}
	otherMode := Field{Type: Enum, Members: []int64{2, 0}}
	badRead := Diagnostic{Path: "reads.setting", Reason: "UNKNOWN_OUTPUT"}
	badInput := Diagnostic{NodeID: "set", Path: "inputs.value", Reason: "INCOMPATIBLE_RESULT"}
	for _, tc := range []struct {
		name                     string
		output, declared, target Field
		want                     Diagnostic
	}{
		{"match", celsius, celsius, celsius, Diagnostic{}},
		{"outputType", wholeCelsius, celsius, celsius, badRead},
		{"outputUnit", fahrenheit, celsius, celsius, badRead},
		{"inputType", celsius, celsius, wholeCelsius, badInput},
		{"inputUnit", celsius, celsius, fahrenheit, badInput},
		{"enumOrder", mode, Field{Type: Enum, Members: []int64{0, 1}}, mode, Diagnostic{}},
		{"outputMembers", otherMode, mode, mode, badRead},
		{"inputMembers", mode, mode, otherMode, badInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// 两个枚举范围都接受 0，不能靠字面量越界发现契约不兼容。
			d := Definition{
				FormatVersion: 1, Trigger: Trigger{Kind: Manual}, EntryID: "source",
				Reads: []Read{{Alias: "setting", Kind: Output, Path: "source.value", Field: tc.declared}},
				Nodes: []Node{
					{ID: "source", Version: 1, Map: &Mapping{
						Outputs: []Assignment{{Key: "value", Field: tc.output, Literal: &Value{Type: tc.output.Type}}},
						Next:    "set",
					}},
					{ID: "set", Version: 1, Action: &Action{
						Kind: SetProperty, Target: "current", Method: "value",
						Inputs: []Assignment{{Key: "value", Field: tc.declared, Expression: "obs.setting"}},
					}},
				},
			}
			s := Schema{Targets: map[string]Target{NodeTarget("set"): {Inputs: map[string]Field{"value": tc.target}}}}
			caps := Capabilities{RequireSchema: true}
			check := func(p *Plan, ds []Diagnostic) {
				t.Helper()
				if tc.want.Reason == "" {
					require.Empty(t, ds)
					require.NotNil(t, p)
					return
				}
				require.Len(t, ds, 1, "应拒绝 %s，原因 %s", tc.want.Path, tc.want.Reason)
				require.Equal(t, tc.want.NodeID, ds[0].NodeID)
				require.Equal(t, tc.want.Path, ds[0].Path)
				require.Equal(t, tc.want.Reason, ds[0].Reason)
				require.Nil(t, p)
			}
			// 两版都要求类型和单位一致。第二版还要求枚举成员相同。
			if tc.declared.Type != Enum {
				check(Compile(t.Context(), d, s, caps))
			}
			check(CompileAdvanced(t.Context(), advanced(d), s, caps, Runtime{Advanced: true}))
		})
	}
}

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
