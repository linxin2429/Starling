package ruleengine

import (
	"encoding/json/v2"
	"strings"
	"testing"
)

func TestBoundProjection(t *testing.T) {
	field := Field{Type: Double, Unit: "℃"}
	target := Target{Revision: 1, Inputs: map[string]Field{"value": field}, Projection: map[string]string{"value": "temperature"}}
	action := &Action{Kind: Subscription, Target: "stream", Revision: 1, Inputs: []Assignment{{Key: "value", Field: field, Expression: "obs.t"}}}
	d := Definition{
		FormatVersion: 1, Trigger: Trigger{Kind: Property, Fields: []string{"temperature"}}, EntryID: "send",
		Reads: []Read{{Alias: "t", Kind: Point, Path: "temperature", Field: field}, {Alias: "temperature", Kind: Point, Path: "private", Field: field}},
		Nodes: []Node{{ID: "send", Version: 1, Action: action}},
	}
	schema := Schema{Targets: map[string]Target{"stream": target}}
	check := func() {
		t.Helper()
		if _, ds := Compile(t.Context(), d, schema, Capabilities{}); len(ds) != 0 {
			t.Fatal(ds)
		}
	}
	check()
	for _, source := range []string{"obs.temperature", "obs.t + obs.temperature", "out.unbound.field", "1.0", "params.t"} {
		action.Inputs[0].Expression = source
		assertDiagnostic(t, d, "UNAUTHORIZED_PROJECTION", schema, Capabilities{})
	}
	action.Inputs[0].Expression = ""
	action.Inputs[0].Literal = new(decimal(10))
	assertDiagnostic(t, d, "UNAUTHORIZED_PROJECTION", schema, Capabilities{})
	d.EntryID = "copy"
	d.Nodes = append(d.Nodes, Node{ID: "copy", Version: 1, Map: &Mapping{
		Next:    "send",
		Outputs: []Assignment{{Key: "mapped", Expression: "obs.t", Field: field}},
	}})
	action.Inputs[0].Literal = nil
	action.Kind = Sink
	action.Inputs[0].Expression = "out.copy.mapped"
	assertDiagnostic(t, d, "UNAUTHORIZED_PROJECTION", schema, Capabilities{})
	target.Projection["value"] = "out.copy.mapped"
	check()
	d.Reads = append(d.Reads, Read{Alias: "converted", Path: "copy.mapped", Kind: Output, Field: field})
	action.Inputs[0].Expression = "obs.converted"
	check()
	delete(target.Projection, "value")
	assertDiagnostic(t, d, "UNAUTHORIZED_PROJECTION", schema, Capabilities{})
	for _, x := range []Target{{}, target} {
		data, err := json.Marshal(x)
		if err != nil {
			t.Fatal(err)
		}
		var y Target
		if json.Unmarshal(data, &y) != nil || (x.Projection == nil) != (y.Projection == nil) ||
			(x.Inputs == nil) != (y.Inputs == nil) || strings.Contains(string(data), "private") {
			t.Fatal(string(data))
		}
	}
}

func TestApprovedOptionalInput(t *testing.T) {
	field := Field{Type: Double, Unit: "℃"}
	a := &Action{Kind: Sink, Target: "sink", Revision: 1, Inputs: []Assignment{{Key: "value", Field: field, Expression: "obs.optional"}}}
	d := Definition{
		FormatVersion: 1, EntryID: "send", Trigger: Trigger{Kind: Property, Fields: []string{"temperature"}},
		Reads: []Read{{Alias: "optional", Kind: Point, Path: "other", Field: field}},
		Nodes: []Node{{ID: "send", Version: 1, Action: a}},
	}
	target := Target{
		Revision: 1, Inputs: map[string]Field{"value": field}, Projection: map[string]string{"value": "other"},
		OptionalInputs: map[string]bool{"value": true},
	}
	schema := Schema{Targets: map[string]Target{"sink": target}}
	p, ds := Compile(t.Context(), d, schema, Capabilities{})
	if p == nil {
		t.Fatal(ds)
	}
	delete(target.OptionalInputs, "value")
	e := pointAt("a", 1, 1, decimal(8))
	got := stepOnce(t, p, e, Frame{})
	if len(got.Actions) != 1 || len(got.Actions[0].Inputs) != 0 {
		t.Fatal(got)
	}
	invalid := e.Fields["temperature"]
	invalid.Unit = "other"
	e.Fields["other"] = invalid
	if got = stepOnce(t, p, e, Frame{}); len(got.Actions) != 0 {
		t.Fatal("invalid field considered optional")
	}
	e.Fields["other"] = e.Fields["temperature"]
	if got = stepOnce(t, p, e, Frame{}); len(got.Actions) != 1 || got.Actions[0].Inputs["value"] != decimal(8) {
		t.Fatal(got)
	}
	a.Inputs = nil
	assertDiagnostic(t, d, "MISSING_PROJECTION", schema, Capabilities{})
	target.OptionalInputs["value"] = true
	if next, ds := Compile(t.Context(), d, schema, Capabilities{}); next == nil || len(ds) != 0 {
		t.Fatal(ds)
	}
}

func TestStoredTargetRejectsProgram(t *testing.T) {
	if _, err := json.Marshal(Target{Child: compileTest(t, fridge())}); err == nil {
		t.Fatal("persisted process-local VM")
	}
	if json.Unmarshal([]byte(`{"Child":{}}`), new(Target)) == nil {
		t.Fatal("injected child")
	}
}
