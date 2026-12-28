package ruleengine

import (
	"slices"
	"testing"
	"time"
)

func parentChild(t *testing.T) *Plan {
	t.Helper()
	child := Definition{
		FormatVersion: 1, EntryID: "pause", Trigger: Trigger{Kind: Child},
		Reads: []Read{{Alias: "n", Kind: Point, Path: "n", Type: Int}},
		Nodes: []Node{
			{ID: "pause", Version: 1, Action: &Action{Kind: Delay, Delay: time.Second, Next: "issue"}},
			{ID: "issue", Version: 1, Action: &Action{
				Kind: InvokeService, Method: "run", Target: "other", Completion: "SUCCEEDED",
				Inputs: []Assignment{{Key: "number", Type: Int, Expression: "obs.n"}},
			}},
		},
	}
	sub := compileTest(t, child)
	parent := Definition{FormatVersion: 1, EntryID: "call", Trigger: Trigger{Kind: Manual}, Nodes: []Node{
		{ID: "call", Version: 1, Action: &Action{
			Kind: CallScene, Target: "nested", BindingID: "b", VersionID: "v", Revision: 2,
			Completion: "SUCCEEDED", Timeout: 5 * time.Second, Next: "done", OnFailure: "fallback",
			Inputs: []Assignment{{Key: "n", Type: Int, Literal: new(integer(4))}},
		}},
		notifyNode("done"), notifyNode("fallback"),
	}}
	schema := Schema{Targets: map[string]Target{
		"nested": {Revision: 2, CanComplete: true, Child: sub},
		"done":   {Revision: 1}, "fallback": {Revision: 1},
	}}
	p, ds := Compile(t.Context(), parent, schema, Capabilities{})
	if len(ds) > 0 || p.Cost().Depth != 2 || p.Cost().Actions != 4 {
		t.Fatal(ds)
	}
	return p
}

func sampleManual(until int64) Simulation {
	return Simulation{Start: wall(0), End: wall(until), Samples: []Sample{{Arrival: wall(0), Envelope: manual()}}}
}

func receiptAt(path, status string, at, revision int64) Fixture {
	return Fixture{Occurrence: 1, Receipt: Receipt{Path: path, Time: wall(at), Revision: revision, Status: status}}
}

func actionPaths(got Result) []string {
	var order []string
	for i := range got.Trace {
		if got.Trace[i].Kind == "ACTION" {
			order = append(order, got.Trace[i].Path)
		}
	}
	return order
}

func TestVirtualChild(t *testing.T) {
	p := parentChild(t)
	in := sampleManual(999)
	got := runSimulation(t, p, in)
	if got.Status != "COMPLETE" || len(got.Pending) != 2 || !slices.Equal(actionPaths(got), []string{"call", "call/pause"}) {
		t.Fatal(got)
	}
	for _, tt := range []struct {
		status, final string
		until         int64
		pending       int
	}{
		{"SUCCEEDED", "done", 3_000, 1},
		{"FAILED", "fallback", 3_000, 1},
		{"UNKNOWN", "", 3_000, 0},
		{"", "", 3_000, 2},
		{"", "", 5_500, 0},
	} {
		t.Run(tt.status, func(t *testing.T) {
			in := sampleManual(tt.until)
			in.Receipts = []Fixture{receiptAt("call/issue", "ACCEPTED", 1_100, 1)}
			if tt.status != "" {
				in.Receipts = append(in.Receipts, receiptAt("call/issue", tt.status, 1_500, 2))
			}
			got := runSimulation(t, p, in)
			paths := []string{"call", "call/pause", "call/issue"}
			if tt.final != "" {
				paths = append(paths, tt.final)
			}
			if !slices.Equal(actionPaths(got), paths) || len(got.Pending) != tt.pending {
				t.Fatal(actionPaths(got), got.Pending)
			}
		})
	}
}

func TestVirtualScripts(t *testing.T) {
	p := compileTest(t, scripted())
	in := sampleManual(3_000)
	got := runSimulation(t, p, in)
	if !slices.Equal(actionPaths(got), []string{"compute"}) || len(got.Pending) > 0 {
		t.Fatal(got)
	}
	fixture := receiptAt("compute", "SUCCEEDED", 1_000, 1)
	fixture.Receipt.Outputs = map[string]Value{"value": integer(2)}
	in.Receipts = []Fixture{fixture}
	got = runSimulation(t, p, in)
	if !slices.Equal(actionPaths(got), []string{"compute", "send"}) || len(got.Pending) != 1 {
		t.Fatal(got)
	}
	in.Receipts[0].Receipt.Outputs["value"] = decimal(3)
	got = runSimulation(t, p, in)
	if len(actionPaths(got)) != 1 || len(got.Pending) > 0 {
		t.Fatal(got)
	}
}

func TestVirtualQuotaAndReceipt(t *testing.T) {
	d := Definition{
		FormatVersion: 1, Trigger: Trigger{Kind: Manual}, EntryID: "request", Guard: Guard{Rate: 1},
		Nodes: []Node{notifyNode("request")},
	}
	d.Nodes[0].Action.Completion = "SUCCEEDED"
	p := compileTest(t, d)
	in := sampleManual(2000)
	in.Samples = append(in.Samples, in.Samples[0], in.Samples[0])
	in.Samples[1].Envelope.MID = "second"
	in.Samples[2].Envelope.MID = "third"
	in.Samples[2].Arrival = wall(1_000)
	in.Receipts = []Fixture{
		receiptAt("request", "ACCEPTED", 100, 1), receiptAt("request", "FAILED", 200, 1), receiptAt("request", "SUCCEEDED", 900, 2),
	}
	fixture := receiptAt("request", "FAILED", 500, 1)
	fixture.Occurrence = 2
	in.Receipts = append(in.Receipts, fixture)
	got := runSimulation(t, p, in)
	if got.Processed != 3 || len(records(got.Trace, "QUOTA")) != 1 || len(actionPaths(got)) != 2 || len(got.Pending) != 1 {
		t.Fatal(got)
	}
	receipts := records(got.Trace, "RECEIPT")
	if len(receipts) != 4 || receipts[1].State != "STALE" || receipts[3].Reason != "BEFORE_ACTION" {
		t.Fatal(receipts)
	}
}
