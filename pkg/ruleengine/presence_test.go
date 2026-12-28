package ruleengine

import (
	"slices"
	"testing"
	"time"
)

func TestOptionalBranchOutput(t *testing.T) {
	d := pairGraph("EACH")
	d.Nodes[5].Action.Inputs = []Assignment{{Key: "number", Type: Int, Expression: "branch.alpha.number"}}
	assertDiagnostic(t, d, "OPTIONAL_OUTPUT", Schema{}, Capabilities{})
	d.Nodes[4].Join.Next = "check"
	d.Nodes = append(d.Nodes, Node{ID: "check", Version: 1, Branch: &Branch{
		Mode:  "FIRST",
		Cases: []Case{{ID: "usable", When: "branch.alpha.present == true", Next: "final"}}, Otherwise: "failed",
	}})
	p := compileTest(t, d)
	before := stepOnce(t, p, manual(), Frame{})
	for _, s := range []string{"FAILED", "SUCCEEDED"} {
		mid := resume(t, p, before.Cursor, before.Actions[0].Path, s, 1, 1)
		result := resume(t, p, mid.Cursor, before.Actions[1].Path, "SUCCEEDED", 2, 1)
		if len(result.Actions) != 1 {
			t.Fatal(result)
		}
		action := result.Actions[0]
		if s == "SUCCEEDED" {
			if action.Path != "check/usable/final" || action.Inputs["number"] != integer(9) {
				t.Fatal(action)
			}
		} else if action.Path != "failed" {
			t.Fatal(action)
		}
	}
	d.Nodes[7].Branch.Cases[0].When = "branch.alpha.present || true"
	assertDiagnostic(t, d, "OPTIONAL_OUTPUT", Schema{}, Capabilities{})
}

func TestGuardedExpressions(t *testing.T) {
	for _, expr := range []string{
		"branch.alpha.present && branch.alpha.number > 1",
		"!branch.alpha.present || branch.alpha.number > 1",
		"false != branch.alpha.present && branch.alpha.number > 1",
	} {
		d := pairGraph("EACH")
		d.Nodes[5].Action.Inputs = []Assignment{{Key: "condition", Type: Bool, Expression: expr}}
		compileTest(t, d)
	}
	for _, expr := range []string{
		"branch.alpha.number > 1 || branch.alpha.present",
		"branch.alpha.present || branch.alpha.number > 1",
		"!branch.alpha.present && branch.alpha.number > 1",
	} {
		d := pairGraph("EACH")
		d.Nodes[5].Action.Inputs = []Assignment{{Key: "condition", Type: Bool, Expression: expr}}
		assertDiagnostic(t, d, "OPTIONAL_OUTPUT", Schema{}, Capabilities{})
	}
	d := scripted()
	d.Nodes[2].Action.Inputs = d.Nodes[1].Action.Inputs
	assertDiagnostic(t, d, "UNAVAILABLE_OUTPUT", Schema{}, Capabilities{})
}

func TestJoinUnselectedAndUnknown(t *testing.T) {
	d := branches("ALL")
	d.Nodes[0].Branch.JoinID = "both"
	d.Nodes[1].Action.Next = "both"
	d.Nodes[2].Action.Next = "both"
	d.Nodes = append(d.Nodes, Node{ID: "both", Version: 1, Join: &Join{
		SourceID: "choose", Mode: "ALL_SUCCESS", Timeout: 10 * time.Second, Next: "final",
	}}, notifyNode("final"))
	d.Nodes[5].Action.Inputs = []Assignment{
		{Key: "status", Type: Text, Expression: "branch.hot.status"},
		{Key: "selected", Type: Bool, Expression: "branch.hot.selected"},
	}
	p := compileTest(t, d)
	before := stepOnce(t, p, pointAt("in", 0, 0, decimal(85)), Frame{})
	if !slices.Equal(paths(before), []string{"choose/warm/b"}) {
		t.Fatal(before)
	}
	done := resume(t, p, before.Cursor, before.Actions[0].Path, "SUCCEEDED", 2, 1)
	if !slices.Equal(paths(done), []string{"final"}) {
		t.Fatal(done)
	}
	values := done.Actions[0].Inputs
	if values["status"].Text != "NOT_SELECTED" || values["selected"].Bool {
		t.Fatal(values)
	}
	d.Reads = append(d.Reads, Read{Alias: "u", Kind: Point, Path: "missing", Type: Bool})
	d.Nodes[0].Branch.Cases[0].When = "obs.u"
	p = compileTest(t, d)
	before = stepOnce(t, p, pointAt("in", 0, 0, decimal(85)), Frame{})
	if len(before.Actions) != 1 || !reason(before, "MISSING_FIELD") {
		t.Fatal(before)
	}
	done = resume(t, p, before.Cursor, before.Actions[0].Path, "SUCCEEDED", 2, 1)
	if len(done.Actions) > 0 || done.Outcome != "UNKNOWN" {
		t.Fatal(done)
	}
}

func TestUnpairedNestedBranches(t *testing.T) {
	d := pairGraph("ALL_SUCCESS")
	d.Nodes[0].Fork.Paths[0].Next = "inner"
	d.Nodes = append(d.Nodes, Node{ID: "inner", Version: 1, Branch: &Branch{
		Mode: "ALL", Cases: []Case{{ID: "inside", When: "true", Next: "extra"}}, Otherwise: "project",
	}}, notifyNode("extra"))
	assertDiagnostic(t, d, "UNPAIRED_JOIN", Schema{}, Capabilities{})
}
