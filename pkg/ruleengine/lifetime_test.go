package ruleengine

import (
	"fmt"
	"strings"
	"testing"
)

func TestFrozenLifetime(t *testing.T) {
	first, second := notifyNode("first"), notifyNode("second")
	first.Action.Next = second.ID
	second.Action.Inputs = []Assignment{{Key: "shown", Type: Text, Expression: "obs.keep"}}
	p := compileTest(t, Definition{
		FormatVersion: 1, Trigger: Trigger{Kind: Manual}, EntryID: first.ID, Nodes: []Node{second, first},
		Reads: []Read{{Alias: "drop", Kind: Point, Type: Text, Path: "drop"}, {Alias: "keep", Kind: Point, Type: Text, Path: "keep"}},
	})
	e := manual()
	e.Fields = map[string]Reading{
		"drop": {Value: Value{Type: Text, Text: "inactive"}},
		"keep": {Value: Value{Type: Text, Text: "needed"}},
	}
	d := stepOnce(t, p, e, Frame{})
	if len(d.Cursor.Values) != 1 || d.Cursor.Values["obs.keep"].Value.Text != "needed" {
		t.Fatal(d.Cursor.Values)
	}
	next := resume(t, p, d.Cursor, "first", "SUCCEEDED", 1, 1)
	if next.Actions[0].Inputs["shown"].Text != "needed" || len(next.Cursor.Values) != 0 {
		t.Fatal(next)
	}
}

func TestSequentialProjectionRelease(t *testing.T) {
	d := Definition{FormatVersion: 1, Trigger: Trigger{Kind: Manual}, EntryID: "m0"}
	text := Value{Type: Text, Text: strings.Repeat("v", 4096)}
	prev := ""
	for i := range 12 {
		name := fmt.Sprintf("m%d", i)
		a := Assignment{Key: "text", Type: Text, Expression: prev}
		if i == 0 {
			a.Literal = &text
		}
		d.Nodes = append(d.Nodes, Node{ID: name, Version: 1, Map: &Mapping{
			Outputs: []Assignment{a}, Next: fmt.Sprintf("m%d", i+1),
		}})
		prev = "out." + name + ".text"
	}
	end := notifyNode("m12")
	end.Action.Inputs = []Assignment{{Key: "projected", Type: Text, Expression: prev}}
	d.Nodes = append(d.Nodes, end)
	p := compileTest(t, d)
	d1 := stepOnce(t, p, manual(), Frame{})
	if d1.Actions[0].Inputs["projected"] != text || len(d1.Cursor.Pending[end.ID].Values) != 0 {
		t.Fatal(d1)
	}
	for i, n := range d.Nodes {
		if p.numbers[n.ID] != 1<<i {
			t.Fatalf("%s 深度错误", n.ID)
		}
	}
}

func TestStableLayerNumbering(t *testing.T) {
	p := compileTest(t, branches("ALL"))
	for i, id := range []string{"choose", "a", "b", "cold"} {
		if p.numbers[id] != 1<<i {
			t.Fatal(p.numbers)
		}
	}
}
