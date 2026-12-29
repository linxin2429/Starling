package ruleengine

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestCandidateIndex(t *testing.T) {
	d := branches("ALL")
	d.Trigger.Fields = []string{"temperature", "pressure"}
	p := compileTest(t, d)
	entries := []IndexEntry{
		{TenantID: "first", BindingID: "z", RuleID: "r", VersionID: "v1", Revision: 10, Plan: p, Selector: "ALL", Until: wall(100)},
		{TenantID: "first", BindingID: "a", Plan: p, Selector: "PRODUCT", IDs: []string{"p"}},
		{TenantID: "first", BindingID: "a", Plan: p, Selector: "MULTI_DEVICES", IDs: []string{"d", "b"}},
		{TenantID: "first", BindingID: "a", Plan: p, Selector: "MULTI_GROUPS", IDs: []string{"x", "y"}},
		{TenantID: "other", BindingID: "z", Plan: p, Selector: "ALL"},
		{TenantID: "first", BindingID: "z", RuleID: "r", VersionID: "v2", Revision: 11, Plan: p, Selector: "ALL", From: wall(100)},
		{TenantID: "first", BindingID: "binding", Plan: p, Selector: "BINDING"},
	}
	idx, err := NewIndex(entries)
	if err != nil {
		t.Fatal(err)
	}
	entries[1].IDs[0] = "changed"
	q := Query{
		TenantID: "first", Kind: Property, ProductID: "p", DeviceID: "d", Groups: []string{"x", "y"},
		Keys: []string{"pressure", "temperature"}, At: wall(90),
	}
	check := func(q Query, want ...int) {
		t.Helper()
		got, err := idx.Lookup(t.Context(), q)
		if err != nil || !slices.Equal(got, want) {
			t.Fatal(got, want, err)
		}
	}
	check(q, 1, 0)
	q.HistoryOnly = true
	check(q)
	q.HistoryOnly = false
	q.ProductID = ""
	check(q, 2, 0)
	q.DeviceID = ""
	q.At = wall(100)
	check(q, 3, 6, 5)
	q.Keys = []string{"other"}
	check(q)
	q.BindingID = "z"
	q.VersionID = "v1"
	check(q, 0)
	q.RuleID = "another"
	check(q)
	q.RuleID, q.Revision = "r", 11
	check(q)
	q.Incomplete = true
	if _, err = idx.Lookup(t.Context(), q); !errors.Is(err, ErrCoverage) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = idx.Lookup(ctx, q); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestIndexProductIntersection(t *testing.T) {
	p := compileTest(t, branches("ALL"))
	for _, selector := range []string{"MULTI_GROUPS", "MULTI_DEVICES"} {
		t.Run(selector, func(t *testing.T) {
			entries := make([]IndexEntry, maxCandidates+1)
			for i := range entries {
				entries[i] = IndexEntry{
					TenantID: "t", BindingID: fmt.Sprint(i), Plan: p, Selector: selector,
					IDs: []string{"target"}, ProductID: "other",
				}
			}
			entries[maxCandidates].ProductID = "selected"
			idx, err := NewIndex(entries)
			if err != nil {
				t.Fatal(err)
			}
			q := Query{
				TenantID: "t", Kind: Property, Keys: []string{"temperature"}, At: wall(1),
				DeviceID: "target", Groups: []string{"target"}, ProductID: "selected",
			}
			check := func(want ...int) {
				t.Helper()
				got, err := idx.Lookup(t.Context(), q)
				if err != nil || !slices.Equal(got, want) {
					t.Fatal(got, want, err)
				}
			}
			check(maxCandidates)
			q.ProductID = ""
			if _, err := idx.Lookup(t.Context(), q); !errors.Is(err, ErrBudget) {
				t.Fatal(err)
			}
			q.BindingID = "0"
			check(0)
			q.ProductID = "selected"
			check()
			q.DeviceID = ""
			check(0)
		})
	}
}

func TestIndexCoverageAndLimits(t *testing.T) {
	p := compileTest(t, branches("ALL"))
	e := IndexEntry{TenantID: "first", BindingID: "b", Plan: p, Selector: "ALL"}
	for _, change := range []func(*IndexEntry){
		func(e *IndexEntry) { e.Plan = nil },
		func(e *IndexEntry) { e.TenantID = "" },
		func(e *IndexEntry) { e.From, e.Until = wall(9), wall(9) },
		func(e *IndexEntry) { e.Selector = "PRODUCT" },
		func(e *IndexEntry) { e.IDs = []string{"d"} },
		func(e *IndexEntry) { e.Selector = "UNKNOWN" },
	} {
		x := e
		change(&x)
		if _, err := NewIndex([]IndexEntry{x}); !errors.Is(err, ErrInvalid) {
			t.Fatal(x, err)
		}
	}
	q := Query{TenantID: "first", Kind: Property, Keys: []string{"temperature"}, At: wall(1)}
	check := func(entries []IndexEntry, want error) {
		t.Helper()
		idx, err := NewIndex(entries)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = idx.Lookup(t.Context(), q); !errors.Is(err, want) {
			t.Fatal(err)
		}
	}
	alt := e
	alt.Revision = 2
	check([]IndexEntry{e, alt}, ErrCoverage)
	entries := make([]IndexEntry, 65)
	for i := range entries {
		entries[i] = e
		entries[i].BindingID = fmt.Sprint(i)
	}
	check(entries, ErrBudget)
	check(entries[:64], nil)
	for i := range 33 {
		d := branches("ALL")
		d.Reads = append(d.Reads, Read{Kind: Latest, Alias: "remote", Type: Int, Path: "v", DeviceID: fmt.Sprint(i), MaxAge: time.Second})
		entries[i].Plan = compileTest(t, d)
	}
	check(entries[:33], ErrBudget)
}

func TestCyclicAndCatalog(t *testing.T) {
	graph := map[string][]string{"a": {"b", "c"}, "b": {"c"}, "c": {"d"}, "x": {"x"}}
	if Cyclic("a", graph) || !Cyclic("x", graph) {
		t.Fatal(graph)
	}
	graph["d"] = []string{"a"}
	if !Cyclic("a", graph) {
		t.Fatal(graph)
	}
	caps := Capabilities{Enabled: map[ActionKind]bool{Notify: true}}
	items := Components(caps)
	if len(items) < 19 {
		t.Fatal(items)
	}
	for _, c := range items {
		if c.Effect && c.Available != (c.Kind == "NOTIFY") || !c.Available && c.Reason == "" {
			t.Fatal(c)
		}
	}
	items[0].Description = "changed"
	if Components(caps)[0].Description == "changed" {
		t.Fatal("mutable catalog")
	}
}

func TestLatestProof(t *testing.T) {
	d := branches("FIRST")
	d.Reads[0] = Read{Alias: "t", Type: Double, Unit: "℃", Kind: Latest, DeviceID: "remote", Path: "temp", MaxAge: time.Second}
	p := compileTest(t, d)
	e := pointAt("in", 2_000, 2_000, decimal(4))
	good := Reading{Value: decimal(95), Unit: "℃", SampleTime: wall(1_000), Eligible: true, ModelVersion: 1, Complete: true, Proven: true}
	for _, tt := range []struct {
		why    string
		mutate func(*Reading)
	}{
		{"", func(*Reading) {}},
		{"UNPROVEN", func(r *Reading) { r.Proven = false }},
		{"UNPROVEN", func(r *Reading) { r.Eligible = false }},
		{"UNPROVEN", func(r *Reading) { r.ModelVersion = 0 }},
		{"INCOMPLETE", func(r *Reading) { r.Complete = false }},
		{"STALE", func(r *Reading) { r.SampleTime = wall(999) }},
		{"FUTURE", func(r *Reading) { r.SampleTime = wall(2_001) }},
		{"MISSING_TIME", func(r *Reading) { r.SampleTime = time.Time{} }},
		{"FIELD_TYPE", func(r *Reading) { r.Unit = "K" }},
		{"NO_GRANT", func(r *Reading) { r.Reason = "NO_GRANT" }},
	} {
		r := good
		tt.mutate(&r)
		f := Frame{Latest: map[string]map[string]Reading{"remote": {"temp": r}}, ReadTime: wall(2_000)}
		got := stepOnce(t, p, e, f)
		if !got.Required || len(got.Actions) != boolCount(tt.why == "") || tt.why != "" && !reason(got, tt.why) {
			t.Fatal(tt.why, got)
		}
	}
	if got := stepOnce(t, p, e, Frame{}); !reason(got, "MISSING_FIELD") {
		t.Fatal(got)
	}
}

func TestSourceMatches(t *testing.T) {
	for _, tt := range []struct {
		t   Trigger
		in  Envelope
		key string
	}{
		{Trigger{Kind: Event, EventID: "open", Fields: []string{"closed"}}, Envelope{EventID: "closed"}, "closed"},
		{Trigger{Kind: Raw, Topic: "custom/hello"}, Envelope{Topic: "custom/hello"}, "custom/hello"},
		{Trigger{Kind: Alarm, PolicyID: "p", States: []string{"ACKNOWLEDGED"}}, Envelope{PolicyID: "p", State: "ACKNOWLEDGED"}, "p"},
		{Trigger{Kind: Status}, Envelope{Epoch: 3, State: "ONLINE"}, ""},
		{
			Trigger{Kind: Command, Method: "test", States: []string{"FAILED"}},
			Envelope{Method: "test", State: "FAILED", Revision: 4, TerminalRevision: 4, DeliveryUnconfirmed: new(false)},
			"test",
		},
	} {
		d := Definition{FormatVersion: 1, Trigger: tt.t, EntryID: "end", Nodes: []Node{{ID: "end", Version: 1, Stop: &Stop{}}}}
		p := compileTest(t, d)
		tt.in.Source = tt.t.Kind
		tt.in.EventTime = wall(0)
		if !p.Match(tt.in) || !slices.Contains(tt.t.keys(), tt.key) {
			t.Fatal(tt)
		}
		tt.in.Simulated = true
		if p.Match(tt.in) {
			t.Fatal(tt)
		}
		tt.in.Simulated = false
		if tt.t.Kind == Command {
			tt.in.Revision = 5
			if p.Match(tt.in) {
				t.Fatal("supplemental revision triggered")
			}
			tt.in.Revision = 4
			tt.in.DeliveryUnconfirmed = nil
			if p.Match(tt.in) {
				t.Fatal("missing evidence")
			}
		}
	}
}
