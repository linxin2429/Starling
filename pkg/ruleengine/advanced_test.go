package ruleengine

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func advanced(d Definition) AdvancedRuleDefinition {
	d.FormatVersion = 2
	return AdvancedRuleDefinition{Definition: d, RequiredCapabilities: []string{RuntimeV2}}
}

func advancedPlanFor(t *testing.T, d AdvancedRuleDefinition, schema Schema) *Plan {
	t.Helper()
	p, ds := CompileAdvanced(t.Context(), d, schema, Capabilities{Managed: true}, Runtime{Advanced: true})
	if p == nil || len(ds) != 0 {
		t.Fatal(ds)
	}
	return p
}

func TestAdvancedAdmission(t *testing.T) {
	d := advanced(fridge())
	assertDiagnostic(t, d.Definition, "UNSUPPORTED_VERSION", Schema{}, Capabilities{Managed: true})
	for _, tc := range []struct {
		version  int
		required []string
		on       bool
		reason   string
	}{
		{1, d.RequiredCapabilities, true, "UNSUPPORTED_VERSION"},
		{3, d.RequiredCapabilities, true, "UNSUPPORTED_VERSION"},
		{2, d.RequiredCapabilities, false, "UNSUPPORTED_CAPABILITY"},
		{2, nil, true, "UNSUPPORTED_CAPABILITY"},
		{2, []string{"unknown"}, true, "UNSUPPORTED_CAPABILITY"},
		{2, []string{RuntimeV2, RuntimeV2}, true, "UNSUPPORTED_CAPABILITY"},
		{2, []string{RuntimeV2, "extra"}, true, "UNSUPPORTED_CAPABILITY"},
	} {
		bad := d
		bad.Definition.FormatVersion, bad.RequiredCapabilities = tc.version, tc.required
		p, ds := CompileAdvanced(t.Context(), bad, Schema{}, Capabilities{Managed: true}, Runtime{Advanced: tc.on})
		if p != nil || len(ds) != 1 || ds[0].Reason != tc.reason {
			t.Fatalf("准入 %v 返回 %+v", tc, ds)
		}
	}
	if CapabilityDigest([]string{"a", "b"}) != CapabilityDigest([]string{"b", "a"}) ||
		CapabilityDigest(d.RequiredCapabilities) == CapabilityDigest(nil) {
		t.Fatal("能力集的摘要不稳定或未覆盖声明")
	}
}

func TestAdvancedDependencyCompatibility(t *testing.T) {
	d := advanced(fridge())
	s := Schema{Snapshot: DependencySnapshot{Resources: [32]byte{1}, Evidence: [32]byte{2}}}
	p := advancedPlanFor(t, d, s)
	params, ds := p.Bind(nil, nil)
	if len(ds) != 0 {
		t.Fatal(ds)
	}
	state := p.StateDigest(params)
	v1 := compileTest(t, fridge())
	if v1.Digest() == p.Digest() || v1.StateDigest(params) == state || v1.Dependencies() != (DependencySnapshot{}) ||
		v1.RequiredCapabilities() != nil || p.Dependencies() != s.Snapshot {
		t.Fatal("未隔离旧计划和第二版计划")
	}
	s.Snapshot.Resources[0]++
	next := advancedPlanFor(t, d, s)
	if next.Digest() == p.Digest() || next.StateDigest(params) != state {
		t.Fatal("交付依赖换代应替换计划并保留观测")
	}
	s.Snapshot.Evidence[0]++
	changed := advancedPlanFor(t, d, s)
	if changed.Digest() == next.Digest() || changed.StateDigest(params) == state {
		t.Fatal("观测语义变化仍接管了旧状态")
	}
	h := host(t, p)
	h.lifecycle(Activate)
	e := pointAt("reading", 1, 1, decimal(9))
	in := Stimulus{Kind: Observe, Envelope: e, Now: e.ReceiveTime}
	if _, err := changed.Step(t.Context(), h.frame, h.state, in); !errors.Is(err, ErrInvalid) {
		t.Fatal("跨语义恢复", err)
	}
	if _, err := next.Step(t.Context(), h.frame, h.state, in); err != nil {
		t.Fatal(err)
	}
	params.Values["high"] = decimal(7)
	if p.StateDigest(params) == state {
		t.Fatal("对象有效参数未进入状态摘要")
	}
	d.RequiredCapabilities[0] = "unknown"
	p.RequiredCapabilities()[0] = "changed"
	if !slices.Equal(p.RequiredCapabilities(), []string{RuntimeV2}) || p.Dependencies().Resources[0] != 1 {
		t.Fatal("外部修改影响已编译计划")
	}
}

func TestAdvancedIndexFencing(t *testing.T) {
	ctx := t.Context()
	d := advanced(fridge())
	p := advancedPlanFor(t, d, Schema{})
	base := compileTest(t, fridge())
	entries := []IndexEntry{
		{TenantID: "t", BindingID: "a", Plan: base, Selector: "ALL"},
		{TenantID: "t", BindingID: "b", Plan: p, Selector: "MULTI_GROUPS", IDs: []string{"g", "h"}},
	}
	weak := Runtime{Advanced: true, Limits: Cost{Nodes: 2}}
	if idx, err := NewIndex(entries); idx != nil || !errors.Is(err, ErrCoverage) {
		t.Fatal("旧副本部分接管了目录", err)
	}
	if idx, err := weak.NewIndex(entries); idx != nil || !errors.Is(err, ErrCoverage) {
		t.Fatal("超预算仍装载了目录", err)
	}
	if weak.Supports(nil) || !weak.Supports(base) {
		t.Fatal("新预算影响旧图")
	}
	if got, ds := CompileAdvanced(ctx, d, Schema{}, Capabilities{Managed: true}, weak); got != nil ||
		len(ds) != 1 || ds[0].Reason != "RULE_BUDGET_EXCEEDED" {
		t.Fatal(ds)
	}
	full := Runtime{Advanced: true, Limits: p.Cost()}
	idx, err := full.NewIndex(entries)
	if err != nil {
		t.Fatal(err)
	}
	slots, err := idx.Lookup(ctx, Query{TenantID: "t", Groups: []string{"g", "h"}, Kind: Property, Keys: []string{"temperature"}})
	if err != nil || !slices.Equal(slots, []int{0, 1}) {
		t.Fatal(slots, err)
	}
}

func TestAdvancedExpandedBudget(t *testing.T) {
	used := Cost{Nodes: 3, Edges: 3, Width: 3, Actions: 3, Depth: 3, Expressions: 3, Duration: 3 * time.Second}
	for _, limit := range []Cost{
		{Nodes: 2}, {Edges: 2}, {Width: 2}, {Actions: 2}, {Depth: 2}, {Expressions: 2}, {Duration: time.Second},
	} {
		if (Runtime{Limits: limit}).admits(used) {
			t.Fatal("预算未生效", limit)
		}
	}
	d := advanced(fridge())
	d.Definition.Nodes = make([]Node, 65)
	got, ds := CompileAdvanced(t.Context(), d, Schema{}, Capabilities{}, Runtime{Advanced: true, Limits: Cost{Nodes: 100}})
	if got != nil || len(ds) != 1 || ds[0].Reason != "RULE_BUDGET_EXCEEDED" {
		t.Fatal("副本预算放宽了硬上限", ds)
	}
}

func TestAdvancedChildCapability(t *testing.T) {
	base := parentChild(t)
	child := base.children["call"]
	second := advancedPlanFor(t, advanced(child.Definition()), Schema{})
	schema := Schema{Targets: map[string]Target{
		"nested": {Revision: 2, CanComplete: true, Child: second},
		"done":   {Revision: 1}, "fallback": {Revision: 1},
	}}
	assertDiagnostic(t, base.Definition(), "UNSUPPORTED_CAPABILITY", schema, Capabilities{})
	first := advancedPlanFor(t, advanced(base.Definition()), schema)
	schema.Targets["nested"] = Target{Revision: 2, CanComplete: true, Child: child}
	other := advancedPlanFor(t, advanced(base.Definition()), schema)
	if first.Digest() == other.Digest() || first.Cost() != base.Cost() || other.Cost() != base.Cost() {
		t.Fatal("子图版本或展开成本缺失")
	}
}

func TestAdvancedFieldContracts(t *testing.T) {
	s := Schema{Fields: map[string]Field{"mode": {Type: Enum, Members: []int64{3, 1}}}}
	d := advanced(Definition{
		EntryID: "done", Trigger: Trigger{Kind: Property, Fields: []string{"mode"}, Primary: "mode"},
		Reads: []Read{{Alias: "mode", Kind: Point, Path: "mode", Type: Enum}},
		Nodes: []Node{{ID: "done", Version: 1, Stop: &Stop{}}},
	})
	p := advancedPlanFor(t, d, s)
	p.Primary().Members[0] = 9
	s.Fields["mode"].Members[0] = 8
	if !slices.Equal(p.Primary().Members, []int64{1, 3}) || !slices.Equal(p.Definition().Reads[0].Members, []int64{1, 3}) {
		t.Error("主测点或读取的枚举域可被外部修改")
	}
	for _, field := range []Field{
		{Type: Enum, Members: []int64{1, 1}}, {Type: Int, Members: []int64{1}}, {Type: Double, Unit: "℉"},
	} {
		q := advanced(fridge())
		if field.Unit != "" {
			q.Definition.Reads[0].Field = field
		} else {
			q.Definition.Parameters = append(q.Definition.Parameters, Parameter{Key: "extra", Field: field})
		}
		if plan, ds := CompileAdvanced(t.Context(), q, Schema{}, Capabilities{Managed: true}, Runtime{Advanced: true}); plan != nil || len(ds) == 0 {
			t.Error("未拒绝无效类型或单位", field)
		}
	}
}
