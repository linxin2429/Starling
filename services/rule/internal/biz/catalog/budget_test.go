package catalog

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func propertyCandidate(t *testing.T, field string, count int) candidate {
	t.Helper()
	d := stop(ruleengine.Property)
	d.Trigger.Fields = []string{field}
	d.Trigger.Primary = field
	d.Nodes = []ruleengine.Node{{
		ID: "done", Version: 1,
		Action: &ruleengine.Action{Kind: ruleengine.Notify, Target: "channel", Revision: 1},
	}}
	s := Spec{
		Draft: Draft{Definition: d}, Targets: map[string]ruleengine.Target{"channel": {Revision: 1, CanComplete: true}},
		SourceFields: map[string]ruleengine.Field{field: {Type: ruleengine.Double}},
	}
	plan, diags := compile(t.Context(), "rule", s, ruleengine.Runtime{})
	require.Empty(t, diags)
	x := candidate{rule: Rule{Draft: s.Draft}, plan: plan, spec: s, Preview: Preview{Cost: plan.main.Cost()}}
	for range count {
		x.bindings = append(x.bindings, Binding{Stamp: Stamp{ID: idgen.NewString()}, Selector: Selector{ProductID: "meter"}})
	}
	return x
}

func previous(x candidate) *view {
	v := &view{}
	r := &Release{Version: Version{Stamp: Stamp{ID: "first"}, Spec: x.spec}}
	for i := range x.bindings {
		v.entries = append(v.entries, entry{item: &Item{Binding: x.bindings[i]}, release: r, plan: x.plan})
	}
	return v
}

func TestBudgetUsesCombinedReport(t *testing.T) {
	first := propertyCandidate(t, "temperature", 33)
	second := propertyCandidate(t, "humidity", 32)
	v := previous(first)
	require.ErrorIs(t, checkBudget(v, second), ErrBudget)
	second.bindings = second.bindings[:31]
	require.NoError(t, checkBudget(v, second))
	second.bindings = second.bindings[:32]
	second.bindings[31].ID = first.bindings[0].ID
	require.NoError(t, checkBudget(v, second))
	second.bindings[31].ID = idgen.NewString()
	second.bindings[31].Selector = Selector{ProductID: "other"}
	require.NoError(t, checkBudget(v, second))
	second.bindings[31].Selector = Selector{Groups: []string{"future"}}
	require.ErrorIs(t, checkBudget(v, second), ErrBudget)
}

func TestConcurrentCandidateLimits(t *testing.T) {
	f := setup(t)
	f.devices()
	r, b := f.save(t, stop(ruleengine.Manual), Selector{})
	p := f.plan(t, r, b)
	task, err := f.Publish(t.Context(), p)
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	f.scope.revoked = true
	q := workflow.Selection{Restore: true, TenantID: p.TenantID, At: f.now()}
	_, err = f.Select(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
	q.BindingID, q.VersionID = b.ID, task.VersionID
	rows, err := f.Select(t.Context(), q)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	q.Restore = false
	_, err = f.Select(t.Context(), q)
	require.ErrorIs(t, err, ErrDenied)
}

func TestResourceUpperBounds(t *testing.T) {
	b := Binding{Selector: Selector{Groups: []string{"dynamic"}}}
	costs := make([]*inputCost, 0, 5)
	for n := range 5 {
		d := stop(ruleengine.Property)
		for i := range 7 {
			d.Reads = append(d.Reads, ruleengine.Read{
				Kind: ruleengine.Latest, MaxAge: time.Minute,
				DeviceID: fmt.Sprintf("device-%d", n*7+i), Path: "temperature",
			})
		}
		c := costOf(&b, Spec{Draft: Draft{Definition: d}}, "", ruleengine.Cost{})
		c.changed = true
		costs = append(costs, c)
	}
	require.True(t, fitsProducts(costs[:4], false))
	require.False(t, fitsProducts(costs, false))
	for _, v := range costs {
		v.fields = nil
	}
	for n := range 129 {
		costs[n%5].fields = append(costs[n%5].fields, [2]string{"device", fmt.Sprint(n)})
	}
	require.False(t, fitsProducts(costs, false))
	costs[3].fields = costs[3].fields[1:]
	require.True(t, fitsProducts(costs, false))
	for _, v := range costs {
		v.fields = nil
	}
	for _, check := range []struct {
		name  string
		set   func(v *inputCost, intValue int)
		limit int
	}{
		{"动作", func(v *inputCost, n int) { v.actions = n }, 128},
		{"行", func(v *inputCost, n int) { v.rows = n }, 4096 - 32},
		{"字节", func(v *inputCost, n int) { v.bytes = n }, 8 << 20},
	} {
		t.Run(check.name, func(t *testing.T) {
			single := &inputCost{changed: true}
			check.set(single, check.limit)
			require.True(t, fitsReport([]*inputCost{single}, false))
			check.set(single, check.limit+1)
			require.False(t, fitsReport([]*inputCost{single}, false))
		})
	}
	raw := stop(ruleengine.Raw)
	raw.Nodes = []ruleengine.Node{{Action: &ruleengine.Action{Kind: ruleengine.Subscription}}}
	boundary := costOf(&b, Spec{Draft: Draft{Definition: raw}}, "", ruleengine.Cost{Actions: 1})
	boundary.changed = true
	costs = make([]*inputCost, 0, 32)
	for range 32 {
		costs = append(costs, boundary)
	}
	require.False(t, fitsProducts(costs, true))
	require.True(t, fitsProducts(costs[:16], true))
}
