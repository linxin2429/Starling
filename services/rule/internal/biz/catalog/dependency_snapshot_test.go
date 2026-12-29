package catalog

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestBindingEvidenceAcrossPartialPublish(t *testing.T) {
	f := setup(t)
	f.devices()
	f.engine.Advanced = true
	f.store.view.Segments[1].Data.ProductID = "other"
	at := f.now()
	v := &view{Snapshot: f.store.view, scope: newTimeline(f.store.view.Segments)}
	d := secondDraft()
	d.Definition.Trigger = ruleengine.Trigger{Kind: ruleengine.Property, Fields: []string{"temperature"}, Primary: "temperature"}
	d.Definition.Reads = []ruleengine.Read{{
		Alias: "temp", Kind: ruleengine.Point, Path: "temperature",
		Type: ruleengine.Double, Unit: "℃",
	}}
	d.Definition.EntryID = "hot"
	d.Definition.Nodes = append(d.Definition.Nodes, ruleengine.Node{
		ID: "hot", Version: 1, Window: &ruleengine.Window{
			Kind: ruleengine.Hold, Enter: "obs.temp >= 8.0", Exit: "obs.temp <= 5.0",
			EnterFor: 5 * time.Minute, ExitFor: time.Minute, MaxGap: 90 * time.Second, OnEnter: "done", OnExit: "done",
		},
	})
	p := Publish{Change: Change{Expected: 1}, CapabilityDigest: ruleengine.CapabilityDigest(d.RequiredCapabilities)}
	b := Binding{Stamp: Stamp{ID: "a"}, Selector: Selector{Devices: []string{"A"}}}
	prepare := func(both bool, signature string) candidate {
		fields := map[string]ruleengine.Field{"temperature": {Type: ruleengine.Double, Unit: "℃"}}
		spec := Spec{Draft: d, SourceFields: fields, Models: map[string]Model{
			"model": {Source: true, ProductID: "model", Fields: fields, Signatures: map[string]string{"property/temperature": signature}},
		}}
		bs := []Binding{b}
		if both {
			spec.Models["other"] = Model{
				Source: true, ProductID: "other", Fields: fields,
				Signatures: map[string]string{"property/temperature": "other range"},
			}
			bs = append(bs, Binding{Stamp: Stamp{ID: "b"}, Selector: Selector{ProductID: "other"}})
		}
		plan, ds := compile(t.Context(), "rule", spec, f.engine)
		require.Empty(t, ds)
		x := candidate{view: v, plan: plan, spec: spec, bindings: bs}
		require.NoError(t, x.impacts(at, p, true))
		return x
	}
	first := prepare(true, "original")
	markStart(&first.items[0], at)
	v.Releases = []Release{{State: "COMMITTED", Items: first.items, Version: Version{Spec: first.spec}}}
	single := prepare(false, "original")
	require.NotEqual(t, first.plan.main.Digest(), single.plan.main.Digest())
	require.Equal(t, first.items[0].objectBand("A", "model"), single.items[0].objectBand("A", "model"))
	require.EqualValues(t, 1, single.Impact[0].Reused)
	changed := prepare(false, "changed")
	require.NotEqual(t, first.items[0].objectBand("A", "model").ID, changed.items[0].objectBand("A", "model").ID)
	for _, x := range []candidate{first, single} {
		e := entry{plan: x.plan, release: &Release{Version: Version{Spec: x.spec}}, item: &x.items[0]}
		selected, ok, err := v.bind(e, workflow.Selection{At: at, DeviceID: "A"})
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, first.items[0].objectBand("A", "model").Digest, selected.Plan.StateDigest(selected.Parameters))
	}
	// 同一选择器跨产品时，P 的数值范围变化不得重置 Q 的连续等待。
	b.Selector.Devices = []string{"A", "B"}
	both := prepare(true, "original")
	markStart(&both.items[0], at)
	v.Releases[0].Items = both.items
	mixed := prepare(true, "changed")
	require.EqualValues(t, 1, mixed.Impact[0].Reset)
	require.EqualValues(t, 1, mixed.Impact[0].Reused)
	e := entry{plan: both.plan, release: &v.Releases[0], item: &both.items[0]}
	require.NoError(t, f.unschedule(t.Context(), e, mixed.items[0], at, 2))
	require.Empty(t, f.lines.scheduled.StateEpoch)
	keep := f.lines.scheduled.KeepWait
	require.NotNil(t, keep)
	require.False(t, keep("A", "model"))
	require.True(t, keep("B", "other"))
	require.NoError(t, f.unschedule(t.Context(), e, Item{}, at, 2))
	require.Empty(t, f.lines.scheduled.StateEpoch)
	require.False(t, f.lines.scheduled.KeepWait("B", "other"))
}

func TestRetiredOverrideDoesNotMaskProduct(t *testing.T) {
	in := bandInputs{products: map[string][32]byte{"P": {1}, "Q": {2}}}
	b := Binding{Selector: Selector{Groups: []string{"g"}}}
	old := &Item{Bands: map[string]Band{"B": {ID: "override"}}}
	keys := in.keys(compiled{}, b, old)
	require.NotContains(t, keys, "B", "退组后删除覆盖，不得留下无来源签名的设备段")
	// 仍在组内的设备撤销覆盖时，仍须比较上个状态段的实际参数。
	m := Segment{Key: deviceKey("B")}
	m.Data.ProductID = "P"
	in.members = []Segment{m}
	require.Equal(t, "P", in.keys(compiled{}, b, old)["B"])
}

func TestSnapshotSeparatesResourcesFromInputs(t *testing.T) {
	m := Model{Source: true, Format: "json", Signatures: map[string]string{
		"property/temp": "temp", "property/unused": "unused", "event/alarm/level": "event",
	}, EventLevels: map[string]string{"alarm": "minor", "reset": "info"}}
	s := Spec{
		Draft: secondDraft(), Models: map[string]Model{"p": m},
		References: []Dependency{{Kind: "PRODUCT", ID: "p"}, {Kind: "DEVICE", ID: "d"}},
	}
	def := &s.Draft.Definition
	def.Trigger = ruleengine.Trigger{Kind: ruleengine.Property, Fields: []string{"temp"}}
	snapshot := func() ruleengine.DependencySnapshot {
		sum, err := s.dependencySnapshot()
		require.NoError(t, err)
		return sum
	}
	initial := snapshot()
	slices.Reverse(s.References)
	require.Equal(t, initial, snapshot())
	require.Equal(t, "d", s.References[0].ID)
	m.Signatures["property/unused"] = "other"
	m.Revision++
	s.Models["p"] = m
	next := snapshot()
	require.NotEqual(t, initial.Resources, next.Resources)
	require.Equal(t, initial.Evidence, next.Evidence)
	s.Signals = map[string]SignalTarget{"raise": {ProductID: "p"}}
	require.NotEqual(t, next.Resources, snapshot().Resources)
	s.References[0].Revision++
	require.Equal(t, initial.Evidence, snapshot().Evidence)
	def.Trigger = ruleengine.Trigger{Kind: ruleengine.Event, EventID: "alarm", Fields: []string{"reset"}}
	def.Reads = []ruleengine.Read{{Kind: ruleengine.Point, Path: "level"}}
	event := snapshot()
	m.EventLevels["reset"] = "critical"
	require.NotEqual(t, event.Evidence, snapshot().Evidence)
	event = snapshot()
	m.Signatures["event/alarm/level"] = "new"
	require.NotEqual(t, event.Evidence, snapshot().Evidence)
	def.Trigger = ruleengine.Trigger{Kind: ruleengine.Aggregate, Aggregate: ruleengine.AggregateSpec{PropertyID: "temp"}}
	aggregate := snapshot()
	m.Signatures["property/temp"] = "unit"
	require.NotEqual(t, aggregate.Evidence, snapshot().Evidence)
}
