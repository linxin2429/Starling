package ruleengine

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func coldInputs(drop bool) Simulation {
	in := Simulation{Start: wall(0), End: wall(420_000), Objects: map[string]SampleObject{
		"b": {Device: map[string]Value{"high": decimal(6), "low": decimal(4)}},
	}}
	for i := range 8 {
		v := 7.0
		if i >= 6 {
			v = 4
		}
		ms := int64(60_000 * i)
		for _, id := range []string{"a", "b"} {
			if drop && id == "b" && (i == 2 || i == 3) {
				continue
			}
			e := pointAt(fmt.Sprintf("%s-%d", id, i), ms, ms, decimal(v))
			e.DeviceID = id
			in.Samples = append(in.Samples, Sample{Arrival: wall(ms), Envelope: e})
		}
	}
	return in
}

func runSimulation(t *testing.T, p *Plan, in Simulation) Result {
	t.Helper()
	got, err := p.Simulate(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func records(rs []Record, kind string) []Record {
	var out []Record
	for i := range rs {
		if rs[i].Kind == kind {
			out = append(out, rs[i])
		}
	}
	return out
}

func TestColdSimulation(t *testing.T) {
	p := compileTest(t, fridge())
	in := coldInputs(false)
	got := runSimulation(t, p, in)
	if got.Status != "COMPLETE" || got.Processed != 16 || len(got.Pending) != 2 || len(in.Objects) != 1 {
		t.Fatalf("status %s, samples %d, pending %v", got.Status, got.Processed, got.Pending)
	}
	actions := records(got.Trace, "ACTION")
	if len(actions) != 2 || actions[0].Object != "b" || actions[1].Object != "b" || actions[0].State != "RAISE" ||
		actions[1].State != "CLEAR" || !actions[0].EventTime.Equal(wall(300_000)) ||
		!actions[1].EventTime.Equal(wall(420_000)) {
		t.Fatalf("unexpected actions %+v", actions)
	}
	if actions := records(runSimulation(t, p, coldInputs(true)).Trace, "ACTION"); len(actions) != 0 {
		t.Fatal(actions)
	}
	a, b, err := Compare(t.Context(), p, p, in)
	if err != nil || !reflect.DeepEqual(a, b) || !reflect.DeepEqual(a, got) {
		t.Fatal(err, a.FirstDifference)
	}
	changed := fridge()
	changed.Nodes[0].Window.EnterFor = 120 * time.Second
	a, b, err = Compare(t.Context(), p, compileTest(t, changed), in)
	if err != nil || a.FirstDifference == 0 || a.FirstDifference != b.FirstDifference {
		t.Fatal(err, a.FirstDifference)
	}
	for i := 0; i < a.FirstDifference-1; i++ {
		if a.Trace[i] != b.Trace[i] {
			t.Fatalf("earlier difference %d", i)
		}
	}
	in.Receipts = []Fixture{
		{Occurrence: 1, Receipt: Receipt{Path: "raise", Status: "ACCEPTED", Revision: 1, Time: wall(300_000)}},
		{Occurrence: 1, Receipt: Receipt{Path: "clear", Status: "SUCCEEDED", Revision: 1, Time: wall(420_000)}},
	}
	got = runSimulation(t, p, in)
	if len(got.Pending) != 0 || len(records(got.Trace, "RECEIPT")) != 2 {
		t.Fatal(got.Pending)
	}
}

func TestVirtualOrder(t *testing.T) {
	p := holdTest(t, 10*time.Second, 5*time.Second, 20*time.Second)
	for _, prior := range []bool{false, true} {
		in := Simulation{
			Start: wall(0), End: wall(15_000),
			Samples: []Sample{
				{Arrival: wall(0), Envelope: pointAt("start", 0, 0, decimal(9))},
				{Arrival: wall(15_000), Envelope: pointAt("low", 10_000, 15_000, decimal(3)), WakeFirst: prior},
			},
		}
		got := runSimulation(t, p, in)
		if len(records(got.Trace, "ACTION")) != boolCount(prior) {
			t.Fatalf("prior=%v %+v", prior, got.Trace)
		}
	}
	h := host(t, p)
	h.feed(0, 9)
	h.wake()
	old := h.state.clone()
	in := Simulation{Start: wall(5_000), End: wall(14_999), Objects: map[string]SampleObject{"a": {Initial: &h.state}}}
	got := runSimulation(t, p, in)
	if len(got.Pending) != 1 || got.Pending[0].Kind != "TIMER" {
		t.Fatal(got)
	}
	in.End = wall(15_000)
	got = runSimulation(t, p, in)
	if len(records(got.Trace, "ACTION")) != 1 || !reflect.DeepEqual(h.state, old) {
		t.Fatal(got)
	}
	h.state.Semantic = [32]byte{111}
	got = runSimulation(t, p, in)
	if got.Status != "NOT_REPRODUCIBLE" || got.Reason != "INCOMPATIBLE_STATE" {
		t.Fatal(got)
	}
}

func TestVirtualBudgetAndEvidence(t *testing.T) {
	d := fridge()
	d.Nodes = []Node{{ID: "hot", Version: 1, Stop: &Stop{Reason: "done"}}}
	p := compileTest(t, d)
	in := coldInputs(false)
	in.Unavailable = true
	if got := runSimulation(t, p, in); got.Status != "NOT_REPRODUCIBLE" {
		t.Fatal(got)
	}
	in.Unavailable = false
	in.Samples[3].Unavailable = true
	if got := runSimulation(t, p, in); got.Status != "NOT_REPRODUCIBLE" || got.Processed != 3 {
		t.Fatal(got)
	}
	in.Samples[3].Unavailable = false
	in.InputBytes = simBytes + 1
	if got := runSimulation(t, p, in); got.Status != "TRUNCATED" || got.Processed != 0 {
		t.Fatal(got)
	}
	in.InputBytes = 0
	in.End = in.Start.Add(25 * time.Hour)
	if got := runSimulation(t, p, in); got.Status != "TRUNCATED" || got.Reason != "TIME_SPAN" {
		t.Fatal(got)
	}
	in.End = wall(420_000)
	in.Samples = slices.Repeat(in.Samples, 17)
	for i := range in.Samples {
		in.Samples[i].Arrival = wall(int64(i))
	}
	got := runSimulation(t, p, in)
	if got.Status != "TRUNCATED" || got.Processed != 256 || got.Reason != "INPUT_COUNT" {
		t.Fatal(got.Status, got.Processed)
	}
	if got.Trace[len(got.Trace)-1].Ordinal != 257 {
		t.Fatal(got.Trace[len(got.Trace)-1])
	}
	in = coldInputs(false)
	in.Samples = append(in.Samples, in.Samples[0], in.Samples[1])
	in.Samples[16].Envelope.Simulated = true
	in.Samples[17].Envelope.Fields = maps.Clone(in.Samples[1].Envelope.Fields)
	got = runSimulation(t, p, in)
	duplicates := records(got.Trace, "INPUT")
	if len(duplicates) != 2 || duplicates[0].Reason != "MID_CONFLICT" || duplicates[1].Reason != "DUPLICATE" {
		t.Fatal(duplicates)
	}
	in.Objects["a"] = SampleObject{Product: map[string]Value{"high": decimal(3)}}
	if got = runSimulation(t, p, in); got.Status != "COMPLETE" {
		t.Fatal(got.Status)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := Compare(ctx, p, p, in); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := p.Simulate(t.Context(), Simulation{}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
}

func TestVirtualOutputBudget(t *testing.T) {
	s := simulator{result: Result{Status: "COMPLETE"}}
	e := &virtualEvent{at: wall(0)}
	for i := range 1024 {
		e.ordinal = i + 1
		s.record(e, Record{Kind: "NODE", Path: strings.Repeat("p", 1536)})
	}
	if s.result.Status != "TRUNCATED" || s.result.Reason != "OUTPUT_BYTES" || s.bytes > simBytes {
		t.Fatal(s.result.Status)
	}
}

func TestManagedWindowEvidence(t *testing.T) {
	p := compileTest(t, fridge())
	got := runSimulation(t, p, coldInputs(false))
	actions := records(got.Trace, "ACTION")
	if len(actions) != 2 {
		t.Fatal(actions)
	}
	first, last := actions[0].Evidence, actions[1].Evidence
	if first.First != wall(0) || first.Last != wall(300_000) || first.Count != 6 || first.Due != wall(300_000) ||
		first.MaxGapMillis != 90_000 || first.Watermark != wall(300_000) || first.Received != wall(300_000) ||
		last.First != wall(360_000) || last.Count != 2 || last.Due != wall(420_000) {
		t.Fatal(first, last)
	}
	e := Envelope{Source: Aggregate, WindowStart: wall(1), WindowEnd: wall(11), SampleCount: 9}
	if v := p.signal(Snapshot{}, Snapshot{}, e); v.Count != 9 || v.First != wall(1) || v.Last != wall(11) {
		t.Fatal(v)
	}
}

func TestCompareBindings(t *testing.T) {
	in := coldInputs(false)
	p := compileTest(t, fridge())
	ignored := SampleObject{EffectiveTime: wall(5_000_000), LastAdmission: wall(5_000_000)}
	old, next, err := CompareBindings(t.Context(), p, p, in, map[string]SampleObject{"b": ignored})
	if err != nil || len(records(old.Trace, "ACTION")) != 2 || len(records(next.Trace, "ACTION")) != 0 ||
		old.FirstDifference <= 0 || old.FirstDifference != next.FirstDifference {
		t.Fatalf("绑定变更未正确反映到预演轨迹，旧版 %d，新版 %d，错误 %v", old.FirstDifference, next.FirstDifference, err)
	}
	ignored.Device = in.Objects["b"].Device
	old, next, err = CompareBindings(t.Context(), p, p, in, map[string]SampleObject{"b": ignored})
	if err != nil || !reflect.DeepEqual(old, next) || old.FirstDifference != 0 {
		t.Fatalf("候选侧替换了不准更改的初态或准入余额，差异位置 %d，错误 %v", old.FirstDifference, err)
	}
}
