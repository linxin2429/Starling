package ruleengine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

func wall(ms int64) time.Time { return time.UnixMilli(1_750_000_000_000 + ms).UTC() }

func pointAt(id string, ms, recv int64, value Value) Envelope {
	return Envelope{
		MID: id, Source: Property, TenantID: "t", DeviceID: "a", BindingID: "b",
		EventTime: wall(ms), ReceiveTime: wall(recv), Fields: map[string]Reading{
			"temperature": {Value: value, Unit: "℃", SampleTime: wall(ms), ModelVersion: 2, Eligible: true},
		},
	}
}

type testHost struct {
	t       *testing.T
	p       *Plan
	state   Snapshot
	frame   Frame
	actions []Intent
	timers  []TimerIntent
	gap     time.Time
}

func host(t *testing.T, p *Plan) *testHost {
	t.Helper()
	params, ds := p.Bind(nil, nil)
	if len(ds) > 0 {
		t.Fatalf("bind %+v", ds)
	}
	return &testHost{t: t, p: p, frame: Frame{Params: params}, state: Snapshot{
		Key:       StateKey{TenantID: "t", BindingID: "b", ObjectID: "a", ObjectType: "DEVICE", NodeID: p.windowID, Epoch: "first"},
		ValidFrom: wall(0), Semantic: p.StateDigest(params),
	}}
}

func (h *testHost) apply(in Stimulus) Decision {
	h.t.Helper()
	old := h.state
	in.GapEnd = h.gap
	d, err := h.p.Step(h.t.Context(), h.frame, old, in)
	if err != nil {
		h.t.Fatalf("%s %s @ %s: %v; state=%+v", in.Kind, in.Envelope.MID, in.Now, err, old)
	}
	h.actions = append(h.actions, d.Actions...)
	if d.Timer != nil {
		h.timers = append(h.timers, *d.Timer)
	}
	if !d.Changed {
		return d
	}
	if d.Next.Revision != old.Revision+1 {
		h.t.Fatalf("revision %d after %d", d.Next.Revision, old.Revision)
	}
	data, err := d.Next.MarshalBinary()
	if err != nil {
		h.t.Fatal(err)
	}
	var recovered Snapshot
	if err = recovered.UnmarshalBinary(data); err != nil {
		h.t.Fatal(err)
	}
	again, err := recovered.MarshalBinary()
	if err != nil || !bytes.Equal(data, again) {
		h.t.Fatalf("restart: %v", err)
	}
	recovered.ResumedAt = d.Next.ResumedAt // 宿主另行保存
	h.state = recovered
	return d
}

func (h *testHost) obs(e Envelope) Decision {
	h.t.Helper()
	return h.apply(Stimulus{Kind: Observe, Now: e.ReceiveTime, Envelope: e})
}

func (h *testHost) feed(ms int64, v float64) Decision {
	h.t.Helper()
	return h.obs(pointAt(fmt.Sprint(ms), ms, ms, decimal(v)))
}

func (h *testHost) lifecycle(k StimulusKind) Decision {
	h.t.Helper()
	return h.apply(Stimulus{Kind: k, Now: wall(0), Envelope: pointAt(string(k), 0, 0, decimal(10))})
}

func (h *testHost) wakeWith(timer TimerIntent, at time.Time) Decision {
	h.t.Helper()
	return h.apply(Stimulus{
		Kind: Wake, Now: at, FireTime: timer.FireTime, Generation: timer.Generation,
		Envelope: pointAt(fmt.Sprintf("wake-%d", timer.Generation), 0, 0, decimal(0)),
	})
}

func (h *testHost) wake() Decision {
	h.t.Helper()
	if h.state.FireTime.IsZero() {
		h.t.Fatal("no timer")
	}
	return h.wakeWith(TimerIntent{Generation: h.state.Generation, FireTime: h.state.FireTime}, h.state.FireTime)
}

func (h *testHost) through(ms int64) {
	h.t.Helper()
	for i := 0; !h.state.FireTime.IsZero() && !h.state.FireTime.After(wall(ms)); i++ {
		if i > 300 {
			h.t.Fatal("timer loop")
		}
		h.wake()
	}
}

func reason(d Decision, want string) bool {
	return slices.ContainsFunc(d.Diagnostics, func(v Diagnostic) bool { return v.Reason == want })
}

func holdTest(t *testing.T, span, late, maxGap time.Duration) *Plan {
	t.Helper()
	d := fridge()
	w := d.Nodes[0].Window
	w.Lateness, w.EnterFor, w.ExitFor, w.MaxGap = new(late), span, span, maxGap
	return compileTest(t, d)
}

func TestHoldBoundary(t *testing.T) {
	p := holdTest(t, 10*time.Second, 5*time.Second, 20*time.Second)
	for _, tt := range []struct {
		name    string
		samples []Envelope
		raise   bool
	}{
		{"before", []Envelope{pointAt("a", 10_000, 14_999, decimal(2))}, false},
		{"equal", []Envelope{pointAt("a", 10_000, 15_000, decimal(2))}, false},
		{"after", []Envelope{pointAt("a", 10_000, 15_001, decimal(2))}, true},
		{"future", []Envelope{pointAt("a", 12_000, 12_000, decimal(2))}, true},
		{"earlier", []Envelope{pointAt("a", 12_000, 12_000, decimal(2)), pointAt("b", 9_000, 14_000, decimal(2))}, false},
		{"late head", []Envelope{pointAt("a", 8_000, 8_000, decimal(10)), pointAt("b", 9_000, 15_001, decimal(2))}, true},
		{"same point", []Envelope{pointAt("a", 10_000, 14_000, decimal(10)), pointAt("b", 10_000, 15_000, decimal(10))}, true},
		{"conflict", []Envelope{pointAt("a", 10_000, 14_000, decimal(10)), pointAt("b", 10_000, 15_000, decimal(2))}, false},
		{"late conflict", []Envelope{pointAt("a", 10_000, 14_000, decimal(10)), pointAt("b", 10_000, 15_001, decimal(2))}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := host(t, p)
			h.feed(0, 10)
			h.wake()
			first := h.timers[1]
			if first.Generation != 2 || !first.FireTime.Equal(wall(15_000)) {
				t.Fatal(first)
			}
			for i := range tt.samples {
				h.obs(tt.samples[i])
			}
			h.through(18_000)
			if len(h.actions) != boolCount(tt.raise) {
				t.Fatalf("got %+v", h.actions)
			}
			if tt.raise {
				it := h.actions[0]
				if it.Signal != "RAISE" || !it.EventTime.Equal(wall(10_000)) || it.Cause.RootMID != "0" || it.Cause.Hop != 1 {
					t.Fatal(it)
				}
			}
			for range 2 {
				d := h.wakeWith(first, wall(25_000))
				if d.Changed || !reason(d, "STALE_TIMER") {
					t.Fatal(d)
				}
			}
		})
	}
}

func boolCount(b bool) int {
	if b {
		return 1
	}
	return 0
}

func TestNewDeadlineAfterRestart(t *testing.T) {
	p := holdTest(t, time.Second, 5*time.Second, 20*time.Second)
	for _, recv := range []int64{14_999, 15_000, 15_001} {
		h := host(t, p)
		h.feed(9_000, 9)
		h.obs(pointAt("low", 10_000, recv, decimal(2)))
		h.through(20_000)
		if len(h.actions) != boolCount(recv > 15_000) || !h.state.Watermark.Equal(wall(10_000)) {
			t.Fatal(recv, h.actions)
		}
	}
}

func TestGapAndEpoch(t *testing.T) {
	p := holdTest(t, 120*time.Second, 0, 90*time.Second)
	for _, gap := range []int64{89_999, 90_000, 90_001} {
		h := host(t, p)
		h.feed(0, 9)
		h.feed(gap, 9)
		h.through(120_000)
		if len(h.actions) != boolCount(gap <= 90000) {
			t.Fatal(gap, h.actions)
		}
	}
	h := host(t, p)
	h.state.ValidFrom = wall(100_000).Add(time.Microsecond)
	h.lifecycle(Activate)
	h.lifecycle(Activate)
	if d := h.obs(pointAt("old", 100_000, 101_000, decimal(9))); d.Changed || !reason(d, "BEFORE_STATE_EPOCH") {
		t.Fatal(d)
	}
	h.feed(101_000, 9)
	if d := h.feed(101_000, 9); d.Changed || !reason(d, "LATE") {
		t.Fatal(d)
	}
	if d := h.lifecycle(Deactivate); d.Timer == nil || !d.Timer.Cancel || !d.Next.Closed {
		t.Fatal(d)
	}
	if d := h.feed(103_000, 10); d.Changed || !reason(d, "CLOSED_EPOCH") {
		t.Fatal(d)
	}
}

func TestStepInvalid(t *testing.T) {
	p := holdTest(t, 0, 0, 0)
	h := host(t, p)
	e := pointAt("a", 0, 0, decimal(9))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Step(ctx, Frame{}, h.state, Stimulus{}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, patch := range []func(*Stimulus){
		func(v *Stimulus) { v.Now = time.Time{} },
		func(v *Stimulus) { v.Envelope.Hop = 1 },
		func(v *Stimulus) { v.Envelope.TenantID = "different" },
		func(v *Stimulus) { v.Envelope.DeviceID = "different" },
		func(v *Stimulus) { v.Kind = "INVALID" },
	} {
		v := Stimulus{Kind: Observe, Now: wall(1), Envelope: e}
		patch(&v)
		if _, err := p.Step(t.Context(), h.frame, h.state, v); !errors.Is(err, ErrInvalid) {
			t.Fatal(v, err)
		}
	}
	h.feed(0, 9)
	h.feed(1, 4)
	if len(h.actions) != 2 || !h.state.LastSignal.Equal(wall(1)) {
		t.Fatal(h.actions)
	}
}
