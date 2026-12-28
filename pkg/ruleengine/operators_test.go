package ruleengine

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func operatorPlan(t *testing.T, w Window, src Source, managed bool) *Plan {
	t.Helper()
	d := fridge()
	w.OnEnter = "raise"
	d.Parameters = nil
	if w.Lateness == nil {
		w.Lateness = new(time.Duration(0))
	}
	if src != Property && src != Aggregate {
		d.Trigger = Trigger{Kind: src}
		d.Reads = nil
	}
	if src == Security {
		d.Trigger.SecurityKind = "AUTH_FAILURE"
	}
	if src == Aggregate {
		d.Trigger = Trigger{
			Kind: Aggregate, Cron: CronSpec{Expression: "*/5 * * * *", TimeZone: "UTC"},
			Aggregate: AggregateSpec{PropertyID: "temperature", Function: "AVG", Width: 10 * time.Minute, MinSamples: 5},
		}
	}
	d.Nodes[0].Window = &w
	if !managed {
		d.Nodes[1] = notifyNode("raise")
		d.Nodes[2] = notifyNode("clear")
	}
	if w.OnExit == "" {
		d.Nodes = d.Nodes[:2]
	}
	p, ds := Compile(t.Context(), d, Schema{}, Capabilities{Managed: managed})
	if len(ds) > 0 {
		t.Fatalf("operator %s %+v", w.Kind, ds)
	}
	return p
}

func (h *testHost) invalid(ms int64) Decision {
	h.t.Helper()
	return h.obs(pointAt(fmt.Sprint(ms), ms, ms, integer(13)))
}

func TestDebounce(t *testing.T) {
	for _, tt := range []struct {
		k    Operator
		fire int64
	}{{Quiet, 9_000}, {LastInPeriod, 5_000}} {
		t.Run(string(tt.k), func(t *testing.T) {
			w := Window{Kind: tt.k, When: "obs.temp > 6.0", Cancel: "obs.temp < 2.0", Width: 5 * time.Second, LastReads: []string{"temp"}}
			p := operatorPlan(t, w, Property, true)
			h := host(t, p)
			h.feed(0, 9)
			h.feed(2_000, 8)
			h.feed(4_000, 7)
			h.feed(4_500, 3)
			if !h.state.FireTime.Equal(wall(tt.fire)) {
				t.Fatal(h.state.FireTime)
			}
			if tt.k == LastInPeriod {
				h.feed(5_000, 10)
			}
			d := h.wake()
			if len(d.Actions) != 1 || !d.Actions[0].EventTime.Equal(wall(tt.fire)) {
				t.Fatal(d.Actions)
			}
			v := d.Cursor.Values["obs.temp"].Value
			if tt.k == LastInPeriod && v != decimal(10) || tt.k == Quiet && v != decimal(7) {
				t.Fatal(v)
			}
			h.feed(10_000, 9)
			if d := h.invalid(11_000); d.Timer == nil || !d.Timer.Cancel {
				t.Fatal("invalid did not cancel")
			}
			h.feed(12_000, 9)
			if d := h.feed(13_000, 1); d.Timer == nil || !d.Timer.Cancel {
				t.Fatal("explicit cancellation failed")
			}
		})
	}
}

func TestCounters(t *testing.T) {
	for _, k := range []Operator{Consecutive, CountIn} {
		t.Run(string(k), func(t *testing.T) {
			w := Window{Kind: k, When: "obs.temp > 6.0", Count: 3, MaxGap: 2 * time.Second, Width: 10 * time.Second}
			if k == CountIn {
				w.OnExit = "clear"
			}
			p := operatorPlan(t, w, Property, false)
			h := host(t, p)
			for i, v := range []float64{8, 2, 8, 8} {
				h.feed(int64(i*1000), v)
			}
			if k == Consecutive {
				if len(h.actions) != 0 || h.state.Count != 2 {
					t.Fatal(h.state)
				}
				h.feed(4_000, 8)
				h.feed(5_000, 8)
				if len(h.actions) != 1 || h.state.Count != 3 {
					t.Fatal(h.actions)
				}
				h.feed(7_001, 8)
				if h.state.Count != 1 {
					t.Fatal(h.state)
				}
				return
			}
			if len(h.actions) != 1 || !h.state.Active {
				t.Fatal(h.state)
			}
			h.feed(10_000, 8)
			h.wake()
			if len(h.actions) != 1 || h.state.Count != 3 || !h.state.Active {
				t.Fatal(h.state)
			}
			h.invalid(11_000)
			h.through(20_000)
			if h.state.Count != 0 || !h.state.Active || len(h.actions) != 1 {
				t.Fatal(h.state)
			}
			h.through(21_000)
			if h.state.Active || len(h.actions) != 2 || h.actions[1].Target != "clear" {
				t.Fatal(h.state, h.actions)
			}
		})
	}
}

func TestSameTickCounters(t *testing.T) {
	for _, k := range []Operator{Consecutive, CountIn} {
		w := Window{
			Kind: k, When: "obs.temp > 6.0", Count: 2, MaxGap: time.Second, Width: time.Minute,
			Lateness: new(5 * time.Second),
		}
		p := operatorPlan(t, w, Property, false)
		h := host(t, p)
		e := pointAt("first", 0, 0, decimal(9))
		e.Hop, e.RootMID, e.CausationMID = 4, "original", "parent"
		h.obs(e)
		if d := h.obs(e); d.Changed || !reason(d, "DUPLICATE") {
			t.Fatal(d)
		}
		h.obs(pointAt("next", 0, 1, decimal(7)))
		h.obs(pointAt("third", 0, 2, decimal(4)))
		h.wake()
		if k == Consecutive {
			if len(h.actions) != 0 || h.state.Count != 0 {
				t.Fatal(h.state)
			}
		} else if len(h.actions) != 1 || h.actions[0].Cause.Hop != 5 {
			t.Fatal(h.actions)
		}
	}
}

func TestRollingQueueBudget(t *testing.T) {
	w := Window{Kind: CountIn, Width: time.Hour, When: "obs.temp > 6.0", Count: 2}
	p := operatorPlan(t, w, Property, false)
	h := host(t, p)
	h.feed(0, 9)
	for i := 1; i < maxHits; i++ {
		h.state.Hits = append(h.state.Hits, wall(0))
		h.state.HitHops = append(h.state.HitHops, 0)
	}
	h.state.Count = maxHits
	input := Stimulus{Now: wall(1), Kind: Observe, Envelope: pointAt("next", 1, 1, decimal(8))}
	if _, err := p.Step(t.Context(), h.frame, h.state, input); !errors.Is(err, ErrBudget) {
		t.Fatal(err)
	}
}

func TestChange(t *testing.T) {
	p := operatorPlan(t, Window{Kind: Change, Alias: "temp", Direction: "UP", Epsilon: 1, MaxGap: time.Second}, Property, false)
	h := host(t, p)
	h.feed(0, 8)
	h.feed(10, 8.6)
	h.feed(20, 9)
	h.feed(30, 6)
	h.feed(40, 7)
	h.invalid(50)
	h.feed(60, 9)
	h.feed(1_061, 10)
	if len(h.actions) != 2 || h.state.Previous != decimal(10) {
		t.Fatal(h.actions, h.state)
	}
}

func TestMissing(t *testing.T) {
	w := Window{Kind: Missing, FirstGrace: 120 * time.Second, Width: 90 * time.Second, Lateness: new(5 * time.Second), OnExit: "clear"}
	p := operatorPlan(t, w, Property, true)
	h := host(t, p)
	h.lifecycle(Activate)
	h.feed(60_000, 7)
	h.through(65_000)
	h.lifecycle(Activate)
	if !h.state.FireTime.Equal(wall(155_000)) {
		t.Fatal(h.state)
	}
	old := pointAt("old", -1, 110_000, decimal(8))
	if h.obs(old).Changed {
		t.Fatal(h.state)
	}
	if d := h.invalid(115_000); d.Changed || !reason(d, "INVALID_PRIMARY") {
		t.Fatal(d)
	}
	h.wake()
	if len(h.actions) != 1 || !h.state.Active || h.actions[0].Signal != "RAISE" {
		t.Fatal(h.actions)
	}
	h.invalid(160_000)
	h.feed(170_000, 7)
	h.wake()
	if h.state.Active || len(h.actions) != 2 || h.actions[1].Signal != "CLEAR" {
		t.Fatal(h.actions)
	}
	h = host(t, p)
	h.feed(130_000, 7)
	h.through(140_000)
	if len(h.actions) != 2 || !h.actions[0].EventTime.Equal(wall(120_000)) {
		t.Fatal(h.actions)
	}
	h = host(t, p)
	h.state.ValidFrom = wall(0).Add(time.Nanosecond)
	h.lifecycle(Activate)
	if !h.state.FireTime.Equal(wall(125_001)) {
		t.Fatal(h.state)
	}
}

func TestOffline(t *testing.T) {
	p := operatorPlan(t, Window{Kind: Offline, Width: 5 * time.Second, OnExit: "clear"}, Status, true)
	h := host(t, p)
	status := func(seq, ms int64, state string) Decision {
		e := pointAt(fmt.Sprintf("%d-%s", seq, state), ms, ms, Value{})
		e.Source, e.Epoch, e.State = Status, seq, state
		return h.obs(e)
	}
	status(1, 10_000, "OFFLINE")
	if d := status(1, 11_000, "SLEEP"); d.Changed || !reason(d, "STALE_STATUS") {
		t.Fatal(d)
	}
	if d := status(2, 9_000, "ONLINE"); d.Timer == nil || !d.Timer.Cancel || !reason(d, "STATUS_CLOCK_SKEW") {
		t.Fatal(d)
	}
	status(2, 12_000, "OFFLINE")
	h.wake()
	status(3, 20_000, "SLEEP")
	if !h.state.Active || len(h.actions) != 1 {
		t.Fatal(h.state)
	}
	status(4, -1, "ONLINE")
	if !h.state.Active {
		t.Fatal(h.state)
	}
	status(5, 25_000, "ONLINE")
	if h.state.Active || len(h.actions) != 2 || h.actions[1].Signal != "CLEAR" {
		t.Fatal(h.actions)
	}
}
