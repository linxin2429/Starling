package ruleengine

import (
	"testing"
	"time"
)

func TestPossibleActivityRequiresFreshEvidence(t *testing.T) {
	p := holdTest(t, 10*time.Second, 0, 20*time.Second)
	for _, first := range []float64{3, 10} {
		h := host(t, p)
		h.state.PossiblyActive = true
		h.state.ValidFrom = wall(100_000)
		h.lifecycle(Activate)
		if d := h.obs(pointAt("old", 99_999, 101_000, decimal(3))); d.Changed || !reason(d, "BEFORE_STATE_EPOCH") {
			t.Fatal(d)
		}
		h.feed(102_000, first)
		if h.state.Active || !h.state.PossiblyActive || h.state.Recovering != (first < 5) {
			t.Fatal(h.state)
		}
		h.invalid(105_000)
		h.feed(108_000, first)
		h.through(117_999)
		if len(h.actions) != 0 || !h.state.PossiblyActive {
			t.Fatal(h.state)
		}
		h.through(118_000)
		expected := "RAISE"
		if first < 5 {
			expected = "CLEAR"
		}
		if len(h.actions) != 1 || h.actions[0].Signal != expected || h.state.PossiblyActive || h.state.Active != (first > 8) {
			t.Fatal(h.actions, h.state)
		}
		h.feed(120_000, first)
		h.through(135_000)
		if len(h.actions) != 1 {
			t.Fatal(h.actions)
		}
	}
	h := host(t, p)
	h.state.PossiblyActive = true
	h.feed(0, 3)
	h.feed(1_000, 9)
	if h.state.Recovering || !h.state.Deadline.Equal(wall(11_000)) {
		t.Fatal(h.state)
	}
	h.through(11_000)
	if len(h.actions) != 1 || h.actions[0].Signal != "RAISE" {
		t.Fatal(h.actions)
	}
}

func TestPreviousOfflineAndMissing(t *testing.T) {
	h := host(t, operatorPlan(t, Window{Kind: Offline, Width: time.Minute, OnExit: "clear"}, Status, true))
	h.state.PossiblyActive = true
	e := pointAt("online", 20, 20, Value{})
	e.Source, e.State, e.Epoch = Status, "ONLINE", 2
	if d := h.obs(e); !d.Recovery || d.Next.PossiblyActive || len(d.Actions) != 1 {
		t.Fatal(d)
	}
	h = host(t, operatorPlan(t, Window{Kind: Missing, FirstGrace: time.Minute, Width: time.Minute, OnExit: "clear"}, Property, true))
	h.state.PossiblyActive = true
	h.lifecycle(Activate)
	if h.state.FireTime.IsZero() {
		t.Fatal(h.state)
	}
	if d := h.invalid(10); d.Changed || !h.state.PossiblyActive {
		t.Fatal(d)
	}
	if d := h.feed(20, 9); !d.Recovery || len(d.Actions) != 1 || d.Next.PossiblyActive {
		t.Fatal(d)
	}
}

func TestPeriodAndRecovery(t *testing.T) {
	d := fridge()
	from := wall(0)
	minute := from.Hour()*60 + from.Minute()
	// 基准时刻恰落在分内的第 40 秒，日历在第 20 秒后关闭。
	d.Guard.Calendar = Calendar{TimeZone: "UTC", Intervals: []Interval{{Day: from.Weekday(), Start: minute, End: minute + 1}}}
	w := d.Nodes[0].Window
	w.EnterFor, w.ExitFor = 30*time.Second, 15*time.Second
	p := compileTest(t, d)
	h := host(t, p)
	h.feed(0, 9)
	if !h.state.FireTime.Equal(wall(20_000)) {
		t.Fatal(h.state)
	}
	h.wake()
	if len(h.actions) != 0 || !h.state.Deadline.IsZero() {
		t.Fatal(h.state)
	}
	if !reason(h.feed(30_000, 10), "OUTSIDE_PERIOD") {
		t.Fatal("outside observation")
	}
	h = host(t, p)
	h.state.PossiblyActive = true
	h.feed(31_000, 2)
	h.through(46_000)
	if len(h.actions) != 1 || h.actions[0].Signal != "CLEAR" {
		t.Fatal(h.actions)
	}
}

func TestRepeatRequiresNewEvidence(t *testing.T) {
	d := fridge()
	w := d.Nodes[0].Window
	w.EnterFor, w.ExitFor, w.RepeatAfter = 0, 0, time.Minute
	h := host(t, compileTest(t, d))
	h.feed(0, 9)
	h.feed(59_999, 10)
	h.through(90_000)
	if len(h.actions) != 1 {
		t.Fatal(h.actions)
	}
	h.feed(90_000, 10)
	if len(h.actions) != 2 || h.actions[1].Cause.RootMID != "90000" {
		t.Fatal(h.actions)
	}
}

func TestManagedQuotaReview(t *testing.T) {
	d := fridge()
	d.Guard.Rate = 1
	d.Nodes[0].Window.EnterFor, d.Nodes[0].Window.ExitFor = 0, 0
	p := compileTest(t, d)
	base := Simulation{
		Start: wall(0), End: wall(999), Budget: Budget{At: wall(0)},
		Samples: []Sample{{Arrival: wall(0), Envelope: pointAt("input", 0, 0, decimal(9))}},
	}
	result := runSimulation(t, p, base)
	if len(actionPaths(result)) > 0 || len(result.Pending) != 1 || result.Pending[0].Kind != "QUOTA" {
		t.Fatal(result)
	}
	base.End = wall(1_000)
	result = runSimulation(t, p, base)
	if len(actionPaths(result)) != 1 || actionPaths(result)[0] != "raise" {
		t.Fatal(result)
	}
	base.Samples = append(base.Samples, Sample{Arrival: wall(500), Envelope: pointAt("new", 500, 500, decimal(3))})
	result = runSimulation(t, p, base)
	if len(actionPaths(result)) != 1 || actionPaths(result)[0] != "clear" {
		t.Fatal(result)
	}
	if reasons := records(result.Trace, "QUOTA"); len(reasons) != 2 || reasons[1].State != "CANCELED" {
		t.Fatal(reasons)
	}
	if params := records(result.Trace, "PARAMETER"); len(params) != 2 || params[0].State != "DEFAULT" {
		t.Fatal(params)
	}
}
