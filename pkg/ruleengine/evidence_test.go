package ruleengine

import (
	"fmt"
	"math"
	"testing"
	"time"
)

func TestAggregateClosedWindows(t *testing.T) {
	w := Window{Kind: Hold, Enter: "obs.temp >= 8.0", Exit: "obs.temp < 5.0", OnExit: "clear"}
	p := operatorPlan(t, w, Aggregate, false)
	h := host(t, p)
	h.lifecycle(Activate)
	report := func(end, count int64, temp float64, correction bool) Decision {
		e := pointAt(fmt.Sprint(end), end, end+5_000, decimal(temp))
		e.Source = Aggregate
		e.WindowStart, e.WindowEnd = wall(end-600_000), wall(end)
		e.Quality, e.SampleCount, e.Correction = "OK", count, correction
		return h.obs(e)
	}
	if d := report(600_000, 4, 9, false); !reason(d, "INCOMPLETE_AGGREGATE") || len(d.Actions) != 0 {
		t.Fatal(d)
	}
	if d := report(600_000, 6, 9, true); !reason(d, "RECOMPUTE_ONLY") || d.Changed {
		t.Fatal(d)
	}
	if d := report(900_000, 5, 9, false); !d.Next.Active || len(d.Actions) != 1 {
		t.Fatal(d)
	}
	if d := report(900_000, 6, 3, false); !reason(d, "RECOMPUTE_ONLY") || d.Changed {
		t.Fatal(d)
	}
	if d := report(1_200_000, 4, 3, false); !d.Next.Active || len(d.Actions) != 0 {
		t.Fatal(d)
	}
	if d := report(1_500_000, 5, 3, false); d.Next.Active || !d.Recovery {
		t.Fatal(d)
	}
	def := p.Definition()
	def.Nodes = []Node{notifyNode("hot")}
	p = compileTest(t, def)
	e := pointAt("one", 600_000, 601_000, decimal(9))
	e.Source, e.WindowStart, e.WindowEnd, e.Quality, e.SampleCount = Aggregate, wall(0), wall(600_000), "OK", 5
	got := stepOnce(t, p, e, Frame{})
	if got.Changed || len(got.Actions) != 1 {
		t.Fatal(got)
	}
	e.Correction = true
	got = stepOnce(t, p, e, Frame{})
	if !reason(got, "RECOMPUTE_ONLY") || len(got.Actions) > 0 {
		t.Fatal(got)
	}
}

func TestSecurityEvidence(t *testing.T) {
	p := operatorPlan(t, Window{Kind: SecurityWindow, OnExit: "clear"}, Security, true)
	h := host(t, p)
	h.lifecycle(Activate)
	sample := func(start, value int64, complete bool) Decision {
		end := (start + 1) * 60_000
		e := pointAt(fmt.Sprint(start), end, end+10, Value{})
		e.Source, e.SecurityKind = Security, "AUTH_FAILURE"
		e.Complete, e.Value = complete, value
		e.WindowStart, e.WindowEnd = wall(start*60_000), wall(end)
		return h.obs(e)
	}
	sample(0, 50, true)
	if h.state.Count != 1 {
		t.Fatal(h.state)
	}
	if d := sample(0, 70, true); !reason(d, "STALE_BUCKET") || d.Changed {
		t.Fatal(d)
	}
	sample(2, 55, true)
	if d := sample(3, 50, true); d.Next.Count != 2 || !d.Next.Active || len(d.Actions) != 1 {
		t.Fatal(d)
	}
	sample(4, 24, true)
	sample(5, 24, true)
	if d := sample(6, 0, false); !reason(d, "INCOMPLETE_BUCKET") || !h.state.Active {
		t.Fatal(d)
	}
	sample(7, 0, true)
	sample(8, 24, true)
	if d := sample(9, 24, true); d.Next.Active || !d.Recovery || d.Next.Count != 3 || len(d.Actions) != 1 {
		t.Fatal(d)
	}
}

func TestSecurityThresholds(t *testing.T) {
	for _, tt := range []struct {
		kind             string
		width            time.Duration
		value, limit     int64
		active, resolved bool
		want             Truth
	}{
		{"CONNECTION_FLAP", time.Minute, 20, 0, false, false, True},
		{"CONNECTION_FLAP", time.Minute, 10, 0, true, false, False},
		{"CONNECTION_FLAP", time.Minute, 9, 0, true, false, True},
		{"AUTH_FAILURE", time.Second, 55, 0, false, false, Unknown},
		{"QUOTA_NEAR_LIMIT", 5 * time.Minute, 9, 10, false, false, True},
		{"QUOTA_NEAR_LIMIT", 5 * time.Minute, 8, 10, true, false, True},
		{"QUOTA_NEAR_LIMIT", 5 * time.Minute, 9, 11, false, false, False},
		{"QUOTA_NEAR_LIMIT", 5 * time.Minute, math.MaxInt64, math.MaxInt64, false, false, True},
		{"QUOTA_NEAR_LIMIT", 5 * time.Minute, 0, math.MaxInt64, true, false, True},
		{"QUOTA_NEAR_LIMIT", 5 * time.Minute, 0, 0, true, false, Unknown},
		{"CERT_EXPIRING", time.Hour, -60, 0, false, false, True},
		{"CERT_EXPIRING", time.Hour, 31 * 86400, 0, false, false, False},
		{"CERT_EXPIRING", time.Hour, 0, 0, true, true, True},
		{"CERT_EXPIRING", time.Hour, 0, 0, false, true, False},
		{"INVALID", time.Minute, 0, 0, false, false, Unknown},
	} {
		e := Envelope{
			WindowStart: wall(0), WindowEnd: wall(0).Add(tt.width), ReceiveTime: wall(86400_000),
			SecurityKind: tt.kind, Complete: true, Value: tt.value, Limit: tt.limit, Resolved: tt.resolved,
		}
		got, _ := securityThreshold(e, tt.active)
		if got != tt.want {
			t.Errorf("%+v got %s", tt, got)
		}
	}
}
