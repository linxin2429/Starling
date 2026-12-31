package ruleengine

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/linxin2429/Starling/pkg/testutil"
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
		{"REGISTRATION_ANOMALY", time.Minute, 5, 0, false, false, Unknown},
		{"REGISTRATION_ANOMALY", 5 * time.Minute, 4, 0, false, false, False},
		{"REGISTRATION_ANOMALY", 5 * time.Minute, 5, 0, false, false, True},
		{"REGISTRATION_ANOMALY", 5 * time.Minute, 1, 0, true, false, False},
		{"REGISTRATION_ANOMALY", 5 * time.Minute, 0, 0, true, false, True},
		{"REGISTRATION_ANOMALY", 5 * time.Minute, -1, 0, true, false, Unknown},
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

func TestSecurityOrigins(t *testing.T) {
	d := operatorPlan(t, Window{Kind: SecurityWindow, OnExit: "clear"}, Security, true).Definition()
	checked := map[string]bool{}
	for _, tc := range testutil.SecurityOrigins() {
		if checked[tc.Kind] {
			continue
		}
		checked[tc.Kind] = true
		d.Trigger.SecurityKind = tc.Kind
		p := compileTest(t, d)
		assertDiagnostic(t, d, "INVALID_TRIGGER", Schema{}, Capabilities{})
		switch tc.Kind {
		case "QUOTA_NEAR_LIMIT":
			testQuotaBuckets(t, p)
		case "CERT_EXPIRING":
			h := host(t, p)
			h.lifecycle(Activate)
			securityBucket(h, 1, 30*86400, true, false)
			securityBucket(h, 2, 31*86400, true, false)
			if len(h.actions) != 1 || !h.state.Active {
				t.Fatalf("%s 不能只凭剩余时间增加就解除", tc.Scope)
			}
			securityBucket(h, 3, 0, true, true)
			if h.state.Active || len(h.actions) != 2 {
				t.Fatalf("%s 收到解除证据后应解除", tc.Scope)
			}
		}
	}
}

func securityBucket(h *testHost, bucket, value int64, complete, resolved bool) Decision {
	h.t.Helper()
	kind := h.p.def.Trigger.SecurityKind
	width := (5 * time.Minute).Milliseconds()
	if kind == "CERT_EXPIRING" {
		width = (24 * time.Hour).Milliseconds()
	}
	end := bucket * width
	e := pointAt(fmt.Sprint(bucket), end, end+10, Value{})
	e.Source, e.SecurityKind, e.Value = Security, kind, value
	if kind == "QUOTA_NEAR_LIMIT" {
		e.Limit = 100
	}
	e.WindowStart, e.WindowEnd = wall(end-width), wall(end)
	e.Complete, e.Resolved = complete, resolved
	return h.obs(e)
}

func testQuotaBuckets(t *testing.T, p *Plan) {
	t.Helper()
	h := host(t, p)
	h.lifecycle(Activate)
	securityBucket(h, 1, 90, true, false)
	securityBucket(h, 1, 90, true, false)
	if !h.state.Active || len(h.actions) != 1 {
		t.Fatal(h.state)
	}
	d := securityBucket(h, 3, 80, true, false)
	if !d.Recovery || h.state.Active || len(h.actions) != 2 {
		t.Fatal("断档后的首个完整低值桶应解除", d)
	}
	for _, i := range []int64{3, 4} {
		if d = securityBucket(h, i, 80, true, false); len(d.Actions) != 0 {
			t.Fatal(d)
		}
	}
	h = host(t, p)
	h.lifecycle(Activate)
	securityBucket(h, 3, 80, true, false)
	d = securityBucket(h, 1, 90, true, false)
	if d.Changed || !reason(d, "STALE_BUCKET") || h.state.Active || len(h.actions) != 0 {
		t.Fatal("迟到的旧高值不应开警", d)
	}
}

func TestRegistrationRecovery(t *testing.T) {
	d := operatorPlan(t, Window{Kind: SecurityWindow, OnExit: "clear"}, Security, true).Definition()
	d.Trigger.SecurityKind = "REGISTRATION_ANOMALY"
	p := compileTest(t, d)
	for _, mode := range []string{"gap", "partial", "nonzero"} {
		t.Run(mode, func(t *testing.T) {
			h := host(t, p)
			h.lifecycle(Activate)
			securityBucket(h, 1, 5, true, false)
			securityBucket(h, 2, 0, true, false)
			switch mode {
			case "partial":
				securityBucket(h, 3, 0, false, false)
			case "nonzero":
				securityBucket(h, 3, 1, true, false)
			}
			for _, i := range []int64{4, 4, 2, 5} {
				securityBucket(h, i, 0, true, false)
				if !h.state.Active || len(h.actions) != 1 {
					t.Fatal("不足三个相邻零桶", h.state)
				}
			}
			exit := securityBucket(h, 6, 0, true, false)
			if !exit.Recovery || h.state.Active || len(h.actions) != 2 {
				t.Fatal(exit)
			}
			if old := securityBucket(h, 1, 5, true, false); old.Changed || h.state.Active {
				t.Fatal("旧样本不应重新开警", old)
			}
		})
	}
}
