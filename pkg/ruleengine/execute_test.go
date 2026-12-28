package ruleengine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func notifyNode(id string) Node {
	return Node{ID: id, Version: 1, Action: &Action{Kind: Notify, Target: id, Revision: 1}}
}

func branches(mode string) Definition {
	return Definition{
		FormatVersion: 1, Trigger: Trigger{Kind: Property, Fields: []string{"temperature"}},
		Reads:   []Read{{Alias: "t", Kind: Point, Path: "temperature", Type: Double, Unit: "℃"}},
		EntryID: "choose", Nodes: []Node{
			{ID: "choose", Version: 1, Branch: &Branch{Mode: mode, Cases: []Case{
				{ID: "hot", When: "obs.t > 90.0", Next: "a"},
				{ID: "warm", When: "obs.t > 80.0", Next: "b"},
			}, Otherwise: "cold"}},
			notifyNode("a"), notifyNode("b"), notifyNode("cold"),
		},
	}
}

func stepOnce(t *testing.T, p *Plan, e Envelope, f Frame) Decision {
	t.Helper()
	d, err := p.Step(t.Context(), f, Snapshot{}, Stimulus{Kind: Observe, Now: e.ReceiveTime, Envelope: e})
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func paths(d Decision) []string {
	out := make([]string, 0, len(d.Actions))
	for i := range d.Actions {
		out = append(out, d.Actions[i].Path)
	}
	return out
}

func TestOrderedBranches(t *testing.T) {
	for _, mode := range []string{"FIRST", "ALL"} {
		t.Run(mode, func(t *testing.T) {
			d := branches(mode)
			p := compileTest(t, d)
			hot := pointAt("in", 0, 0, decimal(95))
			got := stepOnce(t, p, hot, Frame{})
			want := []string{"choose/hot/a"}
			if mode == "ALL" {
				want = append(want, "choose/warm/b")
			}
			if !slices.Equal(paths(got), want) || got.Outcome != "PENDING" || got.Next.Revision != 0 {
				t.Fatal(got)
			}
			if got = stepOnce(t, p, pointAt("low", 0, 0, decimal(65)), Frame{}); !slices.Equal(paths(got), []string{"cold"}) {
				t.Fatal(paths(got))
			}
			if got = stepOnce(t, p, pointAt("bad", 0, 0, integer(95)), Frame{}); len(got.Actions) > 0 || got.Trace[0].Truth != Invalid {
				t.Fatal(got)
			}
			delete(hot.Fields, "temperature")
			if got = stepOnce(t, p, hot, Frame{}); len(got.Trace) != 0 || got.Required {
				t.Fatal(got)
			}
			d.Trigger.Fields = []string{"humidity"}
			p = compileTest(t, d)
			hot.Fields["humidity"] = Reading{Value: boolean(false), Eligible: true, ModelVersion: 1, SampleTime: wall(0)}
			got = stepOnce(t, p, hot, Frame{})
			if len(got.Actions) > 0 || got.Trace[0].Truth != Unknown || got.Outcome != "UNKNOWN" {
				t.Fatal(got)
			}
		})
	}
}

func pairGraph(mode string) Definition {
	a, b, last, failed := notifyNode("left"), notifyNode("right"), notifyNode("final"), notifyNode("failed")
	a.Action.Next = "join"
	b.Action.Next = "join"
	b.Action.Completion = "SUCCEEDED"
	last.Action.Inputs = []Assignment{
		{Key: "left_value", Type: Int, Expression: "branch.alpha.number"},
		{Key: "status", Type: Text, Expression: "branch.beta.status"},
		{Key: "present", Type: Bool, Expression: "branch.alpha.present"},
	}
	if mode == "EACH" {
		last.Action.Inputs = last.Action.Inputs[1:]
	}
	return Definition{FormatVersion: 1, Trigger: Trigger{Kind: Manual}, EntryID: "fan", Nodes: []Node{
		{ID: "fan", Version: 1, Fork: &Fork{JoinID: "join", Paths: []Case{{ID: "alpha", Next: "project"}, {ID: "beta", Next: "right"}}}},
		{ID: "project", Version: 1, Map: &Mapping{Next: "left", Outputs: []Assignment{{Key: "number", Type: Int, Literal: new(integer(9))}}}},
		a, b,
		{ID: "join", Version: 1, Join: &Join{SourceID: "fan", Mode: mode, Timeout: 10 * time.Second, Next: "final", OnFailure: "failed"}},
		last, failed,
	}}
}

func manual() Envelope {
	return Envelope{Source: Manual, MID: "root", EventTime: wall(0), ReceiveTime: wall(0)}
}

func resume(t *testing.T, p *Plan, c *Cursor, path, status string, ms, rev int64) Decision {
	t.Helper()
	data, err := c.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	var reload Cursor
	if err = reload.UnmarshalBinary(data); err != nil {
		t.Fatal(err)
	}
	d, err := p.Resume(t.Context(), reload, Receipt{Path: path, Time: wall(ms), Status: status, Revision: rev})
	if err != nil {
		t.Fatal(err)
	}
	again, err := reload.MarshalBinary()
	if err != nil || !bytes.Equal(data, again) {
		t.Fatal("mutated prior cursor")
	}
	return d
}

func TestNotificationReceiptAfterSendExpiry(t *testing.T) {
	d := pairGraph("ALL_SUCCESS")
	d.Nodes[3].Action.Timeout = time.Minute
	d.Nodes[4].Join.Timeout = 3 * time.Minute
	p := compileTest(t, d)
	start := stepOnce(t, p, manual(), Frame{})
	const left, right = "fan/alpha/left", "fan/beta/right"
	if len(start.Actions) != 2 || start.Actions[1].Path != right ||
		!start.Actions[1].Deadline.Equal(wall(180_000)) || !start.Cursor.NextTimeout().Equal(wall(180_000)) {
		t.Fatal(start)
	}
	accepted := resume(t, p, start.Cursor, right, "ACCEPTED", 10_000, 1)
	waiting := resume(t, p, accepted.Cursor, left, "ACCEPTED", 11_000, 1)
	// 发送时限已过，已受理通知此时才送达；在分支截止前仍可放行后继。
	delivered := resume(t, p, waiting.Cursor, right, "SUCCEEDED", 120_000, 2)
	if !slices.Equal(paths(delivered), []string{"final"}) {
		t.Fatal(delivered)
	}
	late := resume(t, p, waiting.Cursor, right, "SUCCEEDED", 180_001, 2)
	if len(late.Actions) != 0 || late.Cursor != nil || late.Outcome != "UNKNOWN" {
		t.Fatal(late)
	}
	in := sampleManual(121_000)
	in.Receipts = []Fixture{
		receiptAt(right, "ACCEPTED", 10_000, 1),
		receiptAt(left, "ACCEPTED", 11_000, 1),
		receiptAt(right, "SUCCEEDED", 120_000, 2),
	}
	if result := runSimulation(t, p, in); !slices.Equal(actionPaths(result), []string{left, right, "final"}) {
		t.Fatal(result)
	}
}

func TestNotificationTTLBounds(t *testing.T) {
	n := notifyNode("notify")
	n.Action.Next = "pause"
	d := Definition{FormatVersion: 1, EntryID: n.ID, Trigger: Trigger{Kind: Manual}, Nodes: []Node{
		n, {ID: "pause", Version: 1, Action: &Action{Kind: Delay, Delay: time.Second}},
	}}
	for _, ttl := range []time.Duration{time.Minute - time.Millisecond, maxLifetime + time.Millisecond} {
		n.Action.Timeout = ttl
		assertDiagnostic(t, d, "INVALID_NOTIFICATION_TTL", Schema{}, Capabilities{})
	}
	for _, ttl := range []time.Duration{0, time.Minute, time.Hour, maxLifetime} {
		n.Action.Timeout = ttl
		p := compileTest(t, d)
		start := stepOnce(t, p, manual(), Frame{})
		if p.Cost().Duration != time.Second || !start.Cursor.NextTimeout().Equal(wall(maxLifetime.Milliseconds())) {
			t.Fatal(ttl, p.Cost(), start)
		}
	}
}

func TestNotificationDeadlineComparison(t *testing.T) {
	plan := func(ttl time.Duration) *Plan {
		n := notifyNode("deliver")
		n.Action.Timeout = ttl
		d := Definition{FormatVersion: 1, EntryID: n.ID, Trigger: Trigger{Kind: Manual}, Nodes: []Node{n}}
		return compileTest(t, d)
	}
	in := sampleManual(1_000)
	before := plan(0)
	for _, tc := range []struct {
		ttl     time.Duration
		changed bool
	}{{time.Hour, false}, {time.Minute, true}} {
		a, b, err := Compare(t.Context(), before, plan(tc.ttl), in)
		if err != nil || (a.FirstDifference > 0) != tc.changed || a.FirstDifference != b.FirstDifference {
			t.Fatal(a, b, err)
		}
	}
	short := wall(10_000)
	if got := (Action{Kind: Notify}).NotificationDeadline(wall(0), short); !got.Equal(short) {
		t.Fatal(got)
	}
	long := wall(maxLifetime.Milliseconds())
	if got := (Action{Kind: Sink, Timeout: time.Minute}).NotificationDeadline(wall(0), long); !got.Equal(long) {
		t.Fatal(got)
	}
}

func TestBarrierResumeOrder(t *testing.T) {
	p := compileTest(t, pairGraph("ALL_SUCCESS"))
	start := stepOnce(t, p, manual(), Frame{})
	if !slices.Equal(paths(start), []string{"fan/alpha/left", "fan/beta/right"}) ||
		!start.Cursor.NextTimeout().Equal(wall(10_000)) {
		t.Fatal(paths(start))
	}
	a, b := start.Actions[0].Path, start.Actions[1].Path
	accepted := resume(t, p, start.Cursor, b, "ACCEPTED", 1, 1)
	if !accepted.Required || accepted.Cursor.Pending[b].Revision != 1 || len(accepted.Actions) > 0 {
		t.Fatal(accepted)
	}
	dup := resume(t, p, accepted.Cursor, b, "FAILED", 2, 1)
	if dup.Required || len(dup.Actions) > 0 {
		t.Fatal(dup)
	}
	var final []Intent
	for _, order := range [][2]string{{a, b}, {b, a}} {
		first := resume(t, p, accepted.Cursor, order[0], "SUCCEEDED", 3, 2)
		if len(first.Actions) > 0 || len(first.Cursor.Pending) != 1 {
			t.Fatal(first)
		}
		second := resume(t, p, first.Cursor, order[1], "SUCCEEDED", 5, 3)
		if !slices.Equal(paths(second), []string{"final"}) || len(second.Cursor.Pending) != 1 {
			t.Fatal(second)
		}
		if final == nil {
			final = second.Actions
		} else if !reflect.DeepEqual(final, second.Actions) {
			t.Fatal("result changed by order")
		}
		v := second.Actions[0].Inputs
		if v["left_value"] != integer(9) || v["status"].Text != "SUCCEEDED" || !v["present"].Bool {
			t.Fatal(v)
		}
		late := resume(t, p, second.Cursor, a, "SUCCEEDED", 6, 3)
		if late.Required || len(late.Actions) != 0 {
			t.Fatal(late)
		}
		done := resume(t, p, late.Cursor, "final", "ACCEPTED", 7, 1)
		if done.Cursor != nil || done.Outcome != "SUCCEEDED" {
			t.Fatal(done)
		}
	}
}

func TestBarrierFailureAndTimeout(t *testing.T) {
	for _, tt := range []struct {
		mode, status, follow, outcome string
		at                            int64
	}{
		{"ALL_SUCCESS", "FAILED", "failed", "PENDING", 9_000},
		{"ALL_SUCCESS", "UNKNOWN", "", "UNKNOWN", 9_000},
		{"ALL_SUCCESS", "SUCCEEDED", "", "UNKNOWN", 10_001},
		{"EACH", "FAILED", "final", "PENDING", 9_000},
		{"EACH", "TIMEOUT", "final", "PENDING", 10_000},
	} {
		t.Run(tt.mode+tt.status, func(t *testing.T) {
			p := compileTest(t, pairGraph(tt.mode))
			d := stepOnce(t, p, manual(), Frame{})
			a, b := d.Actions[0].Path, d.Actions[1].Path
			d = resume(t, p, d.Cursor, a, "ACCEPTED", 200, 1)
			d = resume(t, p, d.Cursor, b, tt.status, tt.at, 1)
			if d.Outcome != tt.outcome || len(d.Actions) != boolCount(tt.follow != "") {
				t.Fatal(d)
			}
			if tt.follow != "" && d.Actions[0].NodeID != tt.follow {
				t.Fatal(d)
			}
		})
	}
}

func TestResumeInvalidReceipt(t *testing.T) {
	p := compileTest(t, pairGraph("ALL_SUCCESS"))
	d := stepOnce(t, p, manual(), Frame{})
	receipt := Receipt{Path: d.Actions[0].Path, Revision: 1, Time: wall(0), Status: "weird"}
	if _, err := p.Resume(t.Context(), *d.Cursor, receipt); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	c := *d.Cursor
	c.PlanDigest = [32]byte{2}
	if _, err := p.Resume(t.Context(), c, receipt); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Resume(ctx, *d.Cursor, receipt); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func scripted() Definition {
	next := notifyNode("send")
	next.Action.Inputs = []Assignment{{Key: "projected", Type: Int, Expression: "out.compute.value"}}
	return Definition{FormatVersion: 1, Trigger: Trigger{Kind: Manual}, EntryID: "compute", Nodes: []Node{
		{ID: "compute", Version: 1, Transform: &Transform{
			Script: "code", Digest: strings.Repeat("a", 64),
			Outputs: map[string]Field{"value": {Type: Int}}, Timeout: 2 * time.Second, Next: "send", OnFailure: "failure",
		}},
		next, notifyNode("failure"),
	}}
}

func TestScriptFreezeAndHop(t *testing.T) {
	p := compileTest(t, scripted())
	for _, tt := range []struct {
		status, path string
		output       Value
		hop          int
	}{
		{"SUCCEEDED", "send", integer(3), 1},
		{"SUCCEEDED", "", decimal(2), 1},
		{"SUCCEEDED", "", integer(3), 8},
		{"FAILED", "failure", Value{}, 1},
		{"UNKNOWN", "", Value{}, 1},
	} {
		t.Run(fmt.Sprint(tt.status, tt.hop, tt.output.Type), func(t *testing.T) {
			in := manual()
			in.Hop, in.RootMID, in.CausationMID = tt.hop, "init", "input"
			got := stepOnce(t, p, in, Frame{})
			if len(got.Actions) != 1 || got.Actions[0].Cause.Hop != tt.hop || got.Actions[0].Kind != Script {
				t.Fatal(got)
			}
			d, err := p.Resume(t.Context(), *got.Cursor, Receipt{
				Path: "compute", Status: tt.status, Revision: 1, Time: wall(1), Outputs: map[string]Value{"value": tt.output},
			})
			if err != nil || len(d.Actions) != boolCount(tt.path != "") {
				t.Fatal(d, err)
			}
			if tt.path != "" && (d.Actions[0].Path != tt.path || d.Actions[0].Cause.Hop != tt.hop+1) {
				t.Fatal(d)
			}
			if tt.path == "send" && d.Actions[0].Inputs["projected"] != integer(3) {
				t.Fatal(d.Actions)
			}
			if tt.hop == 8 && !reason(d, "HOP_LIMIT") {
				t.Fatal(d)
			}
		})
	}
}
