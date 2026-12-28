package ruleengine

import (
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestSourceConstraints(t *testing.T) {
	d := Definition{FormatVersion: 1, EntryID: "stop", Nodes: []Node{{ID: "stop", Version: 1, Stop: &Stop{}}}}
	for _, tr := range []Trigger{
		{Kind: Event, EventID: "first", Fields: []string{"first"}},
		{Kind: Event, EventID: "first", Fields: []string{"other", "other"}},
		{Kind: Event, EventID: "bad..path"},
		{Kind: Property, Fields: []string{"bad field"}},
		{Kind: Command, Method: "start"},
		{Kind: Command, Method: "start", States: []string{"PENDING"}},
		{Kind: Command, Method: "start", States: []string{"SUCCEEDED", "SUCCEEDED"}},
		{Kind: Alarm, PolicyID: "policy"},
		{Kind: Alarm, PolicyID: "policy", States: []string{"RAISE"}},
		{Kind: Alarm, PolicyID: "policy", States: []string{"CLOSED", "CLOSED"}},
		{Kind: Security, SecurityKind: "UNVERIFIED"},
		{Kind: Cron, Cron: CronSpec{Expression: "*/5 * * * *", TimeZone: "UTC", MisfirePolicy: "REPLAY"}},
		{
			Kind: Aggregate, Cron: CronSpec{Expression: "*/5 * * * *", TimeZone: "UTC"},
			Aggregate: AggregateSpec{PropertyID: "temp", Function: "AVG", Width: 1001 * time.Millisecond, MinSamples: 1},
		},
		{Kind: Raw, Historical: true, Topic: "allowed"},
	} {
		d.Trigger = tr
		assertDiagnostic(t, d, "INVALID_TRIGGER", Schema{}, Capabilities{Managed: true, Historical: true})
	}
	d.Trigger = Trigger{Kind: Security, SecurityKind: "AUTH_FAILURE"}
	assertDiagnostic(t, d, "INVALID_TRIGGER", Schema{}, Capabilities{})
	d.Trigger = Trigger{Kind: Property, Historical: true, Fields: []string{"x"}}
	assertDiagnostic(t, d, "INVALID_TRIGGER", Schema{}, Capabilities{})
	d.Trigger = Trigger{Kind: Cron, Cron: CronSpec{Expression: "*/5 * * * *", TimeZone: "UTC", MisfirePolicy: "LATEST"}}
	compileTest(t, d)
}

func TestSourceMetadataRead(t *testing.T) {
	for _, tc := range []struct {
		trigger     Trigger
		path, value string
	}{
		{Trigger{Kind: Event, EventID: "first", Fields: []string{"second"}}, "$event", "second"},
		{Trigger{Kind: Status}, "$state", "ONLINE"},
		{Trigger{Kind: Alarm, PolicyID: "policy", States: []string{"RESUMED", "HANDLING"}}, "$state", "RESUMED"},
		{Trigger{Kind: Command, Method: "on", States: []string{"TIMEOUT"}}, "$state", "TIMEOUT"},
	} {
		send := notifyNode("send")
		send.Action.Inputs = []Assignment{{Key: "stat", Type: Text, Expression: "obs.metadata"}}
		d := Definition{
			FormatVersion: 1, Trigger: tc.trigger, EntryID: "send", Nodes: []Node{send},
			Reads: []Read{{Kind: Point, Type: Text, Alias: "metadata", Path: tc.path}},
		}
		p := compileTest(t, d)
		e := Envelope{
			Source: tc.trigger.Kind, PolicyID: tc.trigger.PolicyID, EventTime: wall(100), ReceiveTime: wall(120),
			State: tc.value, EventID: tc.value, Epoch: 1, MID: "m", Method: tc.trigger.Method,
			Revision: 1, TerminalRevision: 1, DeliveryUnconfirmed: new(false),
		}
		output := stepOnce(t, p, e, Frame{})
		if len(output.Actions) != 1 || output.Actions[0].Inputs["stat"].Text != tc.value {
			t.Fatal(tc, output)
		}
		d.Reads[0].Type = Double
		assertDiagnostic(t, d, "INCOMPATIBLE_PROJECTION", Schema{}, Capabilities{})
	}
}

func TestCanonicalPermissionsAndRanges(t *testing.T) {
	d := fridge()
	d.Guard.Calendar = Calendar{TimeZone: "UTC", Intervals: []Interval{
		{Day: time.Monday, Start: 120, End: 300},
		{Day: time.Monday, Start: 60, End: 70},
		{Day: time.Saturday, Start: 90, End: 212},
	}}
	off, on := boolean(false), boolean(true)
	a, b := Value{Type: Text, Text: "a"}, Value{Type: Text, Text: "b"}
	d.Parameters = append(d.Parameters,
		Parameter{Key: "switch", Type: Bool, Min: &off, Max: &on, Choices: []Value{on, off}},
		Parameter{Key: "code", Type: Text, Min: &a, Max: &b, Choices: []Value{b, a}},
	)
	p := compileTest(t, d)
	slices.Reverse(d.Guard.Calendar.Intervals)
	for i := range d.Parameters {
		slices.Reverse(d.Parameters[i].Choices)
	}
	if compileTest(t, d).Digest() != p.Digest() {
		t.Fatal("order dependent calendar")
	}
	d.Parameters[2].Min = &on
	d.Parameters[2].Max = &off
	assertDiagnostic(t, d, "INVALID_PARAMETER", Schema{}, Capabilities{})
	d.Parameters[2].Min = &off
	d.Parameters[2].Max = &on
	d.Parameters[2].Choices = []Value{on, on}
	assertDiagnostic(t, d, "INVALID_PARAMETER", Schema{}, Capabilities{})
	d.Parameters[2].Min = &a
	assertDiagnostic(t, d, "INVALID_PARAMETER", Schema{}, Capabilities{})
}

func TestIndependentSecurityRecovery(t *testing.T) {
	p := operatorPlan(t, Window{Kind: SecurityWindow, OnExit: "clear"}, Security, true)
	h := host(t, p)
	h.state.PossiblyActive = true
	for i := range int64(3) {
		end := (i + 1) * 60_000
		e := pointAt(strconv.FormatInt(i, 10), end, end+1, Value{})
		e.Source, e.SecurityKind = Security, "AUTH_FAILURE"
		e.Complete, e.WindowStart, e.WindowEnd = true, wall(end-60_000), wall(end)
		d := h.obs(e)
		if i < 2 && len(d.Actions) != 0 {
			t.Fatal(d)
		}
		if i == 2 && (!d.Recovery || d.Next.Active || d.Next.PossiblyActive || len(d.Actions) != 1) {
			t.Fatal(d)
		}
	}
}
