package ruleengine

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/linxin2429/Starling/pkg/cronexpr"
)

func fridge() Definition {
	return Definition{
		FormatVersion: 1, Trigger: Trigger{Kind: Property, Fields: []string{"temperature"}, Primary: "temperature"},
		Parameters: []Parameter{
			{Key: "high", Type: Double, Unit: "℃", Default: new(decimal(8))},
			{Key: "low", Type: Double, Unit: "℃", Default: new(decimal(5))},
		},
		Reads:   []Read{{Alias: "temp", Kind: Point, Path: "temperature", Type: Double, Unit: "℃"}},
		EntryID: "hot",
		Nodes: []Node{
			{ID: "hot", Version: 1, Window: &Window{
				Kind: Hold, Lateness: new(time.Duration(0)),
				Enter: "obs.temp >= params.high", Exit: "obs.temp <= params.low",
				EnterFor: 300 * time.Second, ExitFor: 60 * time.Second, MaxGap: 90 * time.Second,
				OnEnter: "raise", OnExit: "clear",
			}},
			{ID: "raise", Version: 1, Action: &Action{Kind: ManagedSignal, Signal: "RAISE"}},
			{ID: "clear", Version: 1, Action: &Action{Kind: ManagedSignal, Signal: "CLEAR"}},
		},
		Guard: Guard{Rate: 100},
	}
}

func compileTest(t *testing.T, d Definition) *Plan {
	t.Helper()
	p, ds := Compile(t.Context(), d, Schema{}, Capabilities{Managed: true})
	if p == nil || len(ds) > 0 {
		t.Fatalf("compile: %+v", ds)
	}
	return p
}

func assertDiagnostic(t *testing.T, d Definition, want string, schema Schema, caps Capabilities) {
	t.Helper()
	p, ds := Compile(t.Context(), d, schema, caps)
	if p != nil || !slices.ContainsFunc(ds, func(x Diagnostic) bool { return x.Reason == want }) {
		t.Fatalf("got %+v want %s", ds, want)
	}
}

func TestCompileImmutable(t *testing.T) {
	d := fridge()
	p := compileTest(t, d)
	initial := p.Digest()
	if p.Cost().Actions != 1 || p.Cost().Width != 1 || p.Cost().Nodes != 3 || p.Cost().Edges != 2 {
		t.Fatal(p.Cost())
	}
	copyDef := p.Definition()
	copyDef.Nodes[0].ID = "ignored"
	d.Parameters[0].Default.Double = 32
	d.Nodes[0].Window.Enter = "ignored"
	scan := p.Canonical()
	scan[0] ^= 1
	if p.Digest() != initial || bytes.Equal(scan, p.Canonical()) || compileTest(t, p.Definition()).Digest() != initial {
		t.Fatal("compiler leaked caller state")
	}
	reversed := fridge()
	slices.Reverse(reversed.Nodes)
	slices.Reverse(reversed.Parameters)
	if compileTest(t, reversed).Digest() != initial {
		t.Fatal("unordered node list changed digest")
	}
	reversed.Nodes[2].Window.Lateness = nil
	if compileTest(t, reversed).Digest() == initial {
		t.Fatal("absence must differ from explicit zero")
	}
	x := fridge()
	x.Parameters[0].Default = new(decimal(math.Copysign(0, -1)))
	a := compileTest(t, x).Digest()
	x.Parameters[0].Default = new(decimal(0))
	if compileTest(t, x).Digest() != a {
		t.Fatal("signed zero not normalized")
	}
	data, err := json.Marshal(p.Definition())
	if err != nil {
		t.Fatal(err)
	}
	var got Definition
	if err = json.Unmarshal(data, &got); err != nil || !reflect.DeepEqual(got, p.Definition()) {
		t.Fatal(err)
	}
	cost, err := json.Marshal(p.Cost())
	var c Cost
	if err != nil || json.Unmarshal(cost, &c) != nil || c != p.Cost() {
		t.Fatal(c, err)
	}
	if json.Unmarshal([]byte("{\"format_version\":7}"), &got) == nil {
		t.Fatal("unknown field")
	}
	if _, err = json.Marshal(fridgeWithDuration(time.Nanosecond)); err == nil {
		t.Fatal("truncated duration")
	}
	if err = decodeDuration([]byte("-1"), new(time.Duration)); err == nil {
		t.Fatal("negative duration")
	}
}

func fridgeWithDuration(d time.Duration) Definition {
	x := fridge()
	x.Nodes[0].Window.EnterFor = d
	return x
}

func TestBind(t *testing.T) {
	p := compileTest(t, fridge())
	base, ds := p.Bind(nil, nil)
	if len(ds) > 0 || base.Values["high"] != decimal(8) || base.Sources["low"] != "DEFAULT" {
		t.Fatal(base, ds)
	}
	product := map[string]Value{"high": decimal(9), "low": decimal(3)}
	device := map[string]Value{"high": decimal(6)}
	params, ds := p.Bind(product, device)
	if len(ds) > 0 || params.Values["high"] != decimal(6) || params.Values["low"] != decimal(3) ||
		params.Sources["high"] != "DEVICE" || params.Sources["low"] != "PRODUCT" {
		t.Fatal(params, ds)
	}
	if p.StateDigest(params) == p.StateDigest(base) {
		t.Fatal("changed device parameters kept state")
	}
	for _, bad := range []map[string]Value{
		{"high": decimal(3)},
		{"high": decimal(2)},
		{"high": integer(8)},
		{"high": decimal(math.NaN())},
		{"unknown": decimal(8)},
	} {
		if _, d := p.Bind(product, bad); len(d) == 0 {
			t.Fatal("accepted", bad)
		}
	}
	d := fridge()
	d.Parameters = append(d.Parameters, Parameter{Key: "flag", Type: Bool, Required: true},
		Parameter{Key: "number", Type: Int, Min: new(integer(0)), Max: new(integer(3)), Choices: []Value{integer(0), integer(3)}})
	plan := compileTest(t, d)
	if _, d := plan.Bind(nil, nil); len(d) == 0 {
		t.Fatal("missing required")
	}
	pars, ds := plan.Bind(nil, map[string]Value{"flag": boolean(false), "number": integer(0)})
	if len(ds) > 0 || pars.Values["flag"] != boolean(false) || pars.Values["number"] != integer(0) {
		t.Fatal(pars, ds)
	}
	if _, d := plan.Bind(nil, map[string]Value{"flag": boolean(false), "number": integer(2)}); len(d) == 0 {
		t.Fatal("bad enum")
	}
}

func TestCompileGuards(t *testing.T) {
	managed := Capabilities{Managed: true}
	cases := map[string]func(*Definition){
		"bad_version":          func(d *Definition) { d.FormatVersion = 2 },
		"bad_component":        func(d *Definition) { d.Nodes[0].Version = 2 },
		"bad_component_id":     func(d *Definition) { d.Nodes[0].ID = "_" },
		"duplicate_node":       func(d *Definition) { d.Nodes[1].ID = "clear" },
		"duplicate_parameters": func(d *Definition) { d.Parameters[1].Key = "high" },
		"duplicate_reads":      func(d *Definition) { d.Reads = append(d.Reads, d.Reads[0]) },
		"duplicate_trigger":    func(d *Definition) { d.Trigger.Fields = append(d.Trigger.Fields, "temperature") },
		"no_entry":             func(d *Definition) { d.EntryID = "unknown" },
		"unknown_target":       func(d *Definition) { d.Nodes[0].Window.OnExit = "wrong" },
		"cycle":                func(d *Definition) { d.Nodes[1].Action.Next = "hot" },
		"unreachable":          func(d *Definition) { d.Nodes[0].Window.OnEnter = "clear" },
		"unknown_node":         func(d *Definition) { d.Nodes[1].Action = nil },
		"conflict_node":        func(d *Definition) { d.Nodes[1].Stop = &Stop{} },
		"future_action":        func(d *Definition) { d.Nodes[1].Action.Kind = "SHADOW" },
		"bad_calendar": func(d *Definition) {
			d.Guard.Calendar = Calendar{TimeZone: "Local", Intervals: []Interval{{Start: 1, End: 10}}}
		},
		"bad_slot":      func(d *Definition) { d.Nodes[0].Window.Enter = "obs.volts > 1" },
		"bad_type":      func(d *Definition) { d.Nodes[0].Window.Enter = "true+true" },
		"bad_parameter": func(d *Definition) { d.Parameters[0].Default = new(boolean(false)) },
		"bad_cooldown":  func(d *Definition) { d.Guard.Cooldown = 8 * 24 * time.Hour },
		"bad_wait":      func(d *Definition) { d.Nodes[0].Window.MaxGap = 0 },
		"bad_repeat":    func(d *Definition) { d.Nodes[0].Window.RepeatAfter = time.Second },
		"bad_lateness":  func(d *Definition) { d.Nodes[0].Window.Lateness = new(61 * time.Second) },
		"cross_window": func(d *Definition) {
			d.Reads[0].Kind = Latest
			d.Reads[0].DeviceID = "id"
			d.Reads[0].MaxAge = time.Second
		},
		"bad_window":      func(d *Definition) { d.Nodes[0].Window.Kind = "UNSUPPORTED" },
		"bad_projections": func(d *Definition) { d.Nodes[0].Window.LastReads = []string{"unknown"} },
		"no_primary":      func(d *Definition) { d.Trigger.Primary = "" },
		"oversize":        func(d *Definition) { d.Nodes[0].Window.Enter = strings.Repeat("x", 2100) },
		"oversize_text": func(d *Definition) {
			d.Reads[0].Unit = strings.Repeat("x", 65537)
			d.Parameters[0].Unit = d.Reads[0].Unit
			d.Parameters[1].Unit = d.Reads[0].Unit
		},
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			d := fridge()
			edit(&d)
			if p, ds := Compile(t.Context(), d, Schema{}, managed); p != nil || len(ds) == 0 {
				t.Fatalf("accepted %s", name)
			}
		})
	}
	assertDiagnostic(t, fridge(), "ACTION_FORBIDDEN", Schema{}, Capabilities{})
	assertDiagnostic(t, fridge(), "INCOMPATIBLE_PROJECTION", Schema{Fields: map[string]Field{"temperature": {Type: Double, Unit: "℉"}}}, managed)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if p, ds := Compile(ctx, fridge(), Schema{}, managed); p != nil || ds[0].Reason != "CANCELED" {
		t.Fatal(ds)
	}
	ds := make([]Diagnostic, 70)
	for i := range ds {
		ds[i].NodeID = fmt.Sprintf("n%02d", 69-i)
	}
	if x := sortedDiagnostics(ds); len(x) != 50 || x[0].NodeID != "n00" || !x[49].Truncated {
		t.Fatal(x)
	}
}

func TestCalendarAndAdmission(t *testing.T) {
	c, ok := makeCalendar(Calendar{TimeZone: "UTC", Intervals: []Interval{{Day: time.Sunday, Start: 23 * 60, End: 60}}})
	zero := time.Date(2026, 12, 27, 23, 0, 0, 0, time.UTC)
	if !ok || c.open(zero.Add(-1)) || !c.open(zero) || !c.open(zero.Add(119*time.Minute)) || c.open(zero.Add(2*time.Hour)) {
		t.Fatal("cross-day calendar")
	}
	if !c.end(zero, zero.Add(3*time.Hour)).Equal(zero.Add(2 * time.Hour)) {
		t.Fatal("missing boundary")
	}
	dst, ok := makeCalendar(Calendar{TimeZone: "America/New_York", TZDBVersion: cronexpr.Version, Intervals: []Interval{{Day: time.Sunday, Start: 60, End: 120}}})
	at := time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC)
	if !ok || !dst.open(at) || !dst.open(at.Add(time.Hour)) || dst.open(at.Add(90*time.Minute)) {
		t.Fatal("folded local hour")
	}
	def := fridge()
	def.Guard = Guard{Rate: 1, Cooldown: 500 * time.Millisecond}
	p := compileTest(t, def)
	b, last, reason := p.Admit(zero, Budget{}, time.Time{}, false)
	if reason != "" || b.NanoTokens != 0 || !last.Equal(zero) {
		t.Fatal(b, last, reason)
	}
	for _, tc := range []struct {
		wait     time.Duration
		recovery bool
		want     string
	}{
		{time.Second / 4, false, "COOLDOWN"},
		{time.Second / 2, false, "RATE_LIMITED"},
		{-time.Minute, false, "COOLDOWN"},
		{time.Second / 4, true, ""},
		{time.Second, false, ""},
	} {
		newB, newLast, got := p.Admit(zero.Add(tc.wait), b, last, tc.recovery)
		if got != tc.want || tc.recovery && (newB != b || newLast != last) {
			t.Fatal(tc, newB, newLast, got)
		}
	}
}

func TestAggregateTriggerJSON(t *testing.T) {
	spec := AggregateSpec{PropertyID: "temperature", Function: "AVG", Width: 10 * time.Minute, MinSamples: 5}
	for _, trigger := range []Trigger{{Kind: Cron}, {Kind: Aggregate, Aggregate: spec}} {
		data, err := json.Marshal(trigger, json.FormatNilSliceAsNull(true))
		if err != nil {
			t.Fatal(err)
		}
		var cloned Trigger
		if json.Unmarshal(data, &cloned) != nil || !reflect.DeepEqual(trigger, cloned) {
			t.Fatalf("bad trigger %s", data)
		}
	}
	data, err := json.Marshal(spec)
	if err != nil || !bytes.Contains(data, []byte(`"Width":600000`)) {
		t.Fatal(string(data), err)
	}
	if json.Unmarshal([]byte(`{"Width":-1}`), &spec) == nil || spec.Width != 10*time.Minute {
		t.Fatal("invalid aggregate accepted")
	}
}
