package ruleengine

import (
	"context"
	"math"
	"strings"
	"testing"
)

func decimal(v float64) Value { return Value{Type: Double, Double: v} }
func boolean(v bool) Value    { return Value{Type: Bool, Bool: v} }
func integer(v int64) Value   { return Value{Type: Int, Int: v} }

func TestScalarSemantics(t *testing.T) {
	slots := map[string]Field{
		"obs.temp":       {Type: Double, Unit: "℃"},
		"obs.fahrenheit": {Type: Double, Unit: "℉"},
		"obs.factor":     {Type: Double},
		"obs.counter":    {Type: Int},
		"params.low":     {Type: Double, Unit: "℃"},
		"obs.tag":        {Type: Text},
		"obs.failed":     {Type: Bool},
		"obs.status":     {Type: Enum, Members: []int64{1, 2, 3}},
		"obs.absent":     {Type: Double, Unit: "℃"},
		"obs.bad":        {Type: Double, Unit: "℃"},
	}
	s := scope{
		params: map[string]Value{"low": decimal(5)},
		values: map[string]Reading{
			"obs.temp":    {Value: decimal(6), Unit: "℃"},
			"obs.factor":  {Value: decimal(1.5)},
			"obs.counter": {Value: integer(1<<53 + 1)},
			"obs.tag":     {Value: Value{Type: Text, Text: "传感器"}},
			"obs.failed":  {Value: boolean(false)},
			"obs.status":  {Value: Value{Type: Enum, Int: 2}},
			"obs.bad":     {Value: boolean(true)},
		},
	}
	cases := map[string]Truth{
		"obs.temp >= params.low": True, "obs.temp < params.low": False, "obs.temp < 7": True,
		"obs.temp * obs.factor > 8.0": True, "obs.factor * obs.temp > 8.0": True,
		"obs.temp + params.low == 11.0": True, "obs.temp - params.low == 1": True,
		"obs.temp / obs.factor == 4": True, "obs.factor / 0 > 0": Invalid,
		"obs.factor * 1.7e308 > 0": Invalid, "obs.counter == 9007199254740993": True,
		"obs.counter == 9007199254740992": False, "obs.tag == '传感器'": True,
		"obs.status == 2": True, "obs.status == 1": False, "!obs.failed": True,
		"not obs.failed and obs.temp >= 6": True,
		"obs.absent <= 10 || obs.failed":   Unknown,
		"obs.failed && obs.bad >= 0.0":     False, "obs.bad >= 0.0 and obs.failed": Invalid,
		"obs.bad > obs.absent": Invalid, "obs.absent == obs.bad": Invalid,
		"obs.temp >= -2.0": True, "obs.temp >= -2": True,
	}
	for src, want := range cases {
		t.Run(src, func(t *testing.T) {
			e, _, d := checkExpression(src, slots)
			if d.Reason != "" {
				t.Fatal(d)
			}
			got := e.evaluate(t.Context(), s)
			if got.truth != want {
				t.Fatalf("got %+v want %s", got, want)
			}
		})
	}
	for _, src := range []string{
		"", strings.Repeat("(", 17) + "true" + strings.Repeat(")", 17), strings.Repeat("x", 2049), "((", "1 || 2",
		"obs.temp + obs.factor", "obs.tag + obs.tag", "obs.tag > 'a'", "obs.status == 4",
		"obs.counter > obs.factor", "obs.counter + obs.counter", "obs.temp < obs.fahrenheit", "obs.temp * params.low",
		"obs.temp / params.low", "obs.temp * 1.0 < obs.fahrenheit", "obs.temp > obs.fake",
		"obs['temp']", "len(obs.tag)", "obs.temp.String()", "true or bad()", "1..5", "obs?.temp",
		"map(1..1000, #)", "null", "true ? true : false", "{a:1}", "[].foo", "obs.temp = 3", "1;2",
		"obs.counter > 9223372036854775808", string([]byte{0xff}), "x ~ y", "obs.temp matches 'a.*'",
		"obs.status == obs.temp", "obs.temp / (1 + 2)", "-obs.counter",
	} {
		t.Run("invalid/"+src, func(t *testing.T) {
			if e, _, d := checkExpression(src, slots); e != nil || d.Reason == "" {
				t.Errorf("accepted unsupported source: %s", src)
			}
		})
	}
}

func TestFourValues(t *testing.T) {
	slots := map[string]Field{"obs.a": {Type: Bool}, "obs.b": {Type: Bool}}
	vals := []Reading{{Value: boolean(true)}, {Value: boolean(false)}, {Reason: "MISSING"}, {Value: integer(1)}}
	tables := map[string][4][4]Truth{
		"&&": {{True, False, Unknown, Invalid}, {False, False, False, False}, {Unknown, False, Unknown, Invalid}, {Invalid, Invalid, Invalid, Invalid}},
		"||": {{True, True, True, True}, {True, False, Unknown, Invalid}, {True, Unknown, Unknown, Invalid}, {Invalid, Invalid, Invalid, Invalid}},
	}
	for op, table := range tables {
		e, _, d := checkExpression("obs.a "+op+" obs.b", slots)
		if e == nil {
			t.Fatal(d)
		}
		for i, a := range vals {
			for j, b := range vals {
				s := scope{values: map[string]Reading{"obs.a": a, "obs.b": b}}
				got := e.evaluate(t.Context(), s)
				if got.truth != table[i][j] {
					t.Fatalf("%d %s %d: %+v", i, op, j, got)
				}
			}
		}
	}
	e, _, _ := checkExpression("!obs.b", slots)
	for i, want := range []Truth{False, True, Unknown, Invalid} {
		if got := e.evaluate(t.Context(), scope{values: map[string]Reading{"obs.b": vals[i]}}); got.truth != want {
			t.Fatal(got)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := e.evaluate(ctx, scope{}); got.reason != "CANCELED" {
		t.Fatal(got)
	}
}

func FuzzExpression(f *testing.F) {
	for _, s := range []string{"obs.a > 1", "obs.a / 0.0", "true && (1 > 0)", "obs['a']", "env()", strings.Repeat("(", 256), string([]byte{255}), "1e309"} {
		f.Add(s)
	}
	slots := map[string]Field{"obs.a": {Type: Double}}
	f.Fuzz(func(t *testing.T, src string) {
		e, _, d := checkExpression(src, slots)
		if d.Reason != "" {
			return
		}
		s := scope{values: map[string]Reading{"obs.a": {Value: decimal(math.MaxFloat64)}}}
		a, b := e.evaluate(t.Context(), s), e.evaluate(t.Context(), s)
		if a != b || (a.reason == "" && !a.value.Valid()) {
			t.Fatalf("unstable scalar %+v %+v", a, b)
		}
	})
}
