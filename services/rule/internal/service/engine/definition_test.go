package engine

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

const objectID = "0194260f-3ccd-7777-aaaa-bbbbbbbbbbbb"

func wire(t testing.TB, v proto.Message, value string) {
	t.Helper()
	if err := protojson.Unmarshal([]byte(value), v); err != nil {
		t.Fatal(err)
	}
}

func TestDefinition(t *testing.T) {
	body := coldWire(t)
	d, err := ParseDefinition(body)
	if err != nil {
		t.Fatal(err)
	}
	if d.Nodes[0].Window.Lateness == nil || *d.Nodes[0].Window.Lateness != 0 || d.Nodes[0].Window.EnterFor != 5*time.Minute ||
		d.Nodes[1].Action.Signal != "RAISE" || d.Parameters[0].Default.Double != 8 || d.Guard.Rate != 100 {
		t.Fatal(d)
	}
	p, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{Managed: true})
	if p == nil || len(ds) != 0 {
		t.Fatal(ds)
	}
	var v rulev1.RuleDefinition
	wire(t, &v, string(body))
	v.Trigger.GetProperty().Fields[0] = "changed"
	v.Parameters[0].DefaultValue.Value = &rulev1.RuleValue_DoubleValue{DoubleValue: 99}
	if d.Trigger.Fields[0] != "temperature" || d.Parameters[0].Default.Double != 8 {
		t.Fatal("shared proto data")
	}
	for _, bad := range [][]byte{
		[]byte(`{"formatVersion":1,"formatVersion":1}`),
		bytes.Replace(body, []byte("trigger"), []byte("triger"), 1),
		bytes.Replace(body, []byte("300s"), []byte("0.00001s"), 1),
		bytes.Replace(body, []byte("TYPE_DOUBLE"), []byte("TYPE_UNSPECIFIED"), 1),
		bytes.Repeat([]byte{'x'}, maxDefinition+1),
	} {
		if _, err := ParseDefinition(bad); err == nil {
			t.Fatal("invalid definition accepted")
		}
	}
	v.Trigger.ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 0x01})
	if _, err := Definition(&v); !errors.Is(err, re.ErrInvalid) {
		t.Fatal(err)
	}
	v.Trigger.ProtoReflect().SetUnknown(nil)
	v.Parameters[0] = nil
	if _, err := Definition(&v); !errors.Is(err, re.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := Definition(&rulev1.RuleDefinition{EntryId: strings.Repeat("a", maxDefinition)}); !errors.Is(err, re.ErrBudget) {
		t.Fatal(err)
	}
	if _, err := Definition(nil); !errors.Is(err, re.ErrInvalid) {
		t.Fatal(err)
	}
}

func TestScalarMapping(t *testing.T) {
	for _, tt := range []struct {
		json string
		want re.Value
	}{
		{`{"intValue":"9007199254740993"}`, re.Value{Type: re.Int, Int: 9007199254740993}},
		{`{"doubleValue":0.125}`, re.Value{Type: re.Double, Double: 0.125}},
		{`{"enumValue":"2"}`, re.Value{Type: re.Enum, Int: 2}},
		{`{"boolValue":false}`, re.Value{Type: re.Bool}},
		{`{"textValue":""}`, re.Value{Type: re.Text}},
		{`{"dateTime":"1970-01-01T00:00:01.111Z"}`, re.Value{Type: re.Date, Int: 1111}},
		{`{"durationValue":"5.001s"}`, re.Value{Type: re.Duration, Int: 5001}},
		{`{"resourceValue":"sites/a"}`, re.Value{Type: re.Resource, Text: "sites/a"}},
	} {
		var v rulev1.RuleValue
		wire(t, &v, tt.json)
		entry := &rulev1.RuleParameterValue{Key: "v", Value: &v}
		values, err := Parameters([]*rulev1.RuleParameterValue{entry})
		if err != nil || values["v"] != tt.want {
			t.Fatal(values, err, tt)
		}
		if _, err = Parameters([]*rulev1.RuleParameterValue{entry, entry}); !errors.Is(err, re.ErrInvalid) {
			t.Fatal(err)
		}
	}
	for _, v := range []*rulev1.RuleValue{
		nil,
		{},
		{Value: &rulev1.RuleValue_DoubleValue{DoubleValue: math.Inf(-1)}},
		{Value: &rulev1.RuleValue_DateTime{DateTime: &timestamppb.Timestamp{Nanos: 12}}},
		{Value: &rulev1.RuleValue_DurationValue{DurationValue: durationpb.New(time.Nanosecond)}},
		{Value: &rulev1.RuleValue_DurationValue{DurationValue: durationpb.New(8 * 24 * time.Hour)}},
	} {
		if _, err := Parameters([]*rulev1.RuleParameterValue{{Key: "v", Value: v}}); !errors.Is(err, re.ErrInvalid) {
			t.Fatal(v, err)
		}
	}
	if _, err := Parameters(make([]*rulev1.RuleParameterValue, 33)); !errors.Is(err, re.ErrBudget) {
		t.Fatal(err)
	}
}

func TestTriggerMapping(t *testing.T) {
	for _, tt := range []struct {
		kind re.Source
		json string
	}{
		{re.Event, `{"eventId":"alert"}`},
		{re.Status, `{"status":{}}`},
		{re.Command, `{"command":{"method":"call","states":["SUCCEEDED"]}}`},
		{re.Raw, `{"rawTopic":"custom/ok"}`},
		{re.Alarm, fmt.Sprintf(`{"alarm":{"policy":"alarmPolicies/%s","changes":["OPEN"]}}`, objectID)},
		{re.Manual, `{"manual":{}}`},
		{re.Webhook, `{"webhook":{}}`},
		{re.Child, `{"child":{}}`},
		{re.Cron, `{"cron":{"expression":"*/5 * * * *","timeZone":"UTC"}}`},
		{re.Aggregate, `{"aggregate":{"propertyId":"t","operation":"FUNCTION_AVG","width":"300s","minSamples":5,
    "cron":{"expression":"* * * * *","timeZone":"UTC"}}}`},
		{re.Security, `{"securityKind":"QUOTA_NEAR_LIMIT"}`},
	} {
		var v rulev1.RuleTrigger
		wire(t, &v, tt.json)
		var d decoder
		got := d.trigger(&v)
		if got.Kind != tt.kind || d.err != nil {
			t.Fatal(got, d.err)
		}
	}
}

func TestReadMapping(t *testing.T) {
	for _, tt := range []struct {
		kind re.ReadKind
		src  string
	}{
		{re.Latest, fmt.Sprintf(`"latest":{"device":"devices/%s","propertyId":"a","maxAge":"1s"}`, objectID)},
		{re.Period, `"period":{"timeZone":"UTC","intervals":[{"day":0,"startMinutes":0,"endMinutes":1440}]}`},
		{re.Output, `"output":"node.value"`},
		{re.Point, `"point":{"propertyId":"p","tolerance":"0s"}`},
	} {
		var v rulev1.RuleRead
		wire(t, &v, `{"alias":"temp","type":"TYPE_DOUBLE",`+tt.src+`}`)
		var d decoder
		r := d.read(&v)
		if d.err != nil || r.Kind != tt.kind || r.Kind == re.Point && r.Tolerance == nil {
			t.Fatal(r)
		}
	}
}

func TestComponentsAndDiagnostics(t *testing.T) {
	list := Components()
	if !slices.IsSortedFunc(list, func(a, b *rulev1.RuleComponent) int { return strings.Compare(a.Kind, b.Kind) }) {
		t.Fatal(list)
	}
	for _, c := range list {
		if !strings.HasPrefix(c.Name, "ruleComponents/") || c.Version != 1 || c.GetCost() != 1 ||
			!c.Available && c.Reason == "" {
			t.Fatal(c)
		}
	}
	ds := Diagnostics([]re.Diagnostic{{Path: "parameters.high", NodeID: "hot", Offset: 5, Truncated: true, Reason: "INVALID"}})
	if len(ds) != 1 || ds[0].Path != "parameters.high" || !ds[0].Truncated || ds[0].Offset != 5 {
		t.Fatal(ds)
	}
}
