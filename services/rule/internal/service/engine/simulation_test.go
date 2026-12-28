package engine

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func timestamp(sec int64) *timestamppb.Timestamp {
	return timestamppb.New(time.Unix(1_750_000_000+sec, 0).UTC())
}

func sample(sec int64, temp float64) *rulev1.RuleSample {
	return &rulev1.RuleSample{
		Mid: fmt.Sprintf("temperature-%d", sec), Device: "devices/" + objectID,
		ArrivalTime: timestamp(sec), ReceiveTime: timestamp(sec), EventTime: timestamp(sec),
		Fields: []*rulev1.RuleSampleField{{
			Path: "temperature", Unit: "℃", Eligible: true, ModelVersion: 1,
			SampleTime: timestamp(sec), Value: &rulev1.RuleValue{Value: &rulev1.RuleValue_DoubleValue{DoubleValue: temp}},
		}},
	}
}

func param(k string, n float64) *rulev1.RuleParameterValue {
	return &rulev1.RuleParameterValue{Key: k, Value: &rulev1.RuleValue{Value: &rulev1.RuleValue_DoubleValue{DoubleValue: n}}}
}

func TestColdEndToEnd(t *testing.T) {
	d, err := ParseDefinition(coldWire(t))
	if err != nil {
		t.Fatal(err)
	}
	p, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{Managed: true})
	if len(ds) > 0 {
		t.Fatal(ds)
	}
	samples := make([]*rulev1.RuleSample, 0, 8)
	for i := range 8 {
		temp := 7.0
		if i >= 6 {
			temp = 4
		}
		samples = append(samples, sample(int64(60*i), temp))
	}
	inputs := &rulev1.RuleSimulationInputs{
		StartTime: timestamp(0), EndTime: timestamp(420),
		Objects: []*rulev1.RuleSampleObject{{
			Device: "devices/" + objectID, EffectiveTime: timestamp(0),
			Parameters: []*rulev1.RuleParameterValue{param("high", 6), param("low", 4)},
		}},
		Receipts: []*rulev1.RuleSampleReceipt{{
			Path: "raise", Occurrence: 1, ArrivalTime: timestamp(301), Revision: 1, Status: "ACCEPTED",
		}},
	}
	in, err := Simulation(samples, inputs)
	if err != nil {
		t.Fatal(err)
	}
	samples[0].Fields[0].Eligible = false
	inputs.Objects[0].Parameters[0] = param("high", 11)
	got, err := p.Simulate(t.Context(), in)
	if err != nil {
		t.Fatal(err)
	}
	result := Result(got)
	if result.Status != "COMPLETE" || result.Processed != 8 || len(result.Pending) != 1 {
		t.Fatal(result)
	}
	var actions []*rulev1.RuleTrace
	for _, record := range result.Trace {
		if record.Kind == "ACTION" {
			actions = append(actions, record)
		}
	}
	if len(actions) != 2 || actions[0].Object != "devices/"+objectID || actions[0].State != "RAISE" ||
		actions[1].State != "CLEAR" || len(actions[0].Digest) != 32 ||
		!actions[0].EventTime.AsTime().Equal(timestamp(300).AsTime()) ||
		!actions[1].EventTime.AsTime().Equal(timestamp(420).AsTime()) {
		t.Fatal(actions)
	}
}

func TestFrozenSimulation(t *testing.T) {
	v := sample(300, 8)
	v.Key = "alarmPolicies/" + objectID
	v.DeliveryUnconfirmed = new(false)
	v.Dependencies = []*rulev1.RuleSampleDependency{
		{Device: v.Device, Field: v.Fields[0], Complete: true, Proven: true},
	}
	v.Fields = append(v.Fields, &rulev1.RuleSampleField{Path: "missing"})
	v.Window = &rulev1.RuleSampleWindow{
		StartTime: timestamp(0), EndTime: timestamp(300), Quality: "OK",
		SampleCount: 5, Complete: true, Value: 5, Limit: 10, Correction: true,
	}
	in, err := Simulation([]*rulev1.RuleSample{v}, nil)
	if err != nil {
		t.Fatal(err)
	}
	x := in.Samples[0]
	e := x.Envelope
	if !x.Frame.Latest[objectID]["temperature"].Proven || e.Fields["missing"].Reason != "MISSING_FIELD" ||
		!e.Correction || e.Value != 5 || e.Limit != 10 || e.DeliveryUnconfirmed == nil || x.Key != objectID {
		t.Fatal(x)
	}
	*v.DeliveryUnconfirmed = true
	if *e.DeliveryUnconfirmed {
		t.Fatal("mutable evidence")
	}
	v.Fields = append(v.Fields, v.Fields[0])
	if _, err := Simulation([]*rulev1.RuleSample{v}, nil); !errors.Is(err, re.ErrInvalid) {
		t.Fatal(err)
	}
	if _, err := Simulation([]*rulev1.RuleSample{nil}, nil); !errors.Is(err, re.ErrInvalid) {
		t.Fatal(err)
	}
	for _, bad := range []*rulev1.RuleSimulationInputs{
		{Objects: []*rulev1.RuleSampleObject{{}, {}}},
		{Objects: []*rulev1.RuleSampleObject{{Device: "foreign"}}},
		{Objects: []*rulev1.RuleSampleObject{{Parameters: []*rulev1.RuleParameterValue{param("high", 1), param("high", 2)}}}},
		{Receipts: []*rulev1.RuleSampleReceipt{{Status: "INVALID"}}},
		{Objects: []*rulev1.RuleSampleObject{{Device: strings.Repeat("d", 512)}}},
	} {
		if _, err = Simulation(nil, bad); err == nil {
			t.Fatal(bad)
		}
	}
}
