package catalog

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestManagedEventConditions(t *testing.T) {
	f := setup(t)
	f.devices()
	p := f.policy()
	p.Template = AlarmTemplate{
		Kind: "EVENT", Identifier: "open", ClearEvent: "closed",
		Conditions: map[string]string{"mode": "1", "locked": "false", "duration": "3", "code": "F"},
	}
	f.scope.model.Events = []string{"open", "closed"}
	f.scope.model.EventFields = map[string]map[string]ruleengine.Field{
		"open": {
			"mode": {Type: ruleengine.Enum, Members: []int64{0, 1}},
			"locked": {
				Type: ruleengine.Bool,
			},
			"duration": {Type: ruleengine.Int, Unit: "s"},
			"code":     {Type: ruleengine.Text},
		},
	}
	start := f.now()
	first := start.Add(time.Second)
	second := first.Add(time.Second)
	events := []ManagedSample{
		{
			ID:          "0",
			DeviceID:    "A",
			Event:       "open",
			EventTime:   start,
			ReceiveTime: start,
			Parameters:  map[string]string{"mode": "0"},
		},
		{
			ID:          "1",
			DeviceID:    "A",
			Event:       "open",
			EventTime:   first,
			ReceiveTime: first,
			Parameters:  p.Template.Conditions,
		},
		{ID: "2", DeviceID: "A", Event: "closed", EventTime: second, ReceiveTime: second},
	}
	sim := ruleengine.Simulation{Start: start, End: second}
	result, err := f.ManagedTest(t.Context(), p, events, sim)
	require.NoError(t, err)
	require.Equal(t, "COMPLETE", result.Status, result.Reason)
	var actions []string
	for _, rec := range result.Trace {
		if rec.Kind == "ACTION" {
			actions = append(actions, rec.State)
		}
	}
	require.Equal(t, []string{"RAISE", "CLEAR"}, actions, result.Trace)
	p.Template.ClearEvent = "missing"
	require.Error(t, p.Template.apply(f.scope.model, &p))
	p.Template.ClearEvent = ""
	require.NoError(t, p.Template.apply(f.scope.model, &p))
	require.Len(t, p.Draft.Definition.Nodes, 3)
	p.Template.Overrides = map[string]Settings{"A": {}}
	require.Error(t, p.Template.apply(f.scope.model, &p))
	for key, value := range map[string]string{"locked": "0", "duration": "03", "mode": "2", "none": "a"} {
		_, err := eventValue(f.scope.model.EventFields["open"][key], value)
		require.Error(t, err)
	}
}

func TestTemplateNumberTypes(t *testing.T) {
	f := setup(t)
	p := f.policy()
	p.Template.Overrides = nil
	model := f.scope.model
	model.Fields["temperature"] = ruleengine.Field{Type: ruleengine.Int, Unit: "℃"}
	p.Template.Base.Threshold, p.Template.Base.Recovery = new(7.1), new(5.4)
	require.NoError(t, p.Template.apply(model, &p))
	require.EqualValues(t, 8, p.Selector.Values["limit"].Int)
	require.EqualValues(t, 5, p.Selector.Values["recovery"].Int)
	p.Template.Low = true
	require.Error(t, p.Template.apply(model, &p))
	p.Template.Base.Threshold, p.Template.Base.Recovery = new(-1.1), new(0.2)
	require.NoError(t, p.Template.apply(model, &p))
	require.EqualValues(t, -2, p.Selector.Values["limit"].Int)
	require.EqualValues(t, 1, p.Selector.Values["recovery"].Int)
	p.Template.Kind = "AGGREGATE"
	p.Template.Aggregate = ruleengine.AggregateSpec{
		PropertyID: "temperature",
		Function:   "COUNT",
		Width:      time.Minute,
		MinSamples: 2,
	}
	require.Error(t, p.Template.apply(model, &p))
	p.Template.Unit = ""
	require.NoError(t, p.Template.apply(model, &p))
	p.product = model
	_, err := p.sample(ManagedSample{DeviceID: "A", Value: 1.3})
	require.Error(t, err)
	sample, err := p.sample(ManagedSample{DeviceID: "A", Value: 3, EventTime: f.now()})
	require.NoError(t, err)
	require.Equal(t, f.now().Add(-time.Minute), sample.Envelope.WindowStart)
	require.EqualValues(t, 2, sample.Envelope.SampleCount)
	require.Equal(t, ruleengine.Int, sample.Envelope.Fields["temperature"].Value.Type)
	p.Template.Aggregate.Function, p.Template.Unit = "SUM", "℃"
	require.NoError(t, p.Template.apply(model, &p))
	require.Equal(t, ruleengine.Double, p.Selector.Values["limit"].Type)
	for _, n := range []float64{math.Inf(1), math.NaN(), math.MaxFloat64} {
		_, err := thresholdValue(ruleengine.Int, n, true)
		require.Error(t, err)
	}
}

func TestManagedObjectIsolation(t *testing.T) {
	f := setup(t)
	p := f.policy()
	p.Template = AlarmTemplate{Kind: "OFFLINE_DURATION", Base: Settings{RaiseAfter: new(time.Minute)}}
	require.NoError(t, p.Template.apply(Model{}, &p))
	require.Equal(t, ruleengine.Offline, p.Draft.Definition.Nodes[0].Window.Kind)
	platform := Platform{Source: "pki", Kind: "CERT_EXPIRING", Scope: "LEAF"}
	p.Draft.Managed.Platform = platform
	platform.SubjectID = "leaf"
	_, err := p.sample(ManagedSample{DeviceID: "A", Platform: platform})
	require.Error(t, err)
	p.Template = AlarmTemplate{Kind: "PLATFORM"}
	require.NoError(t, p.Template.apply(Model{}, &p))
	for _, sample := range []ManagedSample{
		{DeviceID: "A", Platform: platform}, {Platform: platform, Value: 1.2}, {Platform: Platform{SubjectID: "other"}},
	} {
		_, err := p.sample(sample)
		require.Error(t, err)
	}
	q, err := p.sample(ManagedSample{Platform: platform, EventTime: f.now(), Status: "RESOLVED"})
	require.NoError(t, err)
	require.Equal(t, "leaf", q.Envelope.ObjectID)
	require.Equal(t, f.now().Add(-24*time.Hour), q.Envelope.WindowStart)
	require.True(t, q.Envelope.Resolved)
}
