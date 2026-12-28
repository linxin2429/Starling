package catalog

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func TestTrialFrozenBinding(t *testing.T) {
	ctx := t.Context()
	f := setup(t)
	def := stop(ruleengine.Manual)
	def.EntryID = "check"
	def.Parameters = []ruleengine.Parameter{{Key: "threshold", Type: ruleengine.Int, Required: true}}
	def.Reads = []ruleengine.Read{{Alias: "temp", Kind: ruleengine.Point, Path: "temp", Type: ruleengine.Int}}
	def.Nodes = []ruleengine.Node{
		{
			ID:      "check",
			Version: 1,
			Branch: &ruleengine.Branch{
				Mode:      "FIRST",
				Cases:     []ruleengine.Case{{ID: "hot", When: "obs.temp >= params.threshold", Next: "over"}},
				Otherwise: "ok",
			},
		},
		{ID: "over", Version: 1, Stop: &ruleengine.Stop{Reason: "high"}},
		{ID: "ok", Version: 1, Stop: &ruleengine.Stop{Reason: "within"}},
	}
	values := func(n int64) map[string]ruleengine.Value {
		return map[string]ruleengine.Value{"threshold": {Type: ruleengine.Int, Int: n}}
	}
	r, b := f.save(t, def, Selector{Values: values(6)})
	task, err := f.Publish(ctx, f.plan(t, r, b))
	require.NoError(t, err)
	f.advance(t, task.ReleaseID)
	f.store.bindings[0].Selector.Values = values(8)
	f.store.bindings[0].Revision++
	now := f.now()
	in := ruleengine.Simulation{
		Start:   now,
		End:     now.Add(time.Second),
		Objects: map[string]ruleengine.SampleObject{"": {}},
		Samples: []ruleengine.Sample{
			{
				Arrival: now,
				Envelope: ruleengine.Envelope{
					EventTime:   now,
					ReceiveTime: now,
					MID:         idgen.NewString(),
					Source:      ruleengine.Manual,
					Fields: map[string]ruleengine.Reading{
						"temp": {Value: ruleengine.Value{Type: ruleengine.Int, Int: 7}},
					},
				},
			},
		},
	}
	historical := Publish{
		Change:           f.change(),
		RuleID:           r.ID,
		VersionID:        task.VersionID,
		BindingRevisions: map[string]int64{b.ID: b.Revision},
	}
	result, err := f.Test(ctx, historical, in)
	require.NoError(t, err)
	require.Equal(t, "COMPLETE", result.Status)
	left, right, err := f.Compare(ctx, f.change(), r.ID, task.VersionID, "", in)
	require.NoError(t, err)
	require.Equal(t, result.Trace, left.Trace)
	require.Positive(t, left.FirstDifference)
	require.Equal(t, left.FirstDifference, right.FirstDifference)
	require.NotEqual(t, left.Trace, right.Trace)
	require.Nil(t, in.Objects[""].Product)
	in.Objects[""] = ruleengine.SampleObject{Product: values(10)}
	left, right, err = f.Compare(ctx, f.change(), r.ID, task.VersionID, "", in)
	require.NoError(t, err)
	require.Equal(t, left.Trace, right.Trace)
	require.Zero(t, left.FirstDifference)
	require.EqualValues(t, 10, in.Objects[""].Product["threshold"].Int)
	historical.BindingRevisions[b.ID]++
	_, err = f.Test(ctx, historical, in)
	require.ErrorIs(t, err, ErrConflict)
}
