package verify

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestDensityMissingUplinkEvidence(t *testing.T) {
	f := newFixture(t, 1)
	f.run.Scenario = "p2-connector-density"
	f.initEngine(t)
	o := Options{Kind: "uplink"}
	for i := range f.rows {
		f.rows[i].Acked[0] = 1
	}
	f.check(t, o, 0)
	for i := range f.rows {
		t.Run(f.rows[i].Kind, func(t *testing.T) {
			f.rows[i].Acked[0] = 0
			t.Cleanup(func() { f.rows[i].Acked[0] = 1 })
			require.Equal(t, f.rows[i].Kind, f.check(t, o, 3).Issues[0].Kind)
		})
	}
	f.run.Unassigned = 1
	f.initEngine(t)
	require.Equal(t, "uplink", f.check(t, o, 3).Issues[0].Kind)
}

func densityFixture(t *testing.T) *fixture {
	t.Helper()
	f := newFixture(t, 1)
	f.run.Scenario = "p2-connector-density"
	start := f.run.StartMS + 12345
	f.run.Phases = []scenario.Period{{Name: "steady", StartMS: start, EndMS: start + 30*ledger.Window, Measure: true}}
	f.run.EndMS = f.run.Phases[0].EndMS + ledger.Window
	f.initEngine(t)
	return f
}

func TestDensityMissingDownlinkEvidence(t *testing.T) {
	f := densityFixture(t)
	o := Options{Kind: "downlink"}
	t.Run("empty", func(t *testing.T) {
		require.Equal(t, "cmd_log", f.check(t, o, 3).Issues[0].Kind)
	})
	for _, state := range []string{"timeout", "expired", "failed", "canceled"} {
		t.Run(state, func(t *testing.T) {
			f.list = []Command{{ID: idgen.NewString(), Device: f.id(0), State: state, CreatedMS: f.run.Phases[0].StartMS}}
			f.archive = f.list
			r := f.check(t, o, 3)
			require.EqualValues(t, 30, r.Mismatch, state)
			require.Equal(t, f.run.Phases[0].StartMS, r.Issues[0].At)
			require.Zero(t, r.Issues[0].Actual)
		})
	}
}

func TestDensityCommandWindows(t *testing.T) {
	f := densityFixture(t)
	p := f.run.Phases[0]
	for _, ms := range []int64{
		p.StartMS - 1, p.StartMS, p.StartMS + ledger.Window - 1,
		p.StartMS + ledger.Window, p.EndMS - 1, p.EndMS,
	} {
		c := Command{ID: idgen.NewString(), Device: f.id(0), State: "succeeded", ReplyCode: 200, CreatedMS: ms}
		f.list = append(f.list, c)
		f.archive = append(f.archive, c)
		f.down = append(f.down, ledger.Downlink{
			ID: c.ID, DeviceID: c.Device, Received: 1, Executed: 1,
			Code: 200, FirstMS: ms, RepliedMS: ms + 1,
		})
	}
	check, err := f.engine.downlink()
	require.NoError(t, err)
	for range 2 {
		var r Result
		require.NoError(t, check(t.Context(), &r))
		require.Len(t, r.CommandMinutes, 30)
		require.EqualValues(t, 2, r.CommandMinutes[0].Succeeded)
		require.EqualValues(t, 1, r.CommandMinutes[1].Succeeded)
		require.EqualValues(t, 1, r.CommandMinutes[29].Succeeded)
		require.EqualValues(t, 2, r.CommandMinutes[0].Replied)
		require.EqualValues(t, 2, r.CommandMinutes[1].Replied)
		require.Zero(t, r.CommandMinutes[29].Replied)
		require.EqualValues(t, 30, r.Mismatch)
	}
	f.archive[1].Revision++
	f.down[2].Code = 503
	r := f.check(t, Options{Kind: "downlink"}, 3)
	require.Zero(t, r.CommandMinutes[0].Succeeded)
}

func TestDensityCommandRate(t *testing.T) {
	f := densityFixture(t)
	var r Result
	require.NoError(t, f.engine.commandWindows(&r))
	for i := range r.CommandMinutes {
		r.CommandMinutes[i].Succeeded = 6000
	}
	r.CommandMinutes[0].Succeeded = 5940
	r.CommandMinutes[1].Succeeded = 6060
	r.checkCommandMinutes()
	require.Zero(t, r.Mismatch)
	r.CommandMinutes[0].Succeeded--
	r.CommandMinutes[1].Succeeded++
	r.checkCommandMinutes()
	require.EqualValues(t, 2, r.Mismatch)
	p := f.run.Phases[0]
	for _, phases := range [][]scenario.Period{
		nil,
		{p, p},
		{{Name: "steady", StartMS: p.StartMS, EndMS: p.EndMS - 1, Measure: true}},
	} {
		f.run.Phases = phases
		f.initEngine(t)
		_, err := f.engine.Check(t.Context(), Options{Kind: "downlink"})
		require.ErrorContains(t, err, "稳态时间范围")
	}
}
