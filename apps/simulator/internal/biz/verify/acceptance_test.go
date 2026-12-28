package verify

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestVerifyExtensionManifest(t *testing.T) {
	f := newFixture(t, 2)
	f.run.Scenario = "p2-tdengine-outage"
	f.initEngine(t)
	options := Options{Kind: "uplink"}
	f.rows[0].Acked[0], f.rows[1].Acked[0] = 1, 1
	f.rows[2].Acked[0] = 1
	f.rows[5].Acked[1] = 2
	require.Equal(t, RowCounts{Expected: 3, Actual: 3}, f.check(t, options, 0).RowsByKind["ext"])
	f.rows = f.rows[:5]
	_, err := f.engine.Check(t.Context(), options)
	require.ErrorContains(t, err, "缺少上行计数")
	f.rows = append(f.rows[:2], f.rows[3:]...)
	_, err = f.engine.Check(t.Context(), options)
	require.ErrorContains(t, err, "缺少上行计数")
	f.run.Products[0].NeedsExt = false
	f.initEngine(t)
	require.Equal(t, "ext", f.check(t, options, 3).Issues[0].Kind)
	original := f.counts
	id := f.id(0)
	f.counts = func(s Series, kind string) ([]Cell, error) {
		if kind != "ext" {
			return original(s, kind)
		}
		return []Cell{{Device: id, MS: s.Start, Rows: 1}}, nil
	}
	result := f.check(t, options, 3)
	require.EqualValues(t, 1, result.Extra)
	require.Equal(t, RowCounts{Actual: 1}, result.RowsByKind["ext"])
	require.Equal(t, id, result.Issues[0].Device)
	id = idgen.NewString()
	_, err = f.engine.Check(t.Context(), options)
	require.ErrorContains(t, err, "未知设备")
}

func TestVerifySampleAccounting(t *testing.T) {
	f := newFixture(t, 1)
	o := Options{Kind: "uplink"}
	for _, scenario := range []string{"p2-baseline", "p2-data-column-sets", "p2-tdengine-outage"} {
		f.run.Scenario = scenario
		f.run.Samples = 1
		f.initEngine(t)
		_, err := f.engine.Check(t.Context(), o)
		require.ErrorContains(t, err, "抽样记录条数")
		f.run.Samples = 0
		f.initEngine(t)
		f.rows[0].Unresolved[1] = 1
		f.check(t, o, 3)
		f.rows[0].Unresolved[1] = 0
		f.rows[0].Acked[0] = 10000
		require.Equal(t, "sample", f.check(t, o, 3).Issues[0].Kind)
		f.rows[0].Acked[0] = 0
	}
	f.run.Scenario = "p2-data-column-sets"
	f.run.Samples = 1
	f.initEngine(t)
	at := f.run.StartMS + 5
	f.samples = []ledger.Sample{{DeviceID: f.id(0), ID: "x", SentMS: at, PropertyTimes: []int64{at}}}
	f.rows[0].Acked[0] = 1
	f.points = []Point{{MS: at, Seq: 1}}
	result := f.check(t, o, 0)
	require.Equal(t, 1, result.Samples)
	require.Zero(t, result.Excluded)
	f.points = nil
	f.check(t, o, 3)
}

func TestVerifyOutageStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t, 1)
		f.run.Scenario = "p2-tdengine-outage"
		f.initEngine(t)
		t0 := f.run.StartMS
		f.disconnect(0, t0+5000, "sim", false)
		f.reconnect(0, t0+25000)
		o := degraded("none", "", 0)
		f.offline = []Status{{f.id(0), idgen.NewString(), "offline"}}
		result := f.check(t, o, 3)
		require.EqualValues(t, 2, result.Missing)
		require.Equal(t, RowCounts{Expected: 2}, result.RowsByKind["online"])
		require.Equal(t, RowCounts{Expected: 1, Actual: 1}, result.RowsByKind["offline"])
		require.Equal(t, "online", result.Issues[0].Kind)
		f.offline = append(f.offline, Status{f.id(0), idgen.NewString(), "online"}, Status{f.id(0), idgen.NewString(), "online"})
		require.EqualValues(t, 3, f.check(t, o, 0).Actual)
		f.offline[1].Mid = f.offline[0].Mid
		require.EqualValues(t, 1, f.check(t, o, 3).Mismatch)
		f.offline[1].Mid = idgen.NewString()
		f.offline = append(f.offline, Status{f.id(0), idgen.NewString(), "online"}, Status{f.id(0), idgen.NewString(), "offline"})
		require.EqualValues(t, 2, f.check(t, o, 3).Extra)
		f.offline[0].State = "invalid"
		_, err := f.engine.Check(t.Context(), o)
		require.ErrorContains(t, err, "未知的设备状态")
		f.offline[0].State = "offline"
		f.connections[2].MS = t0 + 10000
		f.check(t, o, 4)
		f.connections = nil
		f.check(t, o, 4)
	})
}

func TestVerifyArchiveIndependentOfPage(t *testing.T) {
	o := Options{Kind: "downlink"}
	f := newFixture(t, 1)
	first := Command{ID: idgen.NewString(), Device: f.id(0), CreatedMS: f.run.StartMS, State: "succeeded", ReplyCode: 200, Revision: 4}
	second := first
	second.ID = idgen.NewString()
	f.archive = []Command{first}
	require.EqualValues(t, 1, f.check(t, o, 3).Extra)
	f.archiveCalls = 0
	f.list = []Command{first, second}
	f.archive = []Command{second, first}
	f.down = []ledger.Downlink{
		{ID: first.ID, DeviceID: f.id(0), Executed: 1, Received: 2, Code: 200, FirstMS: f.run.StartMS + 1, SecondMS: f.run.EndMS - 1},
		{ID: second.ID, DeviceID: f.id(0), Executed: 1, Received: 1, Code: 200, FirstMS: f.run.StartMS + 2},
	}
	result := f.check(t, o, 0)
	require.Equal(t, 1, result.RepeatedExecuted)
	require.Equal(t, 1, result.Repeated)
	require.Equal(t, 1, f.archiveCalls)
	require.EqualValues(t, 2, result.Expected)
	require.Equal(t, result.Expected, result.Actual)
	require.Equal(t, RowCounts{Expected: 2, Actual: 2}, result.RowsByKind["cmd_log"])
	f.archive[1].CreatedMS++
	require.Zero(t, f.check(t, o, 3).RepeatedExecuted)
	f.archive[1] = first
	f.archive = append(f.archive, first)
	require.Zero(t, f.check(t, o, 3).RepeatedExecuted)
	f.archive = f.archive[:2]
	f.down[0].SecondMS = f.run.EndMS
	require.Zero(t, f.check(t, o, 0).RepeatedExecuted)
	f.down[0].SecondMS = f.run.EndMS - 1
	f.down[0].FirstMS = f.run.StartMS - 1
	require.Zero(t, f.check(t, o, 0).RepeatedExecuted)
	f.down[0].FirstMS = f.run.StartMS
	f.down[0].Executed = 2
	require.Zero(t, f.check(t, o, 3).RepeatedExecuted)
}
