package verify

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestUplinkBounds(t *testing.T) {
	for _, kind := range []string{"property", "event", "ext"} {
		for actual := int64(1); actual <= 6; actual++ {
			u := ledger.Uplink{
				DeviceID: "dev", Kind: kind, Acked: []uint16{2}, Rejected: []uint16{2},
				Unresolved: []uint16{1}, Resent: []uint16{2}, Replayed: []uint16{1},
			}
			r := &Result{}
			compareCell(r, &u, 0, actual)
			upper := int64(5)
			if kind == "property" {
				upper = 3
			}
			require.Equal(t, max(0, 2-actual), r.Missing)
			require.Equal(t, max(0, actual-upper), r.Extra)
			require.EqualValues(t, 1, r.Replayed)
			require.EqualValues(t, 2, r.Resent)
			require.EqualValues(t, 2, r.Rejected)
			require.EqualValues(t, 1, r.Unresolved)
			require.Equal(t, actual < 2, r.retry)
			u.Excluded = []int{0}
			compareCell(r, &u, 0, actual)
			require.EqualValues(t, 1, r.Compared)
			require.EqualValues(t, 1, r.Excluded)
		}
	}
}

func TestUplinkRedeliveryAndBaseline(t *testing.T) {
	f := newFixture(t, 1)
	opts := Options{Kind: "uplink"}
	f.rows[1].Acked[1] = 1
	f.rows[1].Replayed[1] = 1
	f.counts = func(_ Series, kind string) ([]Cell, error) {
		if kind == "event" {
			return []Cell{{f.id(0), f.run.StartMS + ledger.Window, 2}}, nil
		}
		return nil, nil
	}
	r := f.check(t, opts, 3)
	require.EqualValues(t, 1, r.Extra)
	require.Equal(t, "event", r.Issues[0].Kind)
	f.rows[1].Resent[1] = 1
	f.check(t, opts, 0)
	f.rows[0].Unresolved[0] = 1
	for _, name := range []string{"p2-baseline", "p2-baseline-single", "p2-baseline-10k"} {
		f.run.Scenario = name
		f.initEngine(t)
		f.check(t, opts, 3)
	}
	f.rows[0].Unresolved[0] = 0
	f.rows[0].Rejected[0] = 1
	f.check(t, opts, 3)
	f.rows[0].Rejected[0] = 0
	f.run.Unassigned = 1
	f.initEngine(t)
	f.check(t, opts, 3)
}

func TestUplinkEmptyStorage(t *testing.T) {
	opts := Options{Kind: "uplink"}
	f := newFixture(t, 1)
	f.rows[0].Acked[0] = 1
	for _, tc := range []struct {
		which         string
		configuration bool
	}{
		{"absent", true}, {"other", true}, {"empty", false},
	} {
		f.counts = func(s Series, _ string) ([]Cell, error) {
			if tc.which == "absent" || s.DB == "iot_d30" {
				return nil, ErrDatabaseMissing
			}
			if s.DB == "iot_d365" && tc.which == "other" {
				return []Cell{{f.id(0), s.Start, 1}}, nil
			}
			return nil, nil
		}
		if tc.configuration {
			r, err := f.engine.Check(t.Context(), opts)
			require.ErrorIs(t, err, ErrConfiguration)
			require.Nil(t, r)
		} else {
			require.EqualValues(t, 1, f.check(t, opts, 3).Missing)
		}
	}
	f.counts = func(Series, string) ([]Cell, error) { return nil, errors.New("查询失败") }
	_, err := f.engine.Check(t.Context(), opts)
	require.Error(t, err)
}

func TestUplinkGapDiagnostics(t *testing.T) {
	f := newFixture(t, 1)
	u := &f.rows[0]
	u.Acked[0] = 2
	u.MaxSentSeq = 2
	u.MaxAckedSeq = 2
	u.IDPrefix = "abc-"
	u.IDSteps = []uint16{1, 3}
	u.IDRows = []ledger.RowCount{1, 1}
	f.points = []Point{{u.BaseMS + 1, 1}}
	f.counts = func(_ Series, kind string) ([]Cell, error) {
		if kind == "property" {
			return []Cell{{u.DeviceID, u.BaseMS, 1}}, nil
		}
		return nil, nil
	}
	opts := Options{Kind: "uplink"}
	first, resent := idgen.NewString(), idgen.NewString()
	for _, tc := range []struct {
		traces    []Trace
		mid, want string
	}{
		{nil, "", untraced},
		{[]Trace{{Code: 400, Mid: first}}, first, "处理失败"},
		{[]Trace{{Code: 200, Mid: first}}, first, "没有写入"},
		{[]Trace{{Code: 200, Mid: first, Dropped: true}}, first, "部分丢弃"},
		{[]Trace{{Code: 400, Mid: resent, Duplicate: true}, {Code: 400, Mid: first}}, first, "处理失败"},
		{[]Trace{{Code: 200, Mid: resent, Duplicate: true}}, resent, "没有写入"},
	} {
		for i := range tc.traces {
			tc.traces[i].ID = "abc-4"
		}
		f.traces = tc.traces
		for _, scenario := range []string{"", "p2-tdengine-outage"} {
			f.run.Scenario = scenario
			f.initEngine(t)
			issue := f.check(t, opts, 3).Issues[0]
			require.EqualValues(t, 2, issue.Seq)
			require.Equal(t, "abc-4", issue.ID)
			require.Equal(t, tc.mid, issue.Mid)
			require.Equal(t, tc.want, issue.Diagnosis)
		}
	}
}

func TestEventGapDiagnostics(t *testing.T) {
	f := newFixture(t, 1)
	u := &f.rows[0]
	u.MaxSentSeq = 2
	u.IDPrefix = "abc-"
	u.IDSteps = []uint16{1, 3}
	u.IDRows = []ledger.RowCount{1, 1}
	f.rows[1].Acked[0] = 1
	f.counts = func(Series, string) ([]Cell, error) { return nil, nil }
	mid := idgen.New()
	missing := idgen.Derive(mid, 1).String()
	batch := Trace{Method: "thing.batch.post", ID: "abc-4", Code: 200, Events: 2, Mid: mid.String()}
	failed := Trace{Method: "thing.event.sample.post", ID: "abc-2", Code: 6106, Mid: idgen.NewString()}
	dropped := batch
	dropped.Events, dropped.Dropped = 1, true
	for _, tc := range []struct {
		name              string
		traces            []Trace
		stored            bool
		id, mid, expected string
	}{
		{"default-product", nil, false, "", "", untraced},
		{"unrelated", []Trace{
			{Method: "thing.property.post", ID: "abc-1", Code: 400, Mid: idgen.NewString()},
			{Method: "thing.event.sample.post", ID: "abc-2", Code: 200, Duplicate: true},
		}, false, "", "", untraced},
		{"failed", []Trace{failed, dropped}, false, failed.ID, failed.Mid, "处理失败"},
		{"dropped", []Trace{dropped}, false, dropped.ID, dropped.Mid, "部分丢弃"},
		{"not-written", []Trace{failed, batch}, false, batch.ID, missing, "事件没有写入"},
		{"written-and-failed", []Trace{batch, failed}, true, failed.ID, failed.Mid, "处理失败"},
		{"written", []Trace{batch}, true, "", "", untraced},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.traces, f.events = tc.traces, map[string]int{}
			if tc.stored {
				f.events[missing] = 1
			}
			issue := f.check(t, Options{Kind: "uplink"}, 3).Issues[0]
			require.Equal(t, Issue{
				Device: u.DeviceID, Kind: "event", At: u.BaseMS, Expected: 1,
				ID: tc.id, Mid: tc.mid, Diagnosis: tc.expected,
			}, issue)
		})
	}
}

func TestSamples(t *testing.T) {
	const id = "a"
	mid := idgen.NewString()
	for _, tc := range []struct {
		name     string
		alter    func(f *fixture)
		mismatch int64
		retry    bool
		want     string
	}{
		{"default-product", func(*fixture) {}, 0, false, ""},
		{"debug-product", func(f *fixture) { f.traces = []Trace{{ID: id, Code: 200, Events: 4, Mid: mid}} }, 0, false, ""},
		{"duplicate", func(f *fixture) { f.traces = []Trace{{ID: id, Code: 200, Duplicate: true, Mid: mid}} }, 0, false, ""},
		{"duplicate-failed", func(f *fixture) { f.traces = []Trace{{ID: id, Code: 6106, Duplicate: true, Mid: mid}} }, 0, false, ""},
		{"other-message-failed", func(f *fixture) { f.traces = []Trace{{ID: "b", Code: 400, Mid: mid}} }, 0, false, ""},
		{"failed", func(f *fixture) { f.traces = []Trace{{ID: id, Code: 6106, Mid: mid}} }, 1, false, "样本有异常追踪：处理失败"},
		{"dropped", func(f *fixture) { f.traces = []Trace{{ID: id, Code: 200, Dropped: true, Mid: mid}} }, 1, false, "样本有异常追踪：部分丢弃"},
		{"missing-event", func(f *fixture) { f.eventTimes = f.eventTimes[:1] }, 1, true, "事件样本时间戳未命中"},
		{"missing-events", func(f *fixture) { f.eventTimes = nil }, 2, true, "事件样本时间戳未命中"},
		{"missing-property", func(f *fixture) { f.points = f.points[:1] }, 1, true, "属性样本时间戳未命中"},
		{"resent", func(f *fixture) {
			f.eventTimes = append(f.eventTimes, f.eventTimes[0])
			f.rows[1].Resent[0] = 1
		}, 0, false, ""},
		{"replayed", func(f *fixture) {
			f.eventTimes = append(f.eventTimes, f.eventTimes[0])
			f.rows[1].Replayed[0] = 1
		}, 1, false, "事件样本重复写入"},
	} {
		for _, scenario := range []string{"smoke", "p2-tdengine-outage"} {
			t.Run(tc.name+"/"+scenario, func(t *testing.T) {
				f := newSampleFixture(t, id, scenario)
				tc.alter(f)
				r := f.check(t, Options{Kind: "uplink"}, min(3, 3*int(tc.mismatch)))
				require.Equal(t, tc.mismatch, r.Mismatch)
				require.Equal(t, tc.retry, r.retry)
				require.Equal(t, 1, r.Samples)
				require.Zero(t, r.Excluded)
				if tc.mismatch > 0 {
					require.Equal(t, tc.want, r.Issues[0].Diagnosis)
				}
			})
		}
	}
}

func TestInvalidSamples(t *testing.T) {
	f := newSampleFixture(t, "a", "smoke")
	f.samples[0].EventTimes = []int64{f.run.EndMS + ledger.Window}
	_, err := f.engine.Check(t.Context(), Options{Kind: "uplink"})
	require.ErrorContains(t, err, "事件时间越界")
	f.samples[0].ID = ""
	_, err = f.engine.Check(t.Context(), Options{Kind: "uplink"})
	require.ErrorContains(t, err, "非法上行样本")
	_, err = derive("", 0, 0)
	require.Error(t, err)
}

// 一条批量上报含两组属性与两个事件，全部落库且没有追踪，即默认产品处理成功的状态。
func newSampleFixture(t *testing.T, id, scenario string) *fixture {
	t.Helper()
	f := newFixture(t, 1)
	ms := f.run.StartMS + 100
	f.samples = []ledger.Sample{{
		DeviceID: f.id(0), ID: id, SentMS: ms + 4,
		PropertyTimes: []int64{ms, ms + 1}, EventTimes: []int64{ms + 2, ms + 3},
	}}
	f.rows[0].Acked[0], f.rows[1].Acked[0], f.rows[2].Acked[0] = 2, 2, 1
	f.points = []Point{{ms, 1}, {ms + 1, 2}}
	f.eventTimes = []int64{ms + 2, ms + 3}
	f.run.Samples, f.run.Scenario = 1, scenario
	f.initEngine(t)
	return f
}

func TestCorruptUplink(t *testing.T) {
	f := newFixture(t, 1)
	_, err := f.engine.indexRows(f.rows[:1])
	require.Error(t, err)
	_, err = f.engine.indexRows(append(f.rows, f.rows[0]))
	require.Error(t, err)
	f.rows[0].IDSteps = []uint16{1}
	_, err = f.engine.indexRows(f.rows)
	require.Error(t, err)
	f.rows[0].Kind = "unknown"
	require.False(t, validRow(&f.rows[0], f.run.StartMS, 2))
	for _, cells := range [][]Cell{
		{{"unknown", 0, 1}}, {{"a", 1, 1}}, {{"a", 0, 1}, {"a", 0, 2}}, {{"a", ledger.Window, 1}},
	} {
		require.Error(t, compareCells(&Result{}, table{"a": {}}, cells, 0, 1, 0))
	}
}
