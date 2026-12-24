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
	for _, tc := range []struct {
		code int
		want string
	}{
		{0, "没有进入 processor"}, {400, "处理失败"}, {200, "没有写入"},
	} {
		if tc.code != 0 {
			f.traces = []Trace{{ID: "abc-4", Code: tc.code, Mid: idgen.NewString()}}
		}
		issue := f.check(t, opts, 3).Issues[0]
		require.EqualValues(t, 2, issue.Seq)
		require.Equal(t, "abc-4", issue.ID)
		require.Equal(t, tc.want, issue.Diagnosis)
	}
	u.Acked[0] = 1
	f.rows[1].Acked[0] = 1
	mid := idgen.New()
	f.traces = []Trace{
		{Method: "thing.property.post", ID: "abc-1", Code: 200, Events: 1},
		{Method: "thing.event.sample.post", ID: "blk", Code: 200, Duplicate: true},
		{Method: "thing.batch.post", ID: "abc-4", Code: 200, Events: 2, Mid: mid.String()},
	}
	issue := f.check(t, opts, 3).Issues[0]
	require.Equal(t, idgen.Derive(mid, 1).String(), issue.Mid)
	require.Equal(t, "abc-4", issue.ID)
}

func TestSamples(t *testing.T) {
	f := newFixture(t, 1)
	id := f.id(0)
	ms := f.run.StartMS + 100
	mid := idgen.New()
	f.samples = []ledger.Sample{{DeviceID: id, ID: "a", SentMS: ms + 2, PropertyTimes: []int64{ms, ms + 1}, EventTimes: []int64{ms + 2}}}
	opts := Options{Kind: "uplink"}
	f.run.Samples = 1
	f.initEngine(t)
	f.check(t, opts, 3)
	f.traces = []Trace{{ID: "a", Code: 200, Events: 3, Mid: mid.String()}}
	result := f.check(t, opts, 3)
	require.EqualValues(t, 3, result.Mismatch)
	f.points = []Point{{ms, 1}, {ms + 1, 2}}
	f.events[idgen.Derive(mid, 2).String()] = 1
	require.Equal(t, 1, f.check(t, opts, 0).Samples)
	f.run.Scenario = "p2-tdengine-outage"
	f.rows[0].Acked[0], f.rows[1].Acked[0], f.rows[2].Acked[0] = 2, 1, 1
	f.initEngine(t)
	f.traces = nil
	require.EqualValues(t, 1, f.check(t, opts, 0).Excluded)
	f.samples[0].ID = ""
	_, err := f.engine.Check(t.Context(), opts)
	require.Error(t, err)
	_, err = derive("", 0, 0)
	require.Error(t, err)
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
