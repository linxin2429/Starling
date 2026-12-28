package ingest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func TestQualifiedSparseRows(t *testing.T) {
	t.Parallel()
	p, m, c := fixture()
	m.Source = &Source{Epoch: idgen.New(), Partition: 0, Sequence: 9}
	at := m.At
	m.Points = []Point{
		{ID: "Sys:Data", Time: at, Eligible: new(true), Value: JSON(`{"High":1.5,"Age":60,"Flag":false,"Text":"abc"}`)},
		{ID: "Sys:Data", Time: at.Add(time.Microsecond), Eligible: new(true), Value: JSON(`{"High":11.5}`)},
		{ID: "Temp", Time: at, Eligible: new(false), Value: 99.5},
		{ID: "flag", Time: at, Eligible: new(true), Value: true},
		{ID: "count", Time: at, Value: int64(7)},
		{ID: "text", Time: at, Eligible: new(true), Value: "abc"},
	}
	other := m
	other.Mid = idgen.New()
	other.Source = &Source{Epoch: m.Source.Epoch, Partition: 1, Sequence: 10}
	other.Points = []Point{{ID: "Temp", Time: at, Eligible: new(true), Value: 12.5}}
	rows, results := p.Prepare(t.Context(), []Message{m, other})
	require.NoError(t, results[0].Err)
	require.NoError(t, results[1].Err)
	require.Equal(t, []time.Time{m.Received, m.Received}, c.times)
	merged := Merge(rows)
	require.Len(t, merged, 4)
	mirrors := make([]Row, 0, 2)
	for i := range merged {
		if merged[i].Target.IsMirror() {
			mirrors = append(mirrors, merged[i])
		}
	}
	require.Len(t, mirrors, 2)
	require.Equal(t, m.Mid, mirrors[0].Mid)
	require.Equal(t, other.Mid, mirrors[1].Mid)
	require.Equal(t, map[string]any{
		"c_sys__data__age": int64(60), "c_sys__data__high": 11.5,
		"source_partition": int32(0), "source_seq": int64(9), "mid": idgen.Compact(m.Mid), "receive_time": m.Received,
	}, mirrors[0].Values)
	require.Equal(t, 12.5, mirrors[1].Values["c_temp"])
	require.Equal(t, int32(1), mirrors[1].Values["source_partition"])
	require.NotContains(t, mirrors[1].Values, "c_sys__data__age")
}

func TestQualificationConflict(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*Message, *catalog){
		"mismatch": func(m *Message, _ *catalog) { m.Points[1].Eligible = new(false) },
		"missing":  func(m *Message, _ *catalog) { m.Points[0].Eligible = nil },
		"backfill": func(m *Message, _ *catalog) { m.Backfill = true },
		"future":   func(m *Message, _ *catalog) { m.Points[0].Time = m.Received.Add(time.Millisecond) },
		"source":   func(m *Message, _ *catalog) { m.Source.Sequence = 0 },
		"model": func(m *Message, c *catalog) {
			v := c.dir["count"]
			v.CompatibleSince = m.Version + 1
			c.dir["count"] = v
		},
		"frozen": func(_ *Message, c *catalog) { v := c.dir["count"]; v.Frozen = true; c.dir["count"] = v },
	} {
		t.Run(name, func(t *testing.T) {
			p, m, c := fixture()
			m.Source = &Source{Epoch: idgen.New(), Sequence: 1}
			m.Points = []Point{
				{ID: "count", Time: m.At, Value: int64(1), Eligible: new(true)},
				{ID: "count", Time: m.At, Value: int64(2), Eligible: new(true)},
			}
			change(&m, c)
			rows, res := p.Prepare(t.Context(), []Message{m})
			require.Empty(t, rows)
			require.ErrorIs(t, res[0].Err, ErrInvalid)
		})
	}
}

func TestQualifiedHalfWrite(t *testing.T) {
	t.Parallel()
	for _, mirror := range []bool{false, true} {
		w, ms := writeFixture(1)
		ms[0].Source = &Source{Epoch: idgen.New(), Sequence: 1}
		ms[0].Points[0].Eligible = new(true)
		w.Sink = sinkFn(func(b Batch) (Rejected, error) {
			if b.Target.IsMirror() == mirror {
				return nil, ErrUnavailable
			}
			return nil, nil
		})
		result := w.Write(t.Context(), ms)[0]
		require.Equal(t, Retry, result.Outcome)
		require.True(t, result.Mirror)
		require.Equal(t, mirror, result.MirrorFailed)
		require.Equal(t, !mirror, result.RawFailed)
		w.Sink = sinkFn(func(Batch) (Rejected, error) { return nil, nil })
		require.Equal(t, Written, w.Write(t.Context(), ms)[0].Outcome)
	}
}

func TestPartiallyExpiredMessage(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		expired       int
		produceMirror bool
		rejectMirror  bool
	}{
		{"first", 0, false, false},
		{"last", 1, false, false},
		{"raw", 0, true, false},
		{"mirror", 1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, ms := writeFixture(2)
			ms[0].Source = &Source{Epoch: idgen.New(), Sequence: 1}
			ms[0].Points = []Point{
				{ID: "count", Time: ms[0].At.Add(-time.Second), Value: int64(1), Eligible: &tc.produceMirror},
				{ID: "count", Time: ms[0].At, Value: int64(2), Eligible: &tc.produceMirror},
			}
			w.Sink = sinkFn(func(b Batch) (Rejected, error) {
				if b.Target.IsMirror() == tc.rejectMirror {
					for i := range b.Rows {
						if b.Rows[i].At.Equal(ms[0].Points[tc.expired].Time) {
							return Rejected{i: ErrExpired}, nil
						}
					}
				}
				return nil, nil
			})
			got := w.Write(t.Context(), ms)
			require.Equal(t, []Outcome{Expired, Written}, dispositions(got))
			require.Equal(t, tc.rejectMirror, got[0].MirrorFailed)
			require.Equal(t, !tc.rejectMirror, got[0].RawFailed)
		})
	}
}

func TestArchiveImmutable(t *testing.T) {
	t.Parallel()
	p, m, c := fixture()
	p.Ops = route.Database{Name: schema.OpsDatabase, KeepDays: 400}
	item := Message{
		Device: Device{TenantID: m.TenantID}, Mid: m.Mid, RuleID: idgen.New(), Revision: 5,
		Stable: schema.RuleExec, Received: m.At, At: m.At, WireDigest: [32]byte{1}, Values: map[string]any{"state": "succeeded"},
	}
	rows, results := p.Prepare(t.Context(), []Message{item})
	require.NoError(t, results[0].Err)
	require.Len(t, rows, 1)
	require.Equal(t, item.RuleID, rows[0].RuleID)
	require.Equal(t, item.Revision, rows[0].Revision)
	require.Equal(t, schema.OpsDatabase, rows[0].Target.Database)
	require.Empty(t, c.times)
	other := item
	other.WireDigest[3] = 2
	rows, results = p.Prepare(t.Context(), []Message{item, other})
	require.Empty(t, rows)
	require.ErrorIs(t, results[0].Err, ErrInvalid)
	require.ErrorIs(t, results[1].Err, ErrInvalid)
}
