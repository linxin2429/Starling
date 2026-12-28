package rollup

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type failedCount struct {
	*scheduleFixture
	cause            error
	retried, restart bool
}

func (f *failedCount) CurrentTargets(_ context.Context, _ query.Actor, _ query.Selection) (query.TargetPage, error) {
	return query.TargetPage{}, fmt.Errorf("成员解析: %w", f.cause)
}

func (f *failedCount) RetryCount(_ context.Context, _ Plan, restart bool) error {
	f.retried, f.restart = true, restart
	return nil
}

func TestRollupRetryCounting(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, token string
		cause       error
		restart     bool
	}{
		{"invalid", "old", pagination.ErrInvalidPageToken, true},
		{"unavailable", "valid", biz.ErrUnavailable, false},
		{"first", "", pagination.ErrInvalidPageToken, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fixture, p := newSchedule(t, "")
			f := &failedCount{scheduleFixture: fixture, cause: tc.cause}
			f.w.Plan.CountToken = tc.token
			v := query.NewVisibility(f, time.Second, f.clock)
			t.Cleanup(v.Close)
			p.Access.Visibility, p.Store = v, f
			err := p.Reconcile(t.Context(), f.schedule.TenantID)
			require.ErrorIs(t, err, tc.cause)
			require.True(t, f.retried)
			require.Equal(t, tc.restart, f.restart)
			require.Equal(t, 1, f.arranged)
			require.Zero(t, f.counted)
		})
	}
}

type rollupSampleStore struct {
	start   time.Time
	rows    map[string][]int64
	reads   []query.Range
	failure error
}

func (s *rollupSampleStore) Samples(_ context.Context, r analytics.SampleRead, _ query.Pending,
) ([]analytics.Sample, error) {
	s.reads = append(s.reads, r.Range)
	if s.failure != nil {
		return nil, s.failure
	}
	var rows []analytics.Sample
	for _, at := range s.rows[r.Database.Name] {
		ts := s.start.Add(time.Duration(at) * time.Millisecond)
		if ts.Before(r.Start) || !ts.Before(r.End) || !ts.After(r.After.TS) {
			continue
		}
		v := at
		if r.Database.Name == "d90" {
			v += 100
		}
		rows = append(rows, analytics.Sample{TS: ts, Value: v})
		if len(rows) == r.Limit {
			break
		}
	}
	return rows, nil
}

func TestRollupOverlapSplits(t *testing.T) {
	t.Parallel()
	f := build(t)
	dbs := f.proof.Databases
	start := f.w.Start
	store := &rollupSampleStore{start: start, rows: map[string][]int64{
		"d30": {0, 1, 2, 3},
		"d90": {1, 2, 4, 11},
	}}
	read := analytics.DeviceRead(f.w.Plan.Grant.TenantID, f.device.Target,
		query.Range{Start: start, End: start.Add(12 * time.Millisecond)}, schema.Field{})
	stream := analytics.Stream{Store: store, Executor: f.q.Executor, Limit: 4, Now: f.clock.Now()}
	parts := []analytics.Metric{{Count: 4}, {Count: 4}}
	got, err := mergeSamples(t.Context(), stream, read, dbs, parts)
	require.NoError(t, err)
	// 估计每 6 ms 四行，首片实际七行，必须再切。两次重复仅取新路由非空值。
	require.EqualValues(t, 6, got.Count)
	require.EqualValues(t, 0+101+102+3+104+111, got.Total())
	require.Equal(t, start.UnixMilli(), got.FirstTS)
	require.Equal(t, start.UnixMilli()+11, got.LastTS)
	require.Equal(t, int64(0), got.First)
	require.Equal(t, int64(111), got.Last)
	require.Greater(t, len(store.reads), 4)
	require.Equal(t, 6*time.Millisecond, store.reads[0].End.Sub(start))
	for _, piece := range store.reads {
		require.True(t, piece.Start.Before(piece.End))
		require.False(t, piece.Start.Before(start))
		require.False(t, piece.End.After(read.End))
		require.Zero(t, piece.End.Nanosecond()%1e6)
	}
	store.failure = biz.ErrUnavailable
	_, err = mergeSamples(t.Context(), stream, read, dbs, parts)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	store.failure, store.rows = nil, nil
	_, err = mergeSamples(t.Context(), stream, read, dbs, parts)
	require.ErrorIs(t, err, ErrIntegrity)
	stream.Limit = 0
	_, err = mergeSamples(t.Context(), stream, read, dbs, parts)
	require.ErrorIs(t, err, ErrIntegrity)
}

func TestRollupEmptyCanBeStale(t *testing.T) {
	t.Parallel()
	device, generation := idgen.New(), idgen.New()
	cell := Cell{generation, device, "p"}
	f := &Frame{
		GenerationID: generation, Revision: 2, Paths: []string{"p"}, State: "published",
		Members: map[uuid.UUID]bool{device: true},
	}
	rows := map[Cell]analytics.Metric{cell: {}}
	require.Equal(t, Empty, classify(f, cell, rows).Quality)
	f.Stale, f.State = true, "reading"
	p := classify(f, cell, rows)
	require.Equal(t, Stale, p.Quality)
	require.True(t, p.Recomputing)
	require.Zero(t, p.Metric.Count)
	f.Stale, f.State = false, "gap"
	require.Equal(t, Stale, classify(f, cell, rows).Quality)
	require.Equal(t, Gap, classify(f, cell, nil).Quality)
	delete(f.Members, device)
	require.Equal(t, NotCovered, classify(f, cell, nil).Quality)
}

func TestRollupMissedMidnight(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 4, 1, 17, 0, 0, time.UTC)
	day := at.Truncate(24 * time.Hour)
	plan := Plan{
		DayStart: day.Add(-48 * time.Hour), DayThrough: day.Add(-24 * time.Hour),
		HourStart: day.Add(-48 * time.Hour), HourThrough: day.Add(-time.Hour),
	}
	targets, hours, days := plan.Advance(at)
	require.Len(t, targets, 5)
	require.Equal(t, day.Add(-48*time.Hour), targets[3].Start)
	require.Equal(t, day.Add(-24*time.Hour), targets[4].Start)
	require.Equal(t, day, days)
	plan.HourThrough, plan.DayThrough = hours, days
	targets, _, _ = plan.Advance(at.Add(time.Hour))
	require.Len(t, targets, 3)
}
