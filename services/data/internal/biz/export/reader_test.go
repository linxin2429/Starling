package export

import (
	"context"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type sourceTest struct {
	query.Store
	query.Targets
	s      Selection
	actor  query.Actor
	reader Reader
	epoch  uuid.UUID
}

func readerTest(t *testing.T) *sourceTest {
	t.Helper()
	now := time.Unix(1800000000, 0).UTC().Truncate(time.Hour)
	clk := clock.NewFake(now)
	f := &sourceTest{
		s: Selection{
			Format: CSV, ProductID: idgen.New(), Devices: []uuid.UUID{idgen.New()}, Paths: []string{"p"},
			Range: query.Range{Start: now.Add(-time.Hour), End: now}, TimeZone: "UTC",
			GapNanos: time.Hour.Nanoseconds(), StepNanos: time.Minute.Nanoseconds(), Mode: analytics.Linear,
			IntervalNanos: time.Minute.Nanoseconds(), Functions: []query.Function{query.Average},
			Granularity: "hour",
		},
		epoch: idgen.New(),
		actor: query.Actor{TenantID: idgen.New(), Scope: query.Scope{
			RequireCurrent: true,
			DataScope:      principal.ScopeAll,
		}},
	}
	v := query.NewVisibility(f, time.Second, clk)
	ex := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: clk, Failures: 10}), nil)
	t.Cleanup(v.Close)
	t.Cleanup(ex.Close)
	q := &query.Service{Clock: clk, Visibility: v, Executor: ex, Routes: f, Catalog: f, Store: f, MaxBytes: 4 << 20}
	f.reader = Reader{
		Query: q, Analytics: &analytics.Service{Query: q, Source: f, Proofs: f, Store: f},
		Rollups: rollup.Reader{Query: q, Pointers: f},
	}
	return f
}

func (f *sourceTest) CurrentTargets(context.Context, query.Actor, query.Selection) (query.TargetPage, error) {
	return query.TargetPage{Items: []query.Device{{Target: query.Target{
		DeviceID:  f.s.Devices[0],
		ProductID: f.s.ProductID,
	}}}}, nil
}

func (f *sourceTest) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return []route.Database{{Name: "iot", KeepDays: 30}}, nil
}

func (f *sourceTest) Directory(context.Context, uuid.UUID, uuid.UUID) (schema.Directory, error) {
	return schema.Directory{"p": {ID: "p", Columns: []schema.Field{{Name: "c_p", Type: tsl.TypeLong}}}}, nil
}

func (f *sourceTest) Resolve(context.Context, schema.Key) (*schema.Storage, error) {
	return &schema.Storage{Version: 1}, nil
}

func (f *sourceTest) Model(context.Context, schema.Key, int64) (*tsl.Model, error) {
	return &tsl.Model{Properties: []tsl.Property{{
		Identifier: "p",
		DataType:   tsl.DataType{Type: tsl.TypeLong},
	}}}, nil
}

func (f *sourceTest) Coverage(ctx context.Context, _ coverage.Request) (coverage.Snapshot, error) {
	dbs, err := f.Databases(ctx, f.actor.TenantID)
	return coverage.Snapshot{
		Epoch: f.epoch, CompleteFrom: f.s.Start, ModelVersion: 1, Revision: 1,
		Databases: dbs,
	}, err
}

func (f *sourceTest) Samples(_ context.Context, r analytics.SampleRead, _ query.Pending) ([]analytics.Sample,
	error,
) {
	rows := []analytics.Sample{}
	for i := range 2 {
		at := f.s.Start.Add(time.Duration(i) * time.Minute)
		if at.Before(r.Start) || !at.Before(r.End) {
			continue
		}
		rows = append(rows, analytics.Sample{Cursor: query.Cursor{TS: at}, Value: int64(i)})
	}
	if !r.Ascending {
		slices.Reverse(rows)
	}
	return rows, nil
}

func (f *sourceTest) Properties(context.Context, query.PropertyRead, query.Pending) ([]query.Record, error) {
	return []query.Record{{TS: f.s.Start.UnixMilli(), Values: map[string]any{"p": query.JSON(`{"n":9007199254740993}`)}}}, nil
}

func (f *sourceTest) Aggregate(context.Context, query.AggregateRead, query.Pending) ([]query.Bucket, error) {
	return []query.Bucket{{DeviceID: f.s.Devices[0], TS: f.s.Start.UnixMilli(), Count: 2, Sum: 9}}, nil
}

func (f *sourceTest) Logs(_ context.Context, r query.LogRead, _ query.Pending) ([]query.Entry, error) {
	row := query.Entry{DeviceID: f.s.Devices[0], Kind: r.Kind, Cursor: query.Cursor{TS: f.s.Start, MID: idgen.New()}}
	if r.Kind == query.EventLog {
		row.Event = &query.Event{ID: "start", Level: "info", Params: "sensitive"}
	} else {
		row.Status = &query.Status{State: "online", Epoch: 5, Reason: "connected", Protocol: "sensitive"}
	}
	return []query.Entry{row}, nil
}

func (f *sourceTest) Capture(_ context.Context, r rollup.Request) (rollup.CatalogSnapshot, error) {
	if r.End.Sub(r.Start) > time.Hour {
		return rollup.CatalogSnapshot{}, biz.ErrRosterBudgetExceeded
	}
	return rollup.CatalogSnapshot{Frames: []rollup.Frame{{Start: r.Start}}}, nil
}

func (f *sourceTest) Verify(context.Context, rollup.Request, rollup.CatalogSnapshot) error {
	return nil
}

func TestPageSelectors(t *testing.T) {
	f := readerTest(t)
	for _, src := range []string{Raw, Event, Status} {
		s := f.s
		s.Source = src
		if src != Raw {
			s.Paths = nil
		}
		_, err := f.reader.Validate(t.Context(), f.actor, s)
		require.NoError(t, err)
		var out []string
		more, err := f.reader.Page(t.Context(), f.actor, s, Position{After: query.Cursor{TS: s.Start}}, 10,
			func(k query.Cursor, row []string) error {
				out = row
				require.Equal(t, s.Start, k.TS)
				return nil
			})
		require.NoError(t, err)
		require.False(t, more)
		require.Len(t, out, len(s.header()))
		require.NotContains(t, strings.Join(out, ","), "sensitive")
		if src == Raw {
			require.Contains(t, out[2], "9007199254740993")
		}
		require.Len(t, s.permissions(Create), 2)
	}
}

func TestSeriesSelectors(t *testing.T) {
	f := readerTest(t)
	for _, src := range []string{Aggregate, State, Interpolation, Rollup} {
		t.Run(src, func(t *testing.T) {
			s := f.s
			s.Source = src
			if src == State {
				s.Path = "p"
				s.Paths = nil
			}
			if src == Rollup {
				s.Start = s.Start.Add(-2 * time.Hour)
			}
			_, err := f.reader.Validate(t.Context(), f.actor, s)
			require.NoError(t, err)
			var rows [][]string
			err = f.reader.Series(t.Context(), f.actor, s, Position{}, 0, func(_ int64, row []string) error {
				rows = append(rows, row)
				return nil
			})
			require.NoError(t, err)
			require.NotEmpty(t, rows)
			require.Len(t, rows[0], len(s.header()))
			switch src {
			case Aggregate:
				require.Equal(t, "AVG", rows[0][2])
				require.Equal(t, "4.5", rows[0][4])
			case State:
				require.Equal(t, "segment", rows[0][1])
				require.Contains(t, rows[2], "transition")
			case Interpolation:
				require.Equal(t, "OBSERVED", rows[0][4])
				require.Equal(t, "MISSING", rows[3][4])
			case Rollup:
				require.Len(t, rows, 3)
				require.Equal(t, "NOT_COVERED", rows[0][5])
			}
		})
	}
}

func TestExtraProjection(t *testing.T) {
	f := readerTest(t)
	p := &rollup.Point{
		TS: 100, Quality: rollup.Stale, ComputeTime: f.s.End, Revision: 2, Recomputing: true,
		Metric: analytics.Metric{Count: 1, FirstTS: 42, LastTS: 42, Integer: big.NewInt(9007199254740993)},
	}
	row := rollupRow("dev", "p", "day", p)
	require.Equal(t, "STALE", row[5])
	require.Equal(t, "9007199254740993", row[9])
	grid := gridRow("dev", "p", analytics.Point{Quality: analytics.FromLeft, Left: 12, Value: int64(42)})
	require.Equal(t, []string{"42", "PREVIOUS", "12", ""}, grid[3:])
	for _, s := range []Selection{{Source: State, Connectivity: true}, {
		Source: State, StartEvent: "a",
		StopEvent: "b",
	}} {
		require.Contains(t, s.permissions(Create), grant.State)
		require.NoError(t, stateRows(s, "dev", analytics.States{Segments: []analytics.Segment{{Start: 1, End: 3}}}, func(_ int64, row []string) error {
			require.NotEmpty(t, row[6])
			return nil
		}))
	}
}

func TestInvalidSelections(t *testing.T) {
	f := readerTest(t)
	f.s.Source = Aggregate
	for name, change := range map[string]func(*Selection){
		"submillisecond":    func(s *Selection) { s.Start = s.Start.Add(time.Nanosecond) },
		"future":            func(s *Selection) { s.End = s.End.Add(time.Millisecond) },
		"duplicate device":  func(s *Selection) { s.Devices = []uuid.UUID{s.Devices[0], s.Devices[0]} },
		"invalid fill":      func(s *Selection) { s.Fill = query.Linear + 1 },
		"empty functions":   func(s *Selection) { s.Functions = nil },
		"unknown path":      func(s *Selection) { s.Paths = []string{"absent"} },
		"raw path":          func(s *Selection) { s.Source = Raw; s.Paths = []string{"p.child"} },
		"empty raw":         func(s *Selection) { s.Source = Raw; s.Paths = nil },
		"duplicate path":    func(s *Selection) { s.Paths = []string{"p", "p"} },
		"outside retention": func(s *Selection) { s.Start = s.Start.Add(-35 * 24 * time.Hour); s.IntervalNanos = int64(time.Hour) },
		"unknown source":    func(s *Selection) { s.Source = "unsupported" },
		"unknown format":    func(s *Selection) { s.Format = "unsupported" },
	} {
		t.Run(name, func(t *testing.T) {
			s := f.s
			change(&s)
			_, err := f.reader.Validate(t.Context(), f.actor, s)
			require.Error(t, err)
		})
	}
}

type exportProof struct {
	*sourceTest
	override func(*coverage.Snapshot)
	req      coverage.Request
}

func (p *exportProof) Coverage(ctx context.Context, r coverage.Request) (coverage.Snapshot, error) {
	p.req = r
	proof, err := p.sourceTest.Coverage(ctx, r)
	if p.override != nil {
		p.override(&proof)
	}
	return proof, err
}

func TestBindWholeExportWindow(t *testing.T) {
	p := &exportProof{sourceTest: readerTest(t)}
	p.reader.Analytics.Proofs = p
	ctx := t.Context()
	for _, source := range []string{Raw, Aggregate, Interpolation, Event, Status} {
		t.Run(source, func(t *testing.T) {
			s := p.s
			s.Source = source
			if source == Event || source == Status {
				s.Paths = nil
			}
			p.override = nil
			digest, err := p.reader.Validate(ctx, p.actor, s)
			require.NoError(t, err)
			require.NotZero(t, digest)
			require.Equal(t, s.Devices, p.req.Selection.Devices)
			require.Equal(t, s.Paths, p.req.Selection.Paths)
			require.Equal(t, s.Start, p.req.Start)
			require.Equal(t, s.End, p.req.End)
			for _, change := range []func(*coverage.Snapshot){
				func(v *coverage.Snapshot) { v.Revision++ },
				func(v *coverage.Snapshot) { v.RouteRevision++ },
				func(v *coverage.Snapshot) { v.Epoch = idgen.New() },
				func(v *coverage.Snapshot) { v.ModelVersion++ },
				func(v *coverage.Snapshot) { v.RepairSeq++ },
			} {
				p.override = change
				next, err := p.reader.Validate(ctx, p.actor, s)
				require.NoError(t, err)
				require.NotEqual(t, digest, next)
			}
			p.override = func(v *coverage.Snapshot) { v.CompleteFrom = s.Start.Add(time.Millisecond) }
			_, err = p.reader.Validate(ctx, p.actor, s)
			require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
			p.override = func(v *coverage.Snapshot) { v.Databases[0].Name = "moved" }
			_, err = p.reader.Validate(ctx, p.actor, s)
			require.ErrorIs(t, err, biz.ErrUnavailable)
		})
	}
}

func TestExpandRawPaths(t *testing.T) {
	s := Selection{Source: Raw, Paths: []string{"arr", "pump:meter", "value"}}
	dir := schema.Directory{
		"arr":        {Ext: tsl.ExtJSON},
		"pump:meter": {Columns: []schema.Field{{Field: "a"}, {Field: "b"}}},
		"value":      {Columns: []schema.Field{{Name: "c_value"}}},
	}
	req := s.request(idgen.New(), dir)
	require.Equal(t, []string{"arr", "pump:meter.a", "pump:meter.b", "value"}, req.Selection.Paths)
	for _, state := range []Selection{
		{Source: State, Connectivity: true}, {Source: State, StartEvent: "go", StopEvent: "stop"},
	} {
		req = state.request(idgen.New(), nil)
		require.Empty(t, req.Selection.Paths)
		if state.Connectivity {
			require.Equal(t, coverage.Status, req.Source)
		} else {
			require.Equal(t, coverage.Event, req.Source)
		}
	}
}
