package analytics

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type fixture struct {
	service       *Service
	device        query.Device
	actor         query.Actor
	proof         coverage.Snapshot
	rows          map[string][]Sample
	err, proofErr error
	change        int
	scanned       int64
}

func second(n int64) time.Time        { return time.Unix(n, 0).UTC() }
func interval(a, b int64) query.Range { return query.Range{Start: second(a), End: second(b)} }

func setup(t *testing.T) *fixture {
	d := query.Device{Target: query.Target{DeviceID: idgen.New(), ProductID: idgen.New()}, CreatedAt: second(-100)}
	f := &fixture{
		device: d, actor: query.Actor{TenantID: idgen.New(), Scope: query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true}},
		rows: map[string][]Sample{},
		proof: coverage.Snapshot{
			CompleteFrom: second(-100), Revision: 7, ModelVersion: 1, Epoch: idgen.New(),
			Databases: []route.Database{{Name: "old", KeepDays: 30}, {Name: "new", KeepDays: 90}},
		},
	}
	clk := clock.NewFake(second(200))
	v := query.NewVisibility(f, time.Second, clk)
	t.Cleanup(v.Close)
	executor := query.NewExecutor(8, 4, query.NewBreaker(query.BreakerOptions{Clock: clk, Failures: 2}), nil)
	t.Cleanup(executor.Close)
	f.service = &Service{
		Source: f, Proofs: f, Store: f,
		Query:   &query.Service{Executor: executor, Clock: clk, Visibility: v, Routes: f, Catalog: f},
		Scanned: func(_ context.Context, _ string, n int64) { f.scanned = n },
	}
	return f
}

func (f *fixture) Lookup(context.Context, query.Actor, []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	panic("不能回退到弱校验")
}

func (f *fixture) CurrentTargets(context.Context, query.Actor, query.Selection) (query.TargetPage, error) {
	return query.TargetPage{Items: []query.Device{f.device}}, nil
}

func (f *fixture) Databases(context.Context, uuid.UUID) ([]route.Database, error) {
	return f.proof.Databases, nil
}

func (f *fixture) Resolve(context.Context, schema.Key) (*schema.Storage, error) {
	return &schema.Storage{Version: 1}, nil
}

func (f *fixture) Model(context.Context, schema.Key, int64) (*tsl.Model, error) {
	return &tsl.Model{
		Properties: []tsl.Property{{Identifier: "level", DataType: tsl.DataType{Type: tsl.TypeInt}}},
		Events:     []tsl.Event{{Identifier: "start"}}, Modules: []tsl.Module{{Identifier: "m", Events: []tsl.Event{{Identifier: "stop"}}}},
	}, nil
}

func (f *fixture) Directory(context.Context, uuid.UUID, uuid.UUID) (schema.Directory, error) {
	return schema.Directory{"level": {ID: "level", Columns: []schema.Field{{Name: "c_level", Type: tsl.TypeInt}}}}, nil
}

func (f *fixture) Coverage(context.Context, coverage.Request) (coverage.Snapshot, error) {
	p := f.proof
	if f.change > 0 {
		f.change--
		f.proof.Revision++
	}
	return p, f.proofErr
}

func (f *fixture) Samples(_ context.Context, r SampleRead, _ query.Pending) ([]Sample, error) {
	var rows []Sample
	for _, x := range f.rows[r.Database.Name] {
		if x.TS.Before(r.Start) || !x.TS.Before(r.End) || !r.After.TS.IsZero() && compare(x.Cursor, r.After) <= 0 {
			continue
		}
		rows = append(rows, x)
	}
	if !r.Ascending {
		slices.Reverse(rows)
	}
	return rows[:min(r.Limit, len(rows))], f.err
}

func (f *fixture) state() StateRequest {
	return StateRequest{Actor: f.actor, DeviceID: f.device.DeviceID, StateParams: StateParams{
		Range: interval(0, 60), Path: "level", Running: []string{"1"}, Gap: 15 * time.Second, Size: 2, Step: 1,
	}}
}

func (f *fixture) grid() GridRequest {
	return GridRequest{
		Actor: f.actor, IDs: []uuid.UUID{f.device.DeviceID}, ProductID: f.device.ProductID,
		Paths: []string{"level"}, Grid: Grid{Range: interval(0, 30), Step: 10 * time.Second, Gap: 20 * time.Second, Mode: Linear},
	}
}

func point(ts, value int64) Sample { return Sample{Cursor: query.Cursor{TS: second(ts)}, Value: value} }

func evidence(ts int64, v any, epoch, rank int64) Sample {
	return Sample{Cursor: query.Cursor{TS: second(ts), MID: idgen.New()}, Value: v, Epoch: epoch, Rank: rank}
}

func TestStateVector(t *testing.T) {
	f := setup(t)
	f.rows["old"] = []Sample{point(-5, 1), point(10, 1), point(40, 1)}
	f.rows["new"] = []Sample{point(10, 0), point(20, 0), point(60, 0)}
	r := f.state()
	out, err := f.service.Analyze(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, out.Segments, 5)
	require.Equal(t, Segment{Value: int64(1), Start: 0, End: 10000, Carried: true}, out.Segments[0])
	require.Equal(t, Segment{Value: int64(0), Start: 10000, End: 35000, Count: 2}, out.Segments[1])
	require.Equal(t, []Total{{int64(1), 25000}, {int64(0), 25000}}, out.Totals)
	require.EqualValues(t, 25000, out.Running)
	require.EqualValues(t, 25000, out.Stopped)
	require.EqualValues(t, 10000, out.Unknown)
	require.Len(t, out.Transitions, 1)
	require.Equal(t, []CountWindow{{Start: 10000, End: 20000, Last: int64(0), Frequencies: []Frequency{{int64(0), 2}}}}, out.Windows)
	require.EqualValues(t, 5, f.scanned)
	f.proof.CompleteFrom = second(-4)
	out, err = f.service.Analyze(t.Context(), r)
	require.NoError(t, err)
	require.True(t, out.LookbackClipped)
	require.Empty(t, out.Transitions)
	f.rows = nil
	out, err = f.service.Analyze(t.Context(), r)
	require.NoError(t, err)
	require.EqualValues(t, 60000, out.Unknown)
	require.Empty(t, out.Totals)
}

func TestConnectivityPrefixAndCorrections(t *testing.T) {
	f := setup(t)
	r := f.state()
	r.StateParams = StateParams{Range: interval(100, 110), Connectivity: true, Gap: 10 * time.Second}
	f.rows["old"] = []Sample{evidence(100, "OFFLINE", 11, 3), evidence(102, "ONLINE", 12, 1), evidence(102, "SLEEP", 12, 2)}
	out, err := f.service.Analyze(t.Context(), r)
	require.NoError(t, err)
	require.False(t, out.Prefix.Verified)
	require.EqualValues(t, 10000, out.Unknown)
	require.Zero(t, f.scanned)
	f.proof.Prefix = coverage.Prefix{Verified: true, Epoch: 12, Rank: 1, EffectiveAt: second(89), CutAt: second(95)}
	out, err = f.service.Analyze(t.Context(), r)
	require.NoError(t, err)
	require.True(t, out.Prefix.Verified)
	require.EqualValues(t, 2000, out.Unknown)
	require.Empty(t, out.Transitions)
	require.Equal(t, "SLEEP", out.Segments[1].Value)
	st := f.service.stream(second(200))
	read := DeviceRead(f.actor.TenantID, f.device.Target, interval(95, 105), schema.Field{})
	read.Source = coverage.Status
	prefix, err := st.FoldPrefix(t.Context(), read, f.proof)
	require.NoError(t, err)
	require.Equal(t, second(102), prefix.EffectiveAt)
	require.EqualValues(t, 2, prefix.Rank)
	f.proof.Prefix = prefix
	_, err = f.service.Analyze(t.Context(), r)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}

func TestEventsAndWindowBoundaries(t *testing.T) {
	f := setup(t)
	r := f.state()
	r.StateParams = StateParams{Range: interval(0, 60), StartEvent: "start", StopEvent: "m:stop", Gap: time.Minute, Size: 2, Step: 1}
	f.rows["new"] = []Sample{
		evidence(-2, true, 0, 0), evidence(0, false, 0, 0), evidence(0, true, 0, 0),
		evidence(5, false, 0, 0), evidence(6, true, 0, 0),
	}
	out, err := f.service.Analyze(t.Context(), r)
	require.NoError(t, err)
	require.Len(t, out.Windows, 2)
	require.EqualValues(t, 1, out.Windows[1].Changes)
	require.EqualValues(t, 6000, out.Stopped)
	require.Len(t, out.Transitions, 2)
	require.Zero(t, out.Transitions[0].TS)
	require.EqualValues(t, 2, out.Segments[0].Count)
	r.StopEvent = "missing"
	_, err = f.service.Analyze(t.Context(), r)
	require.Error(t, err)
}
