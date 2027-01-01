//go:build integration

package tdengine

import (
	"context"
	"database/sql"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

func (f queryFixture) functionTypes(t *testing.T) {
	s, a := f.service(t)
	req := query.AggregateRequest{
		Actor: a, ProductID: f.key.ProductID, DeviceIDs: []uuid.UUID{f.device}, Interval: time.Hour,
		Range: query.Range{Start: f.now, End: f.now.Add(time.Hour)},
	}
	for _, tt := range []struct {
		path         string
		value        any
		number, date bool
	}{
		{"obj.A", int64(5), true, false},
		{"Huge", int64(0), true, false},
		{"ratio", 0.0, true, false},
		{"Temp", 0.0, true, false},
		{"obj.B", true, false, false},
		{"label", "", false, false},
		{"enum", int64(0), false, false},
		{"old:time", int64(0), false, true},
	} {
		req.Paths = []string{tt.path}
		req.Functions = []query.Function{query.Count, query.First, query.Last}
		if tt.number || tt.date {
			req.Functions = append(req.Functions, query.Minimum, query.Maximum)
		}
		if tt.number {
			req.Functions = append(req.Functions, query.Average, query.Sum, query.Difference, query.Spread, query.TimeWeighted)
		}
		out, err := s.Aggregate(t.Context(), req)
		require.NoError(t, err, tt.path)
		require.Len(t, out, len(req.Functions))
		for _, series := range out {
			require.Len(t, series.Samples, 1, tt.path)
			want := tt.value
			switch series.Function {
			case query.Count:
				want = int64(0)
			case query.Average, query.Sum, query.Difference, query.Spread, query.TimeWeighted:
				want = 0.0
			case query.First, query.Last, query.Minimum, query.Maximum:
			}
			require.IsType(t, want, series.Samples[0].Value, tt.path)
		}
	}
}

// stalled 在 TDengine 已经返回一行后暂停扫描，保持真实连接与数据库工作协程，直到测试显式放行。
type stalled struct {
	Queries
	entered chan struct{}
	release chan struct{}
}

func (s stalled) Aggregate(ctx context.Context, r query.AggregateRead, p query.Pending) ([]query.Bucket, error) {
	stmt := tdx.NewQuery(r.Database.Name, "prop_"+idgen.Compact(r.ProductID)).
		Tenant(idgen.Compact(r.TenantID)).Devices(idgen.Compact(r.DeviceIDs[0])).TimeRange(r.Start, r.End).
		Select(tdx.Agg(tdx.AggCount, r.Column.Name)).Limit(1)
	return s.read(ctx, stmt, p, func(rows *sql.Rows) (query.Bucket, error) {
		var b query.Bucket
		if err := rows.Scan(&b.Count); err != nil {
			return b, err
		}
		s.entered <- struct{}{}
		<-s.release
		return b, nil
	})
}

func (f queryFixture) tenantBudget(t *testing.T) {
	s, a := f.service(t)
	s.Routes = queryRoutes{f.db}
	gate := stalled{Queries: f.Queries, entered: make(chan struct{}, 8), release: make(chan struct{})}
	s.Store = gate
	var held, success atomic.Int64
	b := query.NewBreaker(query.BreakerOptions{
		Clock: clock.Real(), Failures: 5, OpenDuration: 10 * time.Second, ProbeTimeout: time.Second,
		Probe: func(ctx context.Context) error {
			err := f.Reader.ServerStatus(ctx)
			if err == nil {
				success.Add(1)
			}
			return err
		},
	})
	ctx, stop := context.WithCancel(t.Context())
	var workers sync.WaitGroup
	workers.Go(func() { _ = b.Run(ctx) })
	t.Cleanup(func() { stop(); workers.Wait() })
	s.Executor = query.NewExecutor(8, 4, b, func(n int) { held.Add(int64(n)) })
	t.Cleanup(s.Executor.Close)
	release := sync.OnceFunc(func() { close(gate.release) })
	t.Cleanup(release)
	req := query.AggregateRequest{
		Actor: a, ProductID: f.key.ProductID, DeviceIDs: []uuid.UUID{f.device}, Interval: time.Hour,
		Paths:     []string{"Temp", "Huge", "obj.A", "obj.B", "ratio", "count", "enum", "offset", "old:time", "label"},
		Functions: []query.Function{query.Count}, Range: query.Range{Start: f.now, End: f.now.Add(time.Hour)},
	}
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	done := make(chan error, 2)
	for range 2 {
		workers.Go(func() {
			_, err := s.Aggregate(deadline, req)
			done <- err
		})
	}
	for range 8 {
		select {
		case <-gate.entered:
		case err := <-done:
			t.Fatalf("聚合过早返回: %v", err)
		}
	}
	for range 2 {
		require.ErrorIs(t, <-done, biz.ErrTimeout)
	}
	require.EqualValues(t, 8, held.Load())
	_, err := s.Aggregate(ctx, req)
	require.ErrorIs(t, err, biz.ErrRateLimited)
	require.Eventually(t, func() bool { return success.Load() > 0 }, 4*time.Second, 20*time.Millisecond)
	require.False(t, b.IsOpen())
	// 另一租户可使用同一查询池，且无法读取首个租户的记录。
	other := idgen.New()
	job := func(ctx context.Context, _ int, p query.Pending) error {
		rows, err := f.Properties(ctx, query.PropertyRead{
			Origin:  query.Origin{TenantID: other, Target: query.Target{DeviceID: f.device, ProductID: f.key.ProductID}, Database: f.db},
			Columns: schema.Directory{"Temp": f.dir["Temp"]}, Page: query.Page{Range: req.Range, Limit: 1},
		}, p)
		if len(rows) != 0 {
			return biz.ErrPermissionDenied
		}
		return err
	}
	require.NoError(t, query.FirstError(s.Executor.Run(ctx, other, 1, job)))
	release()
	require.Eventually(t, func() bool { return held.Load() == 0 }, 5*time.Second, 20*time.Millisecond)
	s.Store = f.Queries
	_, err = s.Aggregate(ctx, req)
	require.NoError(t, err)
}

type countedTargets struct {
	pid     uuid.UUID
	lookups atomic.Int64
}

func (c *countedTargets) Lookup(_ context.Context, _ query.Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error) {
	c.lookups.Add(1)
	out := make(map[uuid.UUID]uuid.UUID, len(ids))
	for _, id := range ids {
		out[id] = c.pid
	}
	return out, nil
}

// heavyBudget 验证 100 台设备的大范围聚合单租户每副本只占 1 条并发（折算 8 名额），
// 后续同类请求在可见性解析前即被拒绝，且不阻塞其他租户在真实 TDengine 上的单设备原始数据查询。
func (f queryFixture) heavyBudget(t *testing.T) {
	s, a := f.service(t)
	s.Routes = queryRoutes{f.db}
	targets := &countedTargets{pid: f.key.ProductID}
	vis := query.NewVisibility(targets, time.Second, clock.Real())
	t.Cleanup(vis.Close)
	s.Visibility = vis
	gate := stalled{Queries: f.Queries, entered: make(chan struct{}, 2), release: make(chan struct{})}
	s.Store = gate
	release := sync.OnceFunc(func() { close(gate.release) })
	t.Cleanup(release)

	devs := make([]uuid.UUID, 100)
	devs[0] = f.device
	for i := 1; i < len(devs); i++ {
		devs[i] = idgen.New()
	}
	req := query.AggregateRequest{
		Actor: a, ProductID: f.key.ProductID, DeviceIDs: devs, Interval: time.Hour,
		Paths:     []string{"Temp", "Huge"},
		Functions: []query.Function{query.Count}, Range: query.Range{Start: f.now, End: f.now.Add(time.Hour)},
	}
	ctx := t.Context()
	done := make(chan error, 1)
	go func() {
		_, err := s.Aggregate(ctx, req)
		done <- err
	}()
	select {
	case <-gate.entered:
	case err := <-done:
		t.Fatalf("重聚合过早返回: %v", err)
	}
	before := targets.lookups.Load()
	_, err := s.Aggregate(ctx, req)
	require.ErrorIs(t, err, biz.ErrRateLimited)
	require.Equal(t, before, targets.lookups.Load())

	other := query.Actor{TenantID: idgen.New(), Scope: a.Scope}
	_, err = s.Raw(ctx, query.RawRequest{
		Actor: other, DeviceID: f.device, Properties: []string{"Temp"},
		Page: query.Page{Range: req.Range, Limit: 10},
	})
	require.NoError(t, err)

	release()
	require.NoError(t, <-done)
}

type warmSnapshot map[uuid.UUID]query.Snapshot

func (v warmSnapshot) Get(context.Context, uuid.UUID, []uuid.UUID, []string) (map[uuid.UUID]query.Snapshot, error) {
	return v, nil
}

func (f queryFixture) freeze(t *testing.T) {
	s, a := f.service(t)
	s.Routes = queryRoutes{f.db}
	r := query.RawRequest{
		Actor: a, DeviceID: f.device, Properties: []string{"Temp"},
		Page: query.Page{Range: query.Range{Start: f.now, End: f.now.Add(time.Minute)}, Limit: 1},
	}
	read := func(ctx context.Context) error { _, err := s.Raw(ctx, r); return err }
	require.NoError(t, read(t.Context()))
	signal := func(sig string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		code, _, err := f.node.Container.Exec(ctx, []string{"sh", "-ec", "kill -" + sig + " $(pidof taosadapter)"})
		require.NoError(t, err)
		require.Zero(t, code)
	}
	signal("STOP")
	resume := sync.OnceFunc(func() { signal("CONT") })
	t.Cleanup(resume)
	start := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	err := read(ctx)
	cancel()
	require.ErrorIs(t, err, biz.ErrTimeout)
	require.Less(t, time.Since(start), 4*time.Second)
	s.Live = warmSnapshot{f.device: {Values: query.Samples{"Temp": {TS: f.now.UnixMilli(), Value: 0.1}}}}
	req := query.LatestRequest{Actor: a, IDs: []uuid.UUID{f.device}, Properties: []string{"Temp"}}
	ctx2, cancel2 := context.WithTimeout(t.Context(), 500*time.Millisecond)
	got, err := s.Latest(ctx2, req)
	cancel2()
	require.NoError(t, err)
	require.False(t, got.Items[0].Complete)
	require.Equal(t, 0.1, got.Items[0].Values["Temp"].Value)
	resume()
	require.NoError(t, read(t.Context()))
	got, err = s.Latest(t.Context(), req)
	require.NoError(t, err)
	require.True(t, got.Items[0].Complete)
	require.Equal(t, 0.3, got.Items[0].Values["Temp"].Value)
}
