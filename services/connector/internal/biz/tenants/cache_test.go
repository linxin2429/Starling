package tenants

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type registry struct {
	mu                                  sync.Mutex
	rows                                map[uuid.UUID]biz.Tenant
	synced                              time.Time
	reads                               int
	blockRead                           <-chan struct{}
	readErr, mergeErr, markErr, lastErr error
	put                                 func([]biz.Tenant, int64) []biz.Merge
}

func (s *registry) Tenant(ctx context.Context, id uuid.UUID) (biz.Tenant, bool, error) {
	s.mu.Lock()
	s.reads++
	row, ok := s.rows[id]
	known, err := ok && !s.synced.IsZero(), s.readErr
	block := s.blockRead
	s.blockRead = nil
	s.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return biz.Tenant{}, false, ctx.Err()
		}
	}
	return row, known, err
}

func (s *registry) MergeTenants(_ context.Context, rows []biz.Tenant, maxJump int64) ([]biz.Merge, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mergeErr != nil {
		return nil, s.mergeErr
	}
	if s.put != nil {
		return s.put(rows, maxJump), nil
	}
	out := make([]biz.Merge, len(rows))
	for i, row := range rows {
		old := s.rows[row.ID]
		switch {
		case old.Version >= row.Version:
			out[i] = biz.Merge{Tenant: old, Result: biz.Older}
		case maxJump > 0 && row.Version-old.Version > maxJump:
			out[i] = biz.Merge{Tenant: old, Result: biz.RejectedJump}
		default:
			s.rows[row.ID] = row
			out[i] = biz.Merge{Tenant: row, Result: biz.Applied}
		}
	}
	return out, nil
}

func (s *registry) MarkSynced(_ context.Context, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.markErr == nil {
		s.synced = now
	}
	return s.markErr
}

func (s *registry) LastSync(context.Context) (time.Time, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.synced, s.lastErr
}

type source func(context.Context, string) ([]biz.Tenant, string, error)

func (f source) List(ctx context.Context, token string) ([]biz.Tenant, string, error) {
	return f(ctx, token)
}

type kick struct {
	id  uuid.UUID
	all bool
}

type fixture struct {
	*Cache
	reg    *registry
	prom   *prometheus.Registry
	clk    *clock.Fake
	kicks  chan kick
	tenant biz.Tenant
}

func setup() *fixture {
	clk := clock.NewFake(time.Unix(1735689600, 0))
	reg := &registry{rows: make(map[uuid.UUID]biz.Tenant)}
	kicks := make(chan kick, 20)
	callback := func(_ context.Context, id uuid.UUID, all bool) error {
		kicks <- kick{id, all}
		return nil
	}
	fetch := source(func(context.Context, string) ([]biz.Tenant, string, error) { return nil, "", nil })
	config := Config{ResyncInterval: 5 * time.Minute, MaxVersionJump: 1000}
	prom := prometheus.NewRegistry()
	cache := New(config, reg, fetch, callback, clk, telemetry.New(prom),
		telemetry.NewLogger(slog.New(slog.DiscardHandler), clk))
	return &fixture{
		Cache: cache, reg: reg, prom: prom, clk: clk, kicks: kicks,
		tenant: biz.Tenant{ID: idgen.NewV7At(clk.Now()), Enabled: true, Version: 2},
	}
}

func (f *fixture) seed() {
	f.reg.rows[f.tenant.ID] = f.tenant
	f.reg.synced = f.clk.Now()
}

func (f *fixture) start(t *testing.T) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- f.Run(ctx) }()
	synctest.Wait()
	return func() {
		cancel()
		require.NoError(t, <-done)
		require.Zero(t, f.clk.Waiters())
	}
}

func TestLookup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := setup()
	require.Equal(t, "tenant-state", f.Name())
	f.seed()
	id := f.tenant.ID
	require.Equal(t, biz.Accepted, f.Check(ctx, id))
	f.reg.rows[id] = biz.Tenant{ID: id, Version: 3}
	f.clk.Advance(5*time.Second - time.Nanosecond)
	require.Equal(t, biz.Accepted, f.Check(ctx, id))
	require.Equal(t, 1, f.reg.reads)
	f.clk.Advance(time.Nanosecond)
	require.Equal(t, biz.TenantSuspended, f.Check(ctx, id))
	require.Equal(t, 2, f.reg.reads)
	f.Invalidate()
	f.reg.readErr = errors.New("valkey unavailable")
	require.Equal(t, biz.DependencyUnavailable, f.Check(ctx, id))
	require.Empty(t, f.wake, "读错误不能触发全量对账")
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.Equal(t, biz.DependencyUnavailable, f.Check(canceled, id))
}

func TestInvalidateWhileReading(t *testing.T) {
	t.Parallel()
	for _, trigger := range []string{"kick", "sync", "event"} {
		t.Run(trigger, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				f := setup()
				f.seed()
				id := f.tenant.ID
				disabled := biz.Tenant{ID: id, Version: 3}
				release := make(chan struct{})
				f.reg.blockRead = release
				access := make(chan biz.Result, 1)
				go func() { access <- f.Check(ctx, id) }()
				synctest.Wait()
				require.Equal(t, 1, f.reg.reads)
				switch trigger {
				case "kick":
					f.reg.rows[id] = disabled
					f.Invalidate()
				case "sync":
					f.source = source(func(context.Context, string) ([]biz.Tenant, string, error) {
						return []biz.Tenant{disabled}, "", nil
					})
					require.NoError(t, f.reconcile(ctx, false))
					require.Equal(t, kick{id, false}, <-f.kicks)
				case "event":
					require.NoError(t, f.Apply(ctx, disabled))
					require.Equal(t, kick{id, true}, <-f.kicks)
				}
				close(release)
				require.Equal(t, biz.TenantSuspended, <-access)
				require.Equal(t, biz.TenantSuspended, f.Check(ctx, id))
				require.Equal(t, 2, f.reg.reads, "晚到的启用状态必须重读且不能回填")
			})
		})
	}
}

func TestApply(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := setup()
	id := f.tenant.ID
	require.NoError(t, f.Apply(ctx, f.tenant))
	require.Empty(t, f.kicks)
	require.Equal(t, 1.0, testutil.ToFloat64(f.metrics.Tenant.WithLabelValues(biz.Applied)))
	f.reg.synced = f.clk.Now()
	require.Equal(t, biz.Accepted, f.Check(ctx, id))
	disconnectErr := errors.New("node timeout")
	f.kick = func(ctx context.Context, id uuid.UUID, all bool) error {
		require.Equal(t, biz.TenantSuspended, f.Check(ctx, id), "踢线前必须先使本地缓存失效")
		require.True(t, all)
		return disconnectErr
	}
	require.ErrorIs(t, f.Apply(ctx, biz.Tenant{ID: id, Version: 3}), disconnectErr)
	require.ErrorIs(t, f.Apply(ctx, f.tenant), disconnectErr, "旧启用事件也按实际状态踢线")
	require.Equal(t, 1.0, testutil.ToFloat64(f.metrics.Tenant.WithLabelValues(biz.Older)))
	require.NoError(t, f.Apply(ctx, biz.Tenant{ID: id, Version: 4, Enabled: true}))
	require.Equal(t, biz.Accepted, f.Check(ctx, id))
	f.reg.mergeErr = errors.New("not durable")
	require.ErrorIs(t, f.Apply(ctx, f.tenant), f.reg.mergeErr)
	f.reg.mergeErr = nil
	f.reg.put = func([]biz.Tenant, int64) []biz.Merge { return nil }
	require.ErrorContains(t, f.Apply(ctx, f.tenant), "条数")
}

func TestRejectedJumpExemplar(t *testing.T) {
	t.Parallel()
	f := setup()
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3}, SpanID: trace.SpanID{4, 5, 6}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), sc)
	require.NoError(t, f.Apply(ctx, biz.Tenant{ID: f.tenant.ID, Version: 1001}))
	families, err := f.prom.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "iot_connector_tenant_state_events_total" {
			continue
		}
		require.Len(t, family.GetMetric(), 3)
		for _, m := range family.GetMetric() {
			require.Len(t, m.GetLabel(), 1)
			if m.GetLabel()[0].GetValue() != biz.RejectedJump {
				continue
			}
			require.Equal(t, 1.0, m.GetCounter().GetValue())
			labels := m.GetCounter().GetExemplar().GetLabel()
			require.Len(t, labels, 1)
			require.Equal(t, "trace_id", labels[0].GetName())
			require.Equal(t, sc.TraceID().String(), labels[0].GetValue())
			return
		}
	}
	t.Fatal("异常版本没有上报可追踪的拒绝计数")
}

func TestCoveredUntil(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := setup()
	at, err := f.CoveredUntil(ctx)
	require.NoError(t, err)
	require.True(t, at.IsZero())
	f.seed()
	at, err = f.CoveredUntil(ctx)
	require.NoError(t, err)
	require.Equal(t, f.clk.Now().Add(-time.Hour), at)
	f.reg.lastErr = errors.New("read timeout")
	at, err = f.CoveredUntil(ctx)
	require.ErrorIs(t, err, f.reg.lastErr)
	require.True(t, at.IsZero())
}
