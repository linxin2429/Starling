package server

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/alarm/conf"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func TestRPCBudget(t *testing.T) {
	a, b := testutil.New(), testutil.New()
	budget := newRPCBudget()
	report := &grpc.UnaryServerInfo{FullMethod: v1.AlarmService_GetAlarmStatistics_FullMethodName}
	signal := &grpc.UnaryServerInfo{FullMethod: v1.InternalService_ApplySignal_FullMethodName}
	echo := func(_ context.Context, req any) (any, error) { return req, nil }
	_, err := budget.authorized(t.Context(), nil, report, echo)
	require.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err))
	var nested grpc.UnaryHandler
	nested = func(ctx context.Context, req any) (any, error) {
		_, ok := ctx.Deadline()
		require.True(t, ok)
		if len(budget.general) == 1 {
			return budget.authorized(ctx, req, report, nested)
		}
		_, err := budget.authorized(ctx, nil, report, echo)
		require.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err))
		return budget.authorized(principal.WithPrincipal(ctx, b.User), req, report, echo)
	}
	response, err := budget.authorized(a.Context(t), "value", report, nested)
	require.NoError(t, err)
	require.Equal(t, "value", response)
	require.Empty(t, budget.reports)
	for range cap(budget.general) {
		budget.general <- struct{}{}
	}
	canceled, cancel := context.WithCancel(a.Context(t))
	cancel()
	_, err = budget.authorized(canceled, nil, report, echo)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, budget.reports)
	// 统计槽位耗尽后，信号仍能用独立限额继续进入。
	input := &v1.ApplySignalRequest{TenantId: a.User.TenantID}
	response, err = budget.authorized(a.Context(t), input, signal, echo)
	require.NoError(t, err)
	require.Same(t, input, response)
	require.Empty(t, budget.signals)
}

func TestMaintenanceCutoff(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want bool
	}{
		{[]string{db.MigrateUp}, true},
		{[]string{db.MigrateUpTo, "20261227131400"}, false},
		{[]string{db.MigrateUpTo, "20261227131500"}, true},
		{[]string{db.MigrateUpTo, "20261227131700"}, true},
		{[]string{"status"}, false},
	} {
		ok, err := needsMaintenance(t.Context(), nil, tc.args)
		require.NoError(t, err)
		require.Equal(t, tc.want, ok)
	}
	_, err := needsMaintenance(t.Context(), nil, []string{db.MigrateUpTo, "bad"})
	require.Error(t, err)
	require.Error(t, RunMigrate(t.Context(), &conf.Migration{}, []string{db.MigrateUp}, io.Discard))
}

func TestReadiness(t *testing.T) {
	ctx := t.Context()
	require.Error(t, Serve(ctx, "missing-alarm-conf.yaml"))
	require.Error(t, Migrate(ctx, "missing-alarm-conf.yaml", []string{db.MigrateUp}))
	cfg := conf.DefaultConfig()
	_, err := New(ctx, &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.Error(t, err)
	ready := make(chan struct{})
	called := false
	checker := subscriptionCheck(health.Func("nats", func(context.Context) error { called = true; return io.EOF }), ready)
	require.Error(t, checker.Check(ctx))
	require.False(t, called)
	close(ready)
	require.ErrorIs(t, checker.Check(ctx), io.EOF)
	require.True(t, called)
}

type oneClaim struct {
	biz.Store
	calls  int
	cancel context.CancelFunc
}

func (c *oneClaim) Claim(ctx context.Context, now time.Time, lease time.Duration, _ int) ([]biz.Work, error) {
	c.calls++
	if c.calls > 1 {
		c.cancel()
		return nil, context.Canceled
	}
	return c.Store.Claim(ctx, now, lease, 1)
}

func TestWorker(t *testing.T) {
	f := testutil.New()
	cfg := conf.DefaultConfig()
	a, err := app.New(t.Context(), cfg.App, app.WithClock(f.Clock), app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	defer func() { require.NoError(t, a.Close(t.Context())) }()
	w := wiring{app: a, cfg: &cfg, engine: f.Engine}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d := f.Definition()
	d.Escalations = []biz.Escalation{{Offset: time.Minute, Route: biz.Route{ID: idgen.NewString(), Revision: 1}}}
	r := f.Create(t, biz.Policy, d)
	_, err = f.Engine.Publish(f.Context(t), f.Command(r.ID, "policy", "published"), biz.Publication{Kind: r.Kind, Expected: r.Revision})
	require.NoError(t, err)
	claim := &oneClaim{Store: f.Memory, cancel: cancel}
	f.Engine.Store = claim
	require.NoError(t, w.work(ctx))
	require.Equal(t, 2, claim.calls)
	f.Engine.Store = f.Memory
	f.Drain(t)
	r = f.Memory.Configs[r.ID]
	require.Equal(t, biz.Active, r.Status)
	f.Apply(t, f.Signal(r, 1, biz.Raise))
	jobs, err := f.Engine.Claim(t.Context())
	require.NoError(t, err)
	for _, batch := range workBatches(jobs, cfg.Timer.BatchSize) {
		w.runBatch(t.Context(), batch)
	}
	require.Len(t, f.Schedules, 1)
	require.Len(t, f.Memory.Notices, 1)
	w.runBatch(t.Context(), []biz.Work{{Kind: biz.SealBucket, TenantID: f.User.TenantID, TargetID: idgen.NewString()}})
}

func TestTenantSignalBudget(t *testing.T) {
	budget := newRPCBudget()
	signal := &grpc.UnaryServerInfo{FullMethod: v1.InternalService_ApplySignal_FullMethodName}
	a := &v1.ApplySignalRequest{TenantId: idgen.NewString()}
	b := &v1.ApplySignalRequest{TenantId: idgen.NewString()}
	var nested grpc.UnaryHandler
	echo := func(_ context.Context, req any) (any, error) { return req, nil }
	nested = func(ctx context.Context, req any) (any, error) {
		if len(budget.signals) < 8 {
			return budget.authorized(ctx, req, signal, nested)
		}
		_, err := budget.authorized(ctx, a, signal, echo)
		require.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err))
		return budget.authorized(ctx, b, signal, echo)
	}
	response, err := budget.authorized(t.Context(), a, signal, nested)
	require.NoError(t, err)
	require.Same(t, b, response)
	require.Empty(t, budget.signals)
	require.Empty(t, budget.writes)
}
