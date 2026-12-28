package server

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/internal/biz"
)

type probe struct {
	biz.Repository
	failure error
}

func (p *probe) Ping(context.Context) error      { return p.failure }
func (p *probe) Reconcile(context.Context) error { return p.failure }

func TestControlStartRejectsUnsafeRole(t *testing.T) {
	ctx := t.Context()
	bad := conf.DefaultConfig()
	for _, cfg := range []*conf.Config{nil, {Units: "egress"}, &bad} {
		_, err := New(ctx, cfg, app.WithLogWriter(io.Discard))
		require.Error(t, err)
		_, err = Register(ctx, nil, cfg)
		require.Error(t, err)
	}
	missing := filepath.Join(t.TempDir(), "missing.yaml")
	require.Error(t, Serve(ctx, missing))
	require.Error(t, Migrate(ctx, missing, nil))
	require.Error(t, RunMigrate(ctx, &bad, []string{"partitions", "extra"}, io.Discard))
	bad.Migrate.PlatformRole = bad.Migrate.AppRole
	require.Error(t, RunMigrate(ctx, &bad, nil, io.Discard))
}

func TestInputsStopOnlyForDatabaseOutage(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	pg := &probe{}
	_, err := newInputs(nil, pg, []mq.ConsumerSpec{{}}, clk)
	require.Error(t, err)
	in, err := newInputs(nil, pg, nil, clk)
	require.NoError(t, err)
	require.Equal(t, "notify.inputs", in.Name())
	var next error
	handle := in.guard(func(context.Context, *mq.Delivery) error { return next })
	for _, result := range []error{
		nil, mq.ErrSkip, mq.Permanent(biz.ErrIntegrity),
		biz.ErrConflict, biz.ErrUnavailable,
	} {
		next = result
		require.Equal(t, result, handle(ctx, nil))
		require.NoError(t, in.Check(ctx))
	}
	next = biz.ErrUnavailable
	pg.failure = errors.New("pg offline")
	for range 2 {
		held := handle(ctx, nil)
		require.ErrorIs(t, held, biz.ErrUnavailable)
		require.IsType(t, mq.Hold(next), held)
		require.Error(t, in.Check(ctx))
		in.resume(ctx)
		require.Error(t, in.Check(ctx))
	}
	pg.failure = nil
	in.resume(ctx)
	require.NoError(t, in.Check(ctx))
	in.resume(ctx)
	stop, cancel := context.WithCancel(ctx)
	cancel()
	require.NoError(t, in.Run(stop))
}

func TestDispatchTracing(t *testing.T) {
	for _, method := range []string{
		v1.InternalService_ArmDispatch_FullMethodName,
		v1.InternalService_ReportDispatch_FullMethodName,
		v1.InternalService_GetDispatchMaterial_FullMethodName,
		v1.InternalService_GetRoute_FullMethodName,
	} {
		info := &grpc.UnaryServerInfo{FullMethod: method}
		out, err := dispatchTrace(t.Context(), "input", info, func(_ context.Context, req any) (any, error) {
			require.Equal(t, "input", req)
			return "output", biz.ErrUnavailable
		})
		require.ErrorIs(t, err, biz.ErrUnavailable)
		require.Equal(t, "output", out)
	}
}

func TestWorkerAndReconcileDiscipline(t *testing.T) {
	ctx := t.Context()
	clk := clock.NewFake(time.Unix(1000, 0))
	cfg := conf.DefaultConfig()
	a, err := app.New(ctx, cfg.App, app.WithClock(clk), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.WithoutCancel(ctx))) })
	db := &probe{}
	s := biz.New(db, nil, clk, idgen.V7{}, nil, nil, nil, 1, rollout.Gate{})
	require.Equal(t, time.Hour, reconcile(ctx, a, s))
	db.failure = biz.ErrUnavailable
	require.Equal(t, time.Minute, reconcile(ctx, a, s))
	process(ctx, a, s, 1, []biz.Work{
		{LeaseUntil: clk.Now()},
		{
			LeaseUntil: clk.Now().Add(time.Second), Kind: "invalid",
			TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		},
	})
	stop, cancel := context.WithCancel(ctx)
	cancel()
	process(stop, a, s, 1, []biz.Work{{}})
	require.NoError(t, newWorker(a, s, cfg.Worker).Run(stop))
	require.NoError(t, maintenance(a, s, nil).Run(stop))
	require.Zero(t, clk.Waiters())
}
