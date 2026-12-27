//go:build integration

package tenants

import (
	"context"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	state "github.com/linxin2429/Starling/services/connector/internal/biz/tenants"
	"github.com/linxin2429/Starling/services/connector/internal/data/registry"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type iamServer struct {
	iamv1.UnimplementedInternalServiceServer
	first, second uuid.UUID
	failSecond    atomic.Bool
}

func (s *iamServer) ListTenantStates(_ context.Context, req *iamv1.ListTenantStatesRequest,
) (*iamv1.ListTenantStatesResponse, error) {
	if req.GetPageSize() != 1000 {
		return nil, status.Error(codes.InvalidArgument, "page size")
	}
	switch req.GetPageToken() {
	case "":
		return &iamv1.ListTenantStatesResponse{
			TenantStates: []*iamv1.TenantState{
				{TenantId: s.first.String(), State: iamv1.Tenant_STATE_ACTIVE, AggregateVersion: 2500},
			},
			NextPageToken: "next",
		}, nil
	case "next":
		if s.failSecond.Load() {
			return nil, status.Error(codes.Unavailable, "temporarily unavailable")
		}
		return &iamv1.ListTenantStatesResponse{
			TenantStates: []*iamv1.TenantState{
				{TenantId: s.second.String(), State: iamv1.Tenant_STATE_DISABLED, AggregateVersion: 2},
			},
		}, nil
	default:
		return nil, status.Error(codes.InvalidArgument, "unexpected page")
	}
}

func (s *iamServer) source(t *testing.T) *Source {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(server, s)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); require.NoError(t, <-done) })
	cfg := grpcx.DefaultClientConfig("passthrough:///iam")
	cfg.MaxAttempts = 1
	client, err := grpcx.Dial(cfg, nil, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return New(iamv1.NewInternalServiceClient(client))
}

type notification struct {
	id  uuid.UUID
	all bool
}

type environment struct {
	*state.Cache
	clk     *clock.Fake
	reg     *registry.Registry
	client  *cache.Client
	durable *cache.Client
	iam     *iamServer
	notices chan notification
}

func start(t *testing.T) *environment {
	t.Helper()
	ctx := t.Context()
	v, err := testutil.StartValkey(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, v.Terminate()) })
	client := &cache.Client{UniversalClient: v.NewClient(t)}
	durable := &cache.Client{UniversalClient: v.NewClient(t)}
	require.NoError(t, client.ConfigSet(ctx, "appendfsync", "always").Err())
	require.NoError(t, client.ConfigSet(ctx, "appendonly", "yes").Err())
	clk := clock.NewFake(time.Unix(1735689600, 0))
	iam := &iamServer{first: idgen.NewV7At(clk.Now()), second: idgen.NewV7At(clk.Now().Add(time.Second))}
	reg := registry.New(client, durable, conf.DefaultConfig().Registry, clk)
	e := &environment{reg: reg, client: client, durable: durable, clk: clk, iam: iam, notices: make(chan notification, 16)}
	e.Cache = e.newCache(t, reg)
	run, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- e.Run(run) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	return e
}

func (e *environment) newCache(t *testing.T, reg *registry.Registry) *state.Cache {
	t.Helper()
	cfg := conf.DefaultConfig().TenantState
	callback := func(_ context.Context, id uuid.UUID, all bool) error {
		e.notices <- notification{id, all}
		return nil
	}
	return state.New(state.Config{ResyncInterval: cfg.ResyncInterval, MaxVersionJump: cfg.MaxVersionJump},
		reg, e.iam.source(t), callback, e.clk, telemetry.New(prometheus.NewRegistry()),
		telemetry.NewLogger(slog.New(slog.DiscardHandler), e.clk))
}

func (e *environment) expect(t *testing.T, want notification) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case got := <-e.notices:
		require.Equal(t, want, got)
	case <-timer.C:
		t.Fatal("未收到租户踢线通知")
	}
}

func TestDurableSync(t *testing.T) {
	e := start(t)
	// 时限只约束对账过程，不含容器启动。
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	first, second := e.iam.first, e.iam.second
	e.iam.failSecond.Store(true)
	require.Error(t, e.OnGap(ctx))
	at, err := e.CoveredUntil(ctx)
	require.NoError(t, err)
	require.True(t, at.IsZero())
	_, known, err := e.reg.Tenant(ctx, first)
	require.NoError(t, err)
	require.False(t, known, "部分分页不能算完成全量对账")
	e.iam.failSecond.Store(false)
	require.Equal(t, biz.Accepted, e.Check(ctx, first))
	require.Equal(t, biz.TenantSuspended, e.Check(ctx, second))
	e.expect(t, notification{second, false})
	at, err = e.CoveredUntil(ctx)
	require.NoError(t, err)
	require.True(t, at.Equal(e.clk.Now().Add(-time.Hour)))

	// 极大版本不写入，后台权威同步仍须通知所有节点，之后真实启停事件可以生效。
	require.NoError(t, e.Apply(ctx, biz.Tenant{ID: second, Enabled: true, Version: 1 << 62}))
	e.expect(t, notification{second, true})
	row, known, err := e.reg.Tenant(ctx, second)
	require.NoError(t, err)
	require.True(t, known)
	require.Equal(t, biz.Tenant{ID: second, Version: 2}, row)
	require.NoError(t, e.Apply(ctx, biz.Tenant{ID: second, Enabled: true, Version: 3}))
	require.Equal(t, biz.Accepted, e.Check(ctx, second))
	require.NoError(t, e.Apply(ctx, biz.Tenant{ID: second, Version: 4}))
	e.expect(t, notification{second, true})
	require.Equal(t, biz.TenantSuspended, e.Check(ctx, second))

	// 清除共享状态后，本地缓存只允许保留 5 秒。下次读取按快照恢复。
	require.NoError(t, e.client.Del(ctx, "iot:node:tenants").Err())
	e.clk.Advance(5 * time.Second)
	require.Equal(t, biz.Accepted, e.Check(ctx, first))
	e.expect(t, notification{second, false})
	require.Equal(t, biz.DependencyUnavailable, e.Check(ctx, idgen.New()))
	e.OnDeadLetter(ctx, "permanent")
	e.expect(t, notification{second, true})

	// 真实单机无持久化副本，要求一个副本时必须向消费者返回错误。
	cfg := conf.DefaultConfig().Registry
	cfg.WaitReplicas, cfg.WaitAOFTimeout = 1, 100*time.Millisecond
	strict := e.newCache(t, registry.New(e.client, e.durable, cfg, e.clk))
	require.ErrorIs(t, strict.Apply(ctx, biz.Tenant{ID: first, Version: 2501}), registry.ErrDurability)
	require.Empty(t, e.notices)
}
