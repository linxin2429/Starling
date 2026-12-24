//go:build integration

package data_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/scriptclient"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
	"github.com/linxin2429/Starling/services/processor/internal/data"
	"github.com/linxin2429/Starling/services/processor/internal/service"
)

const scriptTable = "iot:proc:scriptctl"

type processorToken struct{}

func (processorToken) Token(context.Context) (string, error) { return "processor", nil }

// overrideProduct 只承认一个目标产品。容量核实使用相同的直连 RPC，模拟版本已更新或查询挂起。
type overrideProduct struct {
	productv1.UnimplementedInternalServiceServer
	key   biz.OverrideKey
	slow  atomic.Bool
	stale atomic.Bool
}

func (p *overrideProduct) ResolveProductConfig(ctx context.Context, req *productv1.ResolveProductConfigRequest,
) (*productv1.ProductConfig, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	if got := md.Get(grpcx.HeaderPrincipal); len(got) != 1 || got[0] != "processor" {
		return nil, status.Error(codes.PermissionDenied, "调用必须来自服务身份")
	}
	ref := req.GetProduct()
	if ref.GetTenantId() != p.key.TenantID.String() {
		const reason = productv1.ProductErrorReason_PRODUCT_ERROR_REASON_PRODUCT_NOT_FOUND
		return nil, grpcx.ToStatus(errorx.FromReason(reason, "产品不存在"), "product.iot", nil, nil).Err()
	}
	version := int64(7)
	if ref.GetProductId() != p.key.ProductID.String() {
		if p.slow.Load() {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if p.stale.Load() {
			version++
		}
	}
	return &productv1.ProductConfig{
		TenantId: ref.GetTenantId(), ProductId: ref.GetProductId(), ScriptVersion: version,
	}, nil
}

type overrideRunner struct {
	scriptv1.UnimplementedInternalServiceServer
	calls atomic.Int64
}

func (s *overrideRunner) DecodeRaw(_ context.Context, req *scriptv1.DecodeRawRequest) (*scriptv1.DecodeRawResponse, error) {
	s.calls.Add(1)
	return &scriptv1.DecodeRawResponse{Outputs: []*scriptv1.ScriptOutput{{
		Id: req.GetInputs()[0].GetId(), Status: scriptv1.ScriptOutput_STATUS_OK, Data: []byte("{}"),
	}}}, nil
}

func startOverrideRPC(t *testing.T, srv *grpc.Server) grpc.DialOption {
	t.Helper()
	listener := bufconn.Listen(128 << 10)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-done; err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Error(err)
		}
	})
	return grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	})
}

type overrideSystem struct {
	vk   *testutil.Valkey
	conn *mq.Conn
}

func TestOverrideIntegration(t *testing.T) {
	vk, err := testutil.StartValkey(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, vk.Terminate()) })
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	cfg.Name = "processor"
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	sys := overrideSystem{vk: vk, conn: conn}
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *overrideEnv)
	}{
		{"多副本生效和审计", testOverrideReplicas},
		{"目标租户和权限", testOverrideTenants},
		{"写入原子性和格式", testOverridePersistence},
		{"容量和核实时限", testOverrideQuota},
		{"连接等待超时未发出", testOverridePoolTimeout},
		{"写入前失败", testOverrideRejected},
		{"写入超时", testOverrideTimeout},
		{"写入后断开", testOverrideDisconnected},
		{"第二条审计被拒绝", testOverrideAuditFailure},
		{"收不到审计确认", testOverrideNoAck},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.run(t, sys.setup(t))
		})
	}
}

type overrideEnv struct {
	overrideSystem
	key      biz.OverrideKey
	p        principal.Principal
	product  *overrideProduct
	products *data.OverrideProducts
	client   *cache.Client
	repo     *data.OverrideStore
	stream   jetstream.Stream
	auditor  *data.OverrideAudit
	logger   *slog.Logger
	reg      *prometheus.Registry
	metrics  *data.Metrics
	svc      *service.OverrideService
}

func (sys overrideSystem) setup(t *testing.T) *overrideEnv {
	t.Helper()
	key := biz.OverrideKey{TenantID: idgen.New(), ProductID: idgen.New()}
	e := &overrideEnv{overrideSystem: sys, key: key, reg: prometheus.NewRegistry(), logger: slog.New(slog.DiscardHandler)}
	e.p = principal.Principal{
		Type: principal.TypeUser, PlatformAdmin: true, ID: idgen.New().String(),
		TenantID: key.TenantID.String(), HomeTenantID: audit.PlatformTenantID,
	}
	e.product = &overrideProduct{key: key}
	srv := grpc.NewServer()
	productv1.RegisterInternalServiceServer(srv, e.product)
	cc, err := grpcx.Dial(grpcx.ClientConfig{Target: "passthrough:///product"}, processorToken{}, startOverrideRPC(t, srv))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, cc.Close()) })
	e.products = data.NewOverrideProducts(productv1.NewInternalServiceClient(cc))
	e.metrics, err = data.NewMetrics(e.reg, []string{"p0"})
	require.NoError(t, err)
	cfg := cache.DefaultConfig("processor")
	cfg.Addrs = []string{sys.vk.Addr}
	cfg.Password = sys.vk.Password
	cfg.MaxRetries = -1
	cfg.ReadTimeout = 500 * time.Millisecond
	cfg.WriteTimeout = cfg.ReadTimeout
	cfg.DialTimeout = cfg.ReadTimeout
	e.client, err = cache.Open(cfg, cache.WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, e.client.Close()) })
	require.NoError(t, e.client.Del(t.Context(), scriptTable).Err())
	e.repo = data.NewOverrideStore(e.client)
	js := sys.conn.JetStream()
	e.stream, err = js.CreateStream(t.Context(), mq.AuditStream(mq.StreamOptions{}))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, js.DeleteStream(context.WithoutCancel(t.Context()), mq.StreamAudit)) })
	pub := mq.NewPublisher(sys.conn, mq.PublisherOptions{})
	e.auditor, err = data.NewOverrideAudit(pub, clock.Real(), service.OverrideCircuit)
	require.NoError(t, err)
	e.svc = e.withStore(e.repo)
	return e
}

func (e *overrideEnv) withStore(store biz.OverrideStore) *service.OverrideService {
	return service.NewOverrideService(biz.NewOverrides(store, e.products, e.auditor, e.metrics, e.logger, clock.Real()))
}

func (e *overrideEnv) admin(ctx context.Context) context.Context {
	ctx = principal.WithPrincipal(ctx, &e.p)
	ctx = principal.WithToken(ctx, "operator")
	return metadata.NewIncomingContext(ctx, metadata.Pairs(grpcx.HeaderRequestID, "req-override"))
}

func (e *overrideEnv) open(ctx context.Context) (*processorv1.ProcessorScriptCircuit, error) {
	return e.svc.OpenProcessorScriptCircuit(ctx, &processorv1.OpenProcessorScriptCircuitRequest{Name: e.key.Name(), ScriptVersion: 7})
}

func (e *overrideEnv) reset(ctx context.Context) (*processorv1.ProcessorScriptCircuit, error) {
	return e.svc.ResetProcessorScriptCircuit(ctx, &processorv1.ResetProcessorScriptCircuitRequest{Name: e.key.Name(), ScriptVersion: 7})
}

func (e *overrideEnv) auditCount(t *testing.T, n uint64) {
	t.Helper()
	info, err := e.stream.Info(t.Context())
	require.NoError(t, err)
	require.Equal(t, n, info.State.Msgs)
}

func (e *overrideEnv) audit(t *testing.T, n uint64, action string) *eventv1.AuditRecord {
	t.Helper()
	msg, err := e.stream.GetMsg(t.Context(), n)
	require.NoError(t, err)
	record := new(eventv1.AuditRecord)
	require.NoError(t, proto.Unmarshal(msg.Data, record))
	assert.Equal(t, "audit.processor.script_circuit."+action, msg.Subject)
	assert.Equal(t, record.GetId(), msg.Header.Get(mq.HeaderMsgID))
	assert.Equal(t, "processor", record.GetSource())
	assert.Equal(t, e.p.TenantID, record.GetTenantId())
	assert.Equal(t, e.p.HomeTenantID, record.GetActorTenantId())
	assert.Equal(t, e.p.ID, record.GetActor().GetId())
	assert.Equal(t, action, record.GetAction())
	assert.Equal(t, "req-override", record.GetRequestId())
	assert.Equal(t, e.key.Name(), record.GetResourceName())
	assert.Equal(t, "processor.iot/ProcessorScriptCircuit", record.GetResourceType())
	return record
}

func (e *overrideEnv) metric(t *testing.T, name string) float64 {
	t.Helper()
	families, err := e.reg.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() == "iot_processor_"+name {
			m := f.GetMetric()[0]
			return m.GetGauge().GetValue() + m.GetCounter().GetValue()
		}
	}
	t.Fatalf("指标 %s 未登记", name)
	return -1
}

type overrideReplica struct {
	watch  *biz.OverrideSync
	client *scriptclient.Client
}

func (e *overrideEnv) replica(t *testing.T, dial grpc.DialOption, run bool) overrideReplica {
	t.Helper()
	cfg := scriptclient.Config{Pools: map[string]grpcx.ClientConfig{"p0": {Target: "passthrough:///p0"}}}
	client, err := scriptclient.NewWithContext(t.Context(), cfg, processorToken{}, prometheus.NewRegistry(), e.logger,
		scriptclient.WithDialOptions(dial))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close(t.Context())) })
	watch := biz.NewOverrideSync(e.repo, client, e.metrics, e.logger, clock.Real(), 5*time.Second)
	watch.Load(t.Context())
	if run {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- watch.Run(ctx) }()
		t.Cleanup(func() { cancel(); assert.NoError(t, <-done) })
	}
	return overrideReplica{watch: watch, client: client}
}

func (r overrideReplica) decode(ctx context.Context, key biz.OverrideKey, version int64) int32 {
	ref := scriptclient.ScriptRef{TenantID: key.TenantID, ProductID: key.ProductID, Version: version}
	out, err := r.client.Decode(ctx, ref, []scriptclient.Input{{ID: "msg", Data: []byte{1}}})
	if err != nil || len(out) != 1 {
		return 0
	}
	return out[0].DeviceCode
}

func testOverrideReplicas(t *testing.T, e *overrideEnv) {
	ctx := e.admin(t.Context())
	runner := new(overrideRunner)
	srv := grpc.NewServer()
	scriptv1.RegisterInternalServiceServer(srv, runner)
	dial := startOverrideRPC(t, srv)
	a, b := e.replica(t, dial, true), e.replica(t, dial, true)
	require.EqualValues(t, 200, a.decode(ctx, e.key, 7))
	require.EqualValues(t, 200, b.decode(ctx, e.key, 7))
	opened, err := e.open(ctx)
	require.NoError(t, err)
	require.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_OPEN, opened.GetAction())
	again, err := e.open(ctx)
	require.NoError(t, err)
	assert.True(t, proto.Equal(opened, again))
	e.auditCount(t, 2)
	before := e.audit(t, 1, "open_requested")
	assert.Nil(t, before.GetOldValue())
	assert.Nil(t, before.GetNewValue())
	assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, before.GetResult())
	after := e.audit(t, 2, "opened")
	expected, err := audit.Redact(opened)
	require.NoError(t, err)
	assert.True(t, proto.Equal(expected, after.GetNewValue()))
	assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, after.GetResult())
	require.Eventually(t, func() bool {
		return a.decode(ctx, e.key, 7) == 6801 && b.decode(ctx, e.key, 7) == 6801
	}, 10*time.Second, 100*time.Millisecond)
	c := e.replica(t, dial, false)
	calls := runner.calls.Load()
	assert.EqualValues(t, 6801, c.decode(ctx, e.key, 7))
	assert.Equal(t, calls, runner.calls.Load(), "手动打开期间不调用脚本")
	assert.EqualValues(t, 200, c.decode(ctx, e.key, 8))
	assert.EqualValues(t, 1, e.metric(t, "script_overrides"))
	require.NoError(t, e.client.Del(ctx, scriptTable).Err())
	c.watch.Load(ctx)
	assert.EqualValues(t, 6801, c.decode(ctx, e.key, 7), "丢失不能视为重置")
	assert.EqualValues(t, 200, e.replica(t, dial, false).decode(ctx, e.key, 7))
	_, err = e.open(ctx)
	require.NoError(t, err)
	c.watch.Load(ctx)
	reset, err := e.reset(ctx)
	require.NoError(t, err)
	assert.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_RESET, reset.GetAction())
	c.watch.Load(ctx)
	assert.EqualValues(t, 200, c.decode(ctx, e.key, 7))
	require.Eventually(t, func() bool {
		return a.decode(ctx, e.key, 7) == 200 && b.decode(ctx, e.key, 7) == 200
	}, 10*time.Second, 100*time.Millisecond)
	_, err = e.reset(ctx)
	require.NoError(t, err)
	e.auditCount(t, 8)
	assert.True(t, proto.Equal(e.audit(t, 4, "opened").GetNewValue(), e.audit(t, 5, "reset_requested").GetOldValue()))
	expected, err = audit.Redact(reset)
	require.NoError(t, err)
	assert.True(t, proto.Equal(expected, e.audit(t, 6, "reset").GetNewValue()))
	assert.True(t, proto.Equal(expected, e.audit(t, 7, "reset_requested").GetOldValue()))
	assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, e.audit(t, 8, "reset").GetResult())
}

func testOverrideTenants(t *testing.T, e *overrideEnv) {
	ctx := e.admin(t.Context())
	get := &processorv1.GetProcessorScriptCircuitRequest{Name: e.key.Name()}
	current, err := e.svc.GetProcessorScriptCircuit(ctx, get)
	require.NoError(t, err)
	assert.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_UNSPECIFIED, current.GetAction())
	_, err = e.svc.OpenProcessorScriptCircuit(ctx, &processorv1.OpenProcessorScriptCircuitRequest{
		Name: e.key.Name(), ScriptVersion: 8,
	})
	require.ErrorIs(t, err, biz.ErrOverrideVersionMismatch)
	for _, tt := range []struct {
		name, target, home string
	}{
		{"未代租户", audit.PlatformTenantID, ""},
		{"他租户产品", idgen.New().String(), audit.PlatformTenantID},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := e.p
			p.TenantID, p.HomeTenantID = tt.target, tt.home
			ctx := principal.WithPrincipal(ctx, &p)
			_, err := e.svc.GetProcessorScriptCircuit(ctx, get)
			require.ErrorIs(t, err, biz.ErrOverrideProductNotFound)
			_, err = e.open(ctx)
			require.ErrorIs(t, err, biz.ErrOverrideProductNotFound)
			_, err = e.reset(ctx)
			require.ErrorIs(t, err, biz.ErrOverrideProductNotFound)
		})
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err = e.open(short)
	require.ErrorIs(t, err, biz.ErrOverrideUnavailable)
	e.auditCount(t, 0)
	opened, err := e.open(ctx)
	require.NoError(t, err)
	current, err = e.svc.GetProcessorScriptCircuit(ctx, get)
	require.NoError(t, err)
	assert.True(t, proto.Equal(opened, current))
	_, err = e.reset(ctx)
	require.NoError(t, err)
	e.auditCount(t, 4)
}

func (e *overrideEnv) controlRow() biz.Override {
	return biz.Override{
		OverrideKey: e.key, Action: biz.OverrideOpen, ScriptVersion: math.MaxInt64, UserID: idgen.New(),
	}
}

func testOverridePersistence(t *testing.T, e *overrideEnv) {
	ctx := t.Context()
	first := e.controlRow()
	opened, err := e.repo.Write(ctx, first)
	require.NoError(t, err)
	assert.Equal(t, first.ScriptVersion, opened.ScriptVersion)
	assert.Equal(t, opened.UpdateTime.UnixMilli(), opened.Sequence)
	assert.Equal(t, time.Duration(-1), e.client.TTL(ctx, scriptTable).Val())
	first.UserID = idgen.New()
	current, err := e.repo.Write(ctx, first)
	require.NoError(t, err)
	assert.Equal(t, opened, current, "重复打开保留原操作者和时间")
	first.Action = biz.OverrideReset
	reset, err := e.repo.Write(ctx, first)
	require.NoError(t, err)
	assert.Greater(t, reset.Sequence, opened.Sequence)
	again, err := e.repo.Write(ctx, first)
	require.NoError(t, err)
	assert.Greater(t, again.Sequence, reset.Sequence)
	first.Action = biz.OverrideOpen
	first.ProductID = idgen.New()
	second, err := e.repo.Write(ctx, first)
	require.NoError(t, err)
	remaining, err := e.repo.Prune(ctx, []biz.Override{opened, second})
	require.NoError(t, err)
	assert.Equal(t, 1, remaining, "保留核实期间变更的记录")
	rows, err := e.repo.List(ctx)
	require.NoError(t, err)
	assert.Equal(t, []biz.Override{again}, rows)
	field := idgen.Compact(e.key.TenantID) + ":" + idgen.Compact(e.key.ProductID)
	expired := fmt.Sprintf("1:reset:7:%s:1", idgen.Compact(first.UserID))
	require.NoError(t, e.client.HSet(ctx, scriptTable, field, expired).Err())
	_, err = e.repo.Write(ctx, first)
	require.NoError(t, err)
	assert.False(t, e.client.HExists(ctx, scriptTable, field).Val())
	for _, bad := range []string{"", "broken"} {
		require.NoError(t, e.client.HSet(ctx, scriptTable, field, bad).Err())
		_, _, err = e.repo.Lookup(ctx, e.key)
		require.Error(t, err)
		_, err = e.repo.List(ctx)
		require.Error(t, err)
		_, err = e.repo.Prune(ctx, nil)
		require.Error(t, err)
		_, err = e.repo.Write(ctx, first)
		require.ErrorIs(t, err, biz.ErrOverrideUnavailable)
	}
	require.NoError(t, e.client.Del(ctx, scriptTable).Err())
	require.NoError(t, e.client.HSet(ctx, scriptTable, "invalid", expired).Err())
	_, err = e.repo.List(ctx)
	require.Error(t, err)
	_, err = e.repo.Write(ctx, first)
	require.ErrorIs(t, err, biz.ErrOverrideUnavailable, "不应写入无法同步的控制表")
	watch := biz.NewOverrideSync(e.repo, nil, e.metrics, e.logger, clock.Real(), time.Second)
	watch.Load(ctx)
	assert.EqualValues(t, 1, e.metric(t, "script_override_sync_failures_total"))
}

func testOverrideQuota(t *testing.T, e *overrideEnv) {
	ctx := e.admin(t.Context())
	seed := e.controlRow()
	fields := make(map[string]string, biz.MaxOverrides)
	for i := range biz.MaxOverrides - 1 {
		field := idgen.Compact(e.key.TenantID) + ":" + idgen.Compact(idgen.New())
		fields[field] = fmt.Sprintf("%d:open:7:%s:%d", i+1, idgen.Compact(seed.UserID), i+1)
	}
	require.NoError(t, e.client.HSet(ctx, scriptTable, fields).Err())
	// 两个写者并发争抢最后一个名额。只允许一个成功。
	results := make(chan error, 2)
	for range 2 {
		change := seed
		change.ProductID = idgen.New()
		change.ScriptVersion = 7
		go func() {
			_, err := e.repo.Write(ctx, change)
			results <- err
		}()
	}
	first, second := <-results, <-results
	if first == nil {
		first, second = second, first
	}
	require.NoError(t, second)
	require.ErrorIs(t, first, biz.ErrOverrideQuota)
	require.EqualValues(t, biz.MaxOverrides, e.client.HLen(ctx, scriptTable).Val())
	e.product.slow.Store(true)
	started := time.Now()
	_, err := e.open(ctx)
	require.ErrorIs(t, err, biz.ErrOverrideQuota)
	assert.Less(t, time.Since(started), 3*time.Second)
	require.EqualValues(t, biz.MaxOverrides, e.client.HLen(ctx, scriptTable).Val())
	e.auditCount(t, 0)
	e.product.slow.Store(false)
	_, err = e.open(ctx)
	require.ErrorIs(t, err, biz.ErrOverrideQuota)
	e.auditCount(t, 0)
	e.product.stale.Store(true)
	_, err = e.open(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, biz.MaxOverrides-50+1, e.client.HLen(ctx, scriptTable).Val())
	e.auditCount(t, 2)
}

// writeIntercept 在已确认请求审计之后、控制表写入前后注入真实依赖故障或请求取消。
type writeIntercept struct {
	biz.OverrideStore
	before, after func()
}

func (s writeIntercept) Write(ctx context.Context, row biz.Override) (biz.Override, error) {
	if s.before != nil {
		s.before()
	}
	result, err := s.OverrideStore.Write(ctx, row)
	if s.after != nil {
		s.after()
	}
	return result, err
}

func testOverrideRejected(t *testing.T, e *overrideEnv) {
	ctx := e.admin(t.Context())
	other := e.vk.NewClient(t)
	e.svc = e.withStore(writeIntercept{OverrideStore: e.repo, before: func() {
		// 将哈希替换成错误类型，Valkey 在 Lua 写入之前明确拒绝。
		require.NoError(t, other.Set(ctx, scriptTable, "wrong-type", 0).Err())
	}})
	_, err := e.open(ctx)
	require.ErrorIs(t, err, biz.ErrOverrideUnavailable)
	e.auditCount(t, 2)
	result := e.audit(t, 2, "opened")
	assert.Equal(t, eventv1.AuditRecord_RESULT_FAILED, result.GetResult())
	assert.Equal(t, errorx.ReasonOf(err), result.GetErrorReason())
	assert.Nil(t, result.GetNewValue())
	_, err = e.repo.List(ctx)
	assert.Error(t, err)
}

func testOverridePoolTimeout(t *testing.T, e *overrideEnv) {
	cfg := cache.DefaultConfig("processor")
	cfg.Addrs, cfg.Password, cfg.MaxRetries = []string{e.vk.Addr}, e.vk.Password, -1
	cfg.PoolSize, cfg.MaxActiveConns, cfg.PoolTimeout = 1, 1, 5*time.Second
	client, err := cache.Open(cfg, cache.WithContextTimeout())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, client.Close()) })
	store := data.NewOverrideStore(client)
	// WATCH 独占池中唯一连接。500 ms 超时前 EVAL 根本没有写入网络。
	err = client.Watch(t.Context(), func(*redis.Tx) error {
		ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel()
		_, err := store.Write(ctx, e.controlRow())
		assert.ErrorIs(t, err, biz.ErrOverrideUnavailable)
		assert.ErrorIs(t, err, context.DeadlineExceeded)
		return nil
	}, scriptTable)
	require.NoError(t, err)
	assert.Zero(t, client.HLen(t.Context(), scriptTable).Val())
}

func testOverrideTimeout(t *testing.T, e *overrideEnv) {
	ctx := e.admin(t.Context())
	admin := e.vk.NewClient(t)
	e.svc = e.withStore(writeIntercept{OverrideStore: e.repo, before: func() {
		require.NoError(t, admin.Do(ctx, "CLIENT", "PAUSE", 2000, "WRITE").Err())
	}})
	start := time.Now()
	_, err := e.open(ctx)
	elapsed := time.Since(start)
	require.NoError(t, admin.Do(ctx, "CLIENT", "UNPAUSE").Err())
	require.ErrorIs(t, err, biz.ErrOverrideUnknown)
	assert.Less(t, elapsed, 1500*time.Millisecond)
	e.auditCount(t, 2)
	result := e.audit(t, 2, "opened")
	assert.Equal(t, eventv1.AuditRecord_RESULT_FAILED, result.GetResult())
	assert.Equal(t, errorx.ReasonTimeout, result.GetErrorReason())
	assert.Nil(t, result.GetNewValue())
}

func testOverrideDisconnected(t *testing.T, e *overrideEnv) {
	ctx, cancel := context.WithCancel(e.admin(t.Context()))
	defer cancel()
	e.svc = e.withStore(writeIntercept{OverrideStore: e.repo, after: cancel})
	opened, err := e.open(ctx)
	require.NoError(t, err)
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
	e.auditCount(t, 2)
	result := e.audit(t, 2, "opened")
	assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, result.GetResult())
	expected, err := audit.Redact(opened)
	require.NoError(t, err)
	assert.True(t, proto.Equal(expected, result.GetNewValue()))
}

func testOverrideAuditFailure(t *testing.T, e *overrideEnv) {
	ctx := e.admin(t.Context())
	cfg := mq.AuditStream(mq.StreamOptions{})
	cfg.MaxMsgs = 1
	_, err := e.conn.JetStream().UpdateStream(ctx, cfg)
	require.NoError(t, err)
	opened, err := e.open(ctx)
	require.NoError(t, err)
	assert.Equal(t, processorv1.ProcessorScriptCircuit_ACTION_OPEN, opened.GetAction())
	assert.EqualValues(t, 1, e.metric(t, "audit_result_failures_total"))
	e.auditCount(t, 1)
	e.audit(t, 1, "open_requested")
	// 流仍已满。请求审计失败时禁止执行重置。
	_, err = e.reset(ctx)
	require.ErrorIs(t, err, biz.ErrOverrideUnavailable)
	current, _, err := e.repo.Lookup(ctx, e.key)
	require.NoError(t, err)
	assert.Equal(t, biz.OverrideOpen, current.Action)
	assert.EqualValues(t, 1, e.metric(t, "audit_result_failures_total"))
	e.auditCount(t, 1)
}

func testOverrideNoAck(t *testing.T, e *overrideEnv) {
	ctx := e.admin(t.Context())
	cfg := mq.AuditStream(mq.StreamOptions{})
	cfg.NoAck = true
	_, err := e.conn.JetStream().UpdateStream(ctx, cfg)
	require.NoError(t, err)
	start := time.Now()
	_, err = e.open(ctx)
	require.ErrorIs(t, err, biz.ErrOverrideUnavailable)
	assert.Less(t, time.Since(start), 2*time.Second)
	rows, err := e.repo.List(ctx)
	require.NoError(t, err)
	assert.Empty(t, rows)
	e.auditCount(t, 1)
	e.audit(t, 1, "open_requested")
}
