package scriptproxy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/scriptclient"
)

const (
	tenantA   = "0190f1ce-1234-7000-8000-000000000011"
	tenantB   = "0190f1ce-1234-7000-8000-000000000012"
	productID = "0190f1ce-1234-7000-8000-000000000099"
)

type backend struct {
	scriptv1.UnimplementedInternalServiceServer
	inflight chan struct{}
	clk      *clock.Fake
	drafts   atomic.Int32
}

func (b *backend) DecodeRaw(ctx context.Context, req *scriptv1.DecodeRawRequest) (*scriptv1.DecodeRawResponse, error) {
	if len(metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)) != 1 {
		return nil, status.Error(codes.Unauthenticated, "服务身份缺失")
	}
	if req.Inputs[0].Id == "block" {
		close(b.inflight)
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if req.Inputs[0].Id == "slow" {
		b.clk.Advance(600 * time.Millisecond)
	}
	var out []*scriptv1.ScriptOutput
	for _, v := range req.Inputs {
		out = append(out, &scriptv1.ScriptOutput{Id: v.Id, Status: scriptv1.ScriptOutput_STATUS_OK, Data: []byte("{}")})
	}
	return &scriptv1.DecodeRawResponse{Outputs: out}, nil
}

func (b *backend) EncodeRaw(_ context.Context, req *scriptv1.EncodeRawRequest) (*scriptv1.EncodeRawResponse, error) {
	return &scriptv1.EncodeRawResponse{Outputs: []*scriptv1.ScriptOutput{{Id: req.Inputs[0].Id}}}, nil
}

func (b *backend) TransformPayload(context.Context, *scriptv1.TransformPayloadRequest) (*scriptv1.TransformPayloadResponse, error) {
	return nil, status.Error(codes.FailedPrecondition, "编译失败")
}

func (b *backend) RunDraftScript(_ context.Context, req *scriptv1.RunDraftScriptRequest) (*scriptv1.RunDraftScriptResponse, error) {
	if req.TenantId != tenantA || req.ProductId != productID || req.ScriptFunction != scriptv1.RunDraftScriptRequest_FUNCTION_RAW_TO_PROTOCOL {
		return nil, status.Error(codes.InvalidArgument, "请求字段不正确")
	}
	switch req.Source {
	case "error":
		return nil, status.Error(codes.PermissionDenied, "禁止")
	case "invalid":
		return &scriptv1.RunDraftScriptResponse{}, nil
	case "too-fast":
		return &scriptv1.RunDraftScriptResponse{Output: &scriptv1.ScriptOutput{Status: scriptv1.ScriptOutput_STATUS_OK}, Duration: durationpb.New(time.Nanosecond)}, nil
	default:
		return &scriptv1.RunDraftScriptResponse{
			Output:   &scriptv1.ScriptOutput{Status: scriptv1.ScriptOutput_STATUS_OK},
			Duration: durationpb.New(time.Duration(b.drafts.Add(1)) * time.Millisecond),
		}, nil
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return ln
}

type fixture struct {
	proxy   *Proxy
	target  *backend
	server  *grpc.Server
	health  *health.Server
	address string
}

func setup(t *testing.T, terminate func(context.Context, *fixture) error) *fixture {
	t.Helper()
	f := &fixture{
		target: &backend{inflight: make(chan struct{}), clk: clock.NewFake(time.Unix(100, 0))},
		server: grpc.NewServer(), health: health.NewServer(),
	}
	scriptv1.RegisterInternalServiceServer(f.server, f.target)
	healthv1.RegisterHealthServer(f.server, f.health)
	up := listen(t)
	done := make(chan error, 1)
	go func() { done <- f.server.Serve(up) }()
	t.Cleanup(func() { f.server.Stop(); require.NoError(t, <-done) })
	ln := listen(t)
	var err error
	f.proxy, err = Start(ln, up.Addr().String(), func(ctx context.Context) error { return terminate(ctx, f) })
	require.NoError(t, err)
	f.address = ln.Addr().String()
	t.Cleanup(func() { require.NoError(t, f.proxy.Close()) })
	return f
}

type wire struct {
	sent, trailers atomic.Int32
}

func (w *wire) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (w *wire) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (w *wire) HandleConn(context.Context, stats.ConnStats)                       {}
func (w *wire) HandleRPC(_ context.Context, event stats.RPCStats) {
	switch event.(type) {
	case *stats.OutPayload:
		w.sent.Add(1)
	case *stats.InTrailer:
		w.trailers.Add(1)
	}
}

func (f *fixture) connect(t *testing.T, w *wire) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient("passthrough:///"+f.address, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(w), grpc.WithDisableRetry())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, cc.Close()) })
	return cc
}

func request(tenant, id string) *scriptv1.DecodeRawRequest {
	return &scriptv1.DecodeRawRequest{
		Script: &scriptv1.ScriptRef{TenantId: tenant, ProductId: productID, Version: 1},
		Inputs: []*scriptv1.ScriptInput{{Id: id}},
	}
}

func TestObserveDecode(t *testing.T) {
	f := setup(t, func(context.Context, *fixture) error { return nil })
	f.proxy.clk = f.target.clk
	f.proxy.ObserveDecode(tenantB)
	c := scriptv1.NewInternalServiceClient(f.connect(t, &wire{}))
	ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, "test")
	_, err := c.DecodeRaw(ctx, request(tenantA, "other"))
	require.NoError(t, err)
	require.Empty(t, f.proxy.Events())
	in := request(tenantB, "slow")
	in.Inputs = append(in.Inputs, &scriptv1.ScriptInput{Id: "two"})
	_, err = c.DecodeRaw(ctx, in)
	require.NoError(t, err)
	_, err = c.DecodeRaw(t.Context(), request(tenantB, "denied"))
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	f.proxy.ObserveDecode("")
	_, err = c.DecodeRaw(ctx, request(tenantB, "after"))
	require.NoError(t, err)
	events := f.proxy.Events()
	require.Len(t, events, 2)
	require.Equal(t, Event{
		Time: f.target.clk.Now(), TenantID: tenantB, Caller: "127.0.0.1", Kind: "decode",
		Duration: 600 * time.Millisecond, Code: codes.OK, Count: 2,
	}, events[0])
	require.Equal(t, codes.Unauthenticated, events[1].Code)
	require.Equal(t, 1, events[1].Count)
}

func TestResetAfterTargetStops(t *testing.T) {
	f := setup(t, func(_ context.Context, f *fixture) error { f.server.Stop(); return nil })
	f.proxy.Arm(tenantA)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, "test")
	w := &wire{}
	c := scriptv1.NewInternalServiceClient(f.connect(t, w))
	other := make(chan error, 1)
	go func() { _, err := c.DecodeRaw(ctx, request(tenantB, "block")); other <- err }()
	select {
	case <-f.target.inflight:
	case <-ctx.Done():
		t.Fatal("租户 B 没有到达上游")
	}
	_, err := c.DecodeRaw(ctx, request(tenantA, "hit"))
	require.Error(t, err)
	require.Error(t, <-other)
	require.NoError(t, ctx.Err())
	require.Equal(t, int32(2), w.sent.Load())
	require.Zero(t, w.trailers.Load(), "应在途中断，不能收到服务端错误状态")
	events := f.proxy.Events()
	require.Len(t, events, 2)
	require.Equal(t, "killed", events[0].Kind)
	require.Equal(t, "interrupted", events[1].Kind)
	require.Equal(t, tenantA, events[1].TenantID)
	require.Equal(t, "127.0.0.1", events[1].Caller)
	require.False(t, events[1].Time.Before(events[0].Time))
}

// 控制命令可能比脚本请求的时限更长。请求结束后命令仍须执行完，否则容器被终止后没有人恢复。
func TestControlOutlivesCaller(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	f := setup(t, func(ctx context.Context, _ *fixture) error {
		close(started)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	})
	t.Cleanup(unblock)
	f.proxy.Arm(tenantA)
	c := scriptv1.NewInternalServiceClient(f.connect(t, &wire{}))
	base := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, "test")
	ctx, cancel := context.WithCancel(base)
	call := make(chan error, 1)
	go func() { _, err := c.DecodeRaw(ctx, request(tenantA, "hit")); call <- err }()
	<-started
	cancel()
	require.Equal(t, codes.Canceled, status.Code(<-call))
	// 同一连接上的后续请求成功，说明服务端已经处理了前面的取消。
	_, err := c.DecodeRaw(base, request(tenantB, "ok"))
	require.NoError(t, err)
	unblock()
	require.Eventually(t, func() bool { return len(f.proxy.Events()) == 2 }, 5*time.Second, 5*time.Millisecond)
	events := f.proxy.Events()
	require.Equal(t, "killed", events[0].Kind)
	require.Equal(t, "interrupted", events[1].Kind)
}

func TestResetBeforeControlReturns(t *testing.T) {
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	f := setup(t, func(_ context.Context, f *fixture) error {
		f.server.Stop()
		<-release
		return errors.New("控制命令失败")
	})
	t.Cleanup(unblock)
	f.proxy.Arm(tenantA)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, grpcx.HeaderPrincipal, "test")
	w := &wire{}
	_, err := scriptv1.NewInternalServiceClient(f.connect(t, w)).DecodeRaw(ctx, request(tenantA, "hit"))
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.NoError(t, ctx.Err(), "进程退出后应立即中断调用方，不等待控制命令返回")
	require.Zero(t, w.trailers.Load())
	require.Len(t, f.proxy.Events(), 2)
	unblock()
	require.Eventually(t, func() bool { return len(f.proxy.Events()) == 3 }, 5*time.Second, 5*time.Millisecond)
	last := f.proxy.Events()[2]
	require.Equal(t, "error", last.Kind)
	require.Equal(t, "控制命令失败", last.Error)
}

type tokenSource struct{}

func (tokenSource) Token(context.Context) (string, error) { return "test", nil }

func TestClientCircuit(t *testing.T) {
	f := setup(t, func(context.Context, *fixture) error { return nil })
	cfg := scriptclient.Config{Pools: map[string]grpcx.ClientConfig{"p0": {Target: "passthrough:///" + f.address}}}
	client, err := scriptclient.New(cfg, tokenSource{}, nil, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close(t.Context())) })
	call := func(tenant string) ([]scriptclient.Output, error) {
		return client.Decode(t.Context(), scriptclient.ScriptRef{TenantID: uuid.MustParse(tenant), ProductID: uuid.MustParse(productID), Version: 1},
			[]scriptclient.Input{{ID: "one"}, {ID: "two"}})
	}
	f.proxy.Arm(tenantA)
	for range 4 {
		require.Eventually(t, func() bool { _, err := call(tenantB); return err == nil }, 5*time.Second, 30*time.Millisecond)
		_, err := call(tenantA)
		require.ErrorIs(t, err, scriptclient.ErrPoolUnavailable)
		require.True(t, client.PoolAvailable("p0"))
	}
	got, err := call(tenantA)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.EqualValues(t, 6801, got[0].DeviceCode)
	require.Len(t, f.proxy.Events(), 8)
}

func TestForwardAndCalibrate(t *testing.T) {
	f := setup(t, func(context.Context, *fixture) error { return errors.New("受测容器未终止") })
	conn := f.connect(t, &wire{})
	c := scriptv1.NewInternalServiceClient(conn)
	ctx := metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, "test")
	f.proxy.Arm(tenantA)
	ready, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, healthv1.HealthCheckResponse_SERVING, ready.Status)
	got, err := Calibrate(ctx, c, tenantA, productID, "source", []byte{1}, 105000)
	require.NoError(t, err)
	require.Equal(t, 10000, got)
	require.Equal(t, int32(20), f.target.drafts.Load())
	for _, src := range []string{"", "error", "invalid", "too-fast"} {
		_, err = Calibrate(ctx, c, tenantA, productID, src, []byte{1}, 105000)
		require.Error(t, err)
	}
	require.Empty(t, f.proxy.Events())
	f.health.SetServingStatus("", healthv1.HealthCheckResponse_NOT_SERVING)
	_, err = c.DecodeRaw(ctx, request(tenantA, "hit"))
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Empty(t, f.proxy.Events())
	f.health.SetServingStatus("", healthv1.HealthCheckResponse_SERVING)
	_, err = c.DecodeRaw(ctx, request(tenantA, "hit"))
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.Equal(t, "error", f.proxy.Events()[0].Kind)
	f.proxy.Disarm()
	req := request(tenantA, "ok")
	_, err = c.DecodeRaw(ctx, req)
	require.NoError(t, err)
	encoded, err := c.EncodeRaw(ctx, &scriptv1.EncodeRawRequest{Script: req.Script, Inputs: req.Inputs})
	require.NoError(t, err)
	require.Equal(t, "ok", encoded.Outputs[0].Id)
	_, err = c.TransformPayload(ctx, &scriptv1.TransformPayloadRequest{Script: req.Script, Inputs: req.Inputs})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestInvalid(t *testing.T) {
	for _, addr := range []string{"", "127.0.0.1:0", "203.0.113.1:9000", "127.0.0.1:9000"} {
		_, err := Start(nil, addr, nil)
		require.Error(t, err)
	}
}
