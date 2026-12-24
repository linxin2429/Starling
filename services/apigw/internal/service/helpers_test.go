package service

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// echoBackend 是 bufconn 上的 testing.v1.EchoService 后端，记录每次调用收到的 metadata。
type echoBackend struct {
	testingv1.UnimplementedEchoServiceServer
	mu    sync.Mutex
	calls []metadata.MD
	block chan struct{} // 非 nil 时 Echo 阻塞到 ctx 结束
}

func (b *echoBackend) record(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = append(b.calls, md.Copy())
}

func (b *echoBackend) last(t *testing.T) metadata.MD {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	require.NotEmpty(t, b.calls, "后端没有收到调用")
	return b.calls[len(b.calls)-1]
}

func (b *echoBackend) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.calls)
}

func (b *echoBackend) Echo(ctx context.Context, req *testingv1.EchoRequest) (*testingv1.EchoResponse, error) {
	b.record(ctx)
	if b.block != nil {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &testingv1.EchoResponse{Message: req.GetMessage()}, nil
}

func (b *echoBackend) PublicEcho(ctx context.Context, req *testingv1.PublicEchoRequest,
) (*testingv1.PublicEchoResponse, error) {
	b.record(ctx)
	return &testingv1.PublicEchoResponse{Message: req.GetMessage()}, nil
}

func (b *echoBackend) Fail(ctx context.Context, _ *testingv1.FailRequest) (*testingv1.FailResponse, error) {
	b.record(ctx)
	return nil, errors.New("不应被调用")
}

// startEcho 启动 bufconn 后端，返回拨号选项。
func startEcho(t *testing.T, b *echoBackend) grpc.DialOption {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	testingv1.RegisterEchoServiceServer(gs, b)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })
}

// fakeIssuer 签发可读的假令牌：p:<类型>:<ID>:<租户>。
type fakeIssuer struct{ err error }

func (f fakeIssuer) Issue(p *principal.Principal) (string, time.Time, error) {
	if f.err != nil {
		return "", time.Time{}, f.err
	}
	return "p:" + p.Type.String() + ":" + p.ID + ":" + p.TenantID, time.Time{}, nil
}

type staticTokens string

func (s staticTokens) Token(context.Context) (string, error) { return string(s), nil }

// fakeMetrics 记录认证结果与出站令牌计数。
type fakeMetrics struct {
	mu      sync.Mutex
	auth    []string // auth/result
	issued  []string // audience/type/ok
	missing int
}

func (m *fakeMetrics) AuthRequest(_ context.Context, auth, result string, _ float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.auth = append(m.auth, auth+"/"+result)
}

func (m *fakeMetrics) PrincipalTokenIssued(audience, typ string, ok bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := audience + "/" + typ + "/ok"
	if !ok {
		s = audience + "/" + typ + "/error"
	}
	m.issued = append(m.issued, s)
}

func (m *fakeMetrics) OutboundTokenMissing() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.missing++
}

func (m *fakeMetrics) snapshot() (auth, issued []string, missing int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.auth...), append([]string(nil), m.issued...), m.missing
}

// fakeVerifier 只接受令牌 good（用户 u1，租户 t1）与 padm（平台管理员）。
type fakeVerifier struct{}

func (fakeVerifier) Verify(_ context.Context, token string) (biz.UserToken, error) {
	switch token {
	case "good":
		return biz.UserToken{Subject: "u1", TenantID: "t1", SessionID: "s1"}, nil
	case "padm":
		return biz.UserToken{Subject: "admin", TenantID: "tp", PlatformAdmin: true}, nil
	case "down":
		return biz.UserToken{}, errorx.Unavailable(errorx.ReasonUnavailable, "JWKS 不可用")
	default:
		return biz.UserToken{}, biz.ErrTokenInvalid
	}
}

// passGuard 放行全部令牌；带 X-Tenant-Id 时返回 TENANT_MISMATCH。
type passGuard struct{}

func (passGuard) Check(_ context.Context, tok biz.UserToken, req biz.UserRequest) (*principal.Principal, error) {
	if req.TargetTenant != "" {
		return nil, biz.ErrTenantMismatch
	}
	return tok.Principal(), nil
}

// fakeAccessKeys 校验 X-Iot-Signature 等于 ok 的请求为应用 app1；等于 limited 时模拟 AK 回源被 akres 层拒绝（429）。
type fakeAccessKeys struct{}

func (fakeAccessKeys) Authenticate(r *http.Request, _ biz.Route) (*principal.Principal, *biz.AppRateLimit, error) {
	switch r.Header.Get("X-Iot-Signature") {
	case "ok":
		return &principal.Principal{Type: principal.TypeApp, ID: "app1", TenantID: "t2"}, nil, nil
	case "limited":
		return nil, nil, ratelimit.Result{RetryAfter: time.Second}.Err()
	default:
		return nil, nil, biz.ErrSignatureInvalid
	}
}

// fakeLimiter 按配置返回限流错误。
type fakeLimiter struct{ anonymous, principal error }

func (f fakeLimiter) AllowAnonymous(context.Context, biz.AnonymousClass, netip.Addr) error {
	return f.anonymous
}

func (f fakeLimiter) AllowPrincipal(context.Context, *principal.Principal, *biz.AppRateLimit) error {
	return f.principal
}

// echoRoutes 是 testing.v1.EchoService 的路由表（Fail 故意不登记，用于覆盖路由表缺项）。
func echoRoutes(t *testing.T) *biz.RouteTable {
	t.Helper()
	tbl, err := biz.NewRouteTable([]biz.Route{
		{Method: http.MethodPost, Template: "/api/v1/testing/echo", RPC: "/iot.testing.v1.EchoService/Echo", Backend: "t"},
		{
			Method: http.MethodGet, Template: "/api/v1/testing/public-echo/{message}", Backend: "t",
			RPC: "/iot.testing.v1.EchoService/PublicEcho", Anonymous: true, AnonymousClass: biz.AnonymousClassLogin,
		},
	})
	require.NoError(t, err)
	return tbl
}

// gatewayEnv 是由 echo 后端、认证中间件与出站拦截器组成的测试网关。
type gatewayEnv struct {
	handler http.Handler
	backend *echoBackend
	metrics *fakeMetrics
	conn    *grpc.ClientConn
}

type gatewayOptions struct {
	limiter fakeLimiter
	after   []runtime.Middleware
	timeout time.Duration
	block   bool
}

func newGatewayEnv(t *testing.T, o gatewayOptions) *gatewayEnv {
	t.Helper()
	e := &gatewayEnv{backend: &echoBackend{}, metrics: &fakeMetrics{}}
	if o.block {
		e.backend.block = make(chan struct{})
	}
	dial := startEcho(t, e.backend)
	users, err := biz.NewAuthenticator(fakeVerifier{}, passGuard{})
	require.NoError(t, err)
	ew := httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: "apigw.iot"}
	RegisterMessages(ew.Catalog)
	mux, err := NewGatewayMux(GatewayConfig{
		BackendTimeouts: map[string]time.Duration{"t": 5 * time.Second},
		Routes:          echoRoutes(t), Users: users, AccessKeys: fakeAccessKeys{}, Limiter: o.limiter, After: o.after,
		ErrorWriter: ew, Metrics: e.metrics, Clock: clock.Real(),
	})
	require.NoError(t, err)
	tokens, err := NewBackendTokens("iam", fakeIssuer{}, staticTokens("svc"), e.metrics, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	cfg := grpcx.DefaultClientConfig("passthrough:///bufnet")
	cfg.MaxAttempts = 1
	conn, err := grpcx.Dial(cfg, tokens, dial, grpc.WithChainUnaryInterceptor(OutboundMetadata),
		grpc.WithStatsHandler(ProbeHandler{}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	require.NoError(t, testingv1.RegisterEchoServiceHandler(context.Background(), mux, conn))
	timeout := o.timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	e.conn = conn
	e.handler = httpx.Chain(mux, httpx.RequestID(), httpx.AccessLog(slog.New(slog.DiscardHandler), slog.LevelInfo),
		httpx.ClientIP(nil), httpx.BodyLimit(1<<10), Deadline(timeout))
	return e
}
