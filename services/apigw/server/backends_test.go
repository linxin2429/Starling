package server

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

func iamRoutes(t *testing.T) *biz.RouteTable {
	t.Helper()
	tbl, err := service.BuildRoutes(backends())
	require.NoError(t, err)
	return tbl
}

// TestBackendRoutes 校验 iam 的路由表（设计第 8.1、8.2 节）：65 条、匿名方法与限流类别、InternalService 不可达。
func TestBackendRoutes(t *testing.T) {
	t.Parallel()
	tbl := iamRoutes(t)
	require.Equal(t, 65, tbl.Len())
	anonymous := map[string]biz.AnonymousClass{}
	for _, r := range tbl.Routes() {
		assert.True(t, strings.HasPrefix(r.RPC, "/iot.iam.v1."), r.RPC)
		assert.NotContains(t, r.RPC, "InternalService")
		assert.Equal(t, "iam", r.Backend)
		if r.Anonymous {
			anonymous[r.RPC] = r.AnonymousClass
		}
	}
	assert.Equal(t, map[string]biz.AnonymousClass{
		"/iot.iam.v1.AuthService/GenerateCaptcha":       biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/Login":                 biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/ChangeExpiredPassword": biz.AnonymousClassLogin,
		"/iot.iam.v1.AuthService/RefreshToken":          biz.AnonymousClassRefresh,
	}, anonymous)
	require.NoError(t, checkBackendConfig(backends(), validTestBackends()))
	require.Error(t, checkBackendConfig(backends(), nil), "缺少 iam")
}

func validTestBackends() map[string]grpcx.ClientConfig {
	return map[string]grpcx.ClientConfig{"iam": grpcx.DefaultClientConfig("passthrough:///iam")}
}

// TestRouteTableConsistency：已认证且非 GET 的路由中，不可回放的恰好是 CreateAccessKey 与 RotateAccessKey（响应含 SK），
// 且都带 audit = true（代租户审计只补写 audit = false 的读方法，设计第 5.4、8.2 节）。登记新服务导致集合变化时需人工确认。
func TestRouteTableConsistency(t *testing.T) {
	t.Parallel()
	var notReplayable []string
	for _, r := range iamRoutes(t).Routes() {
		if r.Anonymous || r.Method == http.MethodGet {
			continue
		}
		assert.True(t, r.Audit, "%s 已认证且非 GET，须由后端审计", r.RPC)
		if !r.Replayable {
			notReplayable = append(notReplayable, r.RPC)
		}
	}
	slices.Sort(notReplayable)
	assert.Equal(t, []string{
		"/iot.iam.v1.AppService/CreateAccessKey", "/iot.iam.v1.AppService/RotateAccessKey",
	}, notReplayable)
}

// recordingBackend 是接受任意方法的 bufconn 后端：记录方法名，回复空消息（客户端按响应类型的零值解码）。
type recordingBackend struct {
	mu      sync.Mutex
	methods []string
}

func (b *recordingBackend) handle(_ any, stream grpc.ServerStream) error {
	m, _ := grpc.MethodFromServerStream(stream)
	b.mu.Lock()
	b.methods = append(b.methods, m)
	b.mu.Unlock()
	if err := stream.RecvMsg(&emptypb.Empty{}); err != nil {
		return err
	}
	return stream.SendMsg(&emptypb.Empty{})
}

func (b *recordingBackend) take() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := b.methods
	b.methods = nil
	return out
}

// testUsers 只接受令牌 good。
type testUsers struct{}

func (testUsers) Verify(_ context.Context, token string) (biz.UserToken, error) {
	if token != "good" {
		return biz.UserToken{}, biz.ErrTokenInvalid
	}
	return biz.UserToken{Subject: "u1", TenantID: "t1", SessionID: "s1"}, nil
}

func (testUsers) Check(_ context.Context, tok biz.UserToken, _ biz.UserRequest) (*principal.Principal, error) {
	return tok.Principal(), nil
}

// noAccessKeys 拒绝全部 AK/SK 请求（路由解析用例只走用户令牌）。
type noAccessKeys struct{}

func (noAccessKeys) Authenticate(*http.Request, biz.Route) (*principal.Principal, *biz.AppRateLimit, error) {
	return nil, nil, biz.ErrUnauthenticated
}

// routedGateway 返回注册了全部 iam handler 的 grpc-gateway，后端为 recordingBackend；spy 在认证之后记录解析到的路由。
func routedGateway(t *testing.T) (http.Handler, *recordingBackend, *[]string) {
	t.Helper()
	backend := &recordingBackend{}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.UnknownServiceHandler(backend.handle))
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	var (
		mu       sync.Mutex
		resolved []string
	)
	spy := func(next runtime.HandlerFunc) runtime.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request, p map[string]string) {
			res, _ := service.AuthResultFrom(r.Context())
			mu.Lock()
			resolved = append(resolved, res.Route.RPC)
			mu.Unlock()
			next(w, r, p)
		}
	}
	users, err := biz.NewAuthenticator(testUsers{}, testUsers{})
	require.NoError(t, err)
	ew := httpx.ErrorWriter{Catalog: errorx.NewCatalog(), Domain: "apigw.iot"}
	mux, err := service.NewGatewayMux(service.GatewayConfig{
		Routes: iamRoutes(t), Users: users, AccessKeys: noAccessKeys{}, Limiter: noLimits{},
		After: []runtime.Middleware{spy}, ErrorWriter: ew, Metrics: (*data.Metrics)(nil), Clock: clock.Real(),
	})
	require.NoError(t, err)
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = authn.AudienceInternalIAM
	issuer, err := authn.NewPrincipalTokenIssuer(cfg, ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	svc, err := authn.NewServiceTokenSource(issuer, "apigw", authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	tokens, err := service.NewBackendTokens("iam", issuer, svc, (*data.Metrics)(nil), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	cc := grpcx.DefaultClientConfig("passthrough:///bufnet")
	cc.MaxAttempts = 1
	conn, err := grpcx.Dial(cc, tokens,
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithChainUnaryInterceptor(service.OutboundMetadata))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	for _, b := range backends() {
		for _, s := range b.Services {
			require.NoError(t, s.Register(context.Background(), mux, conn))
		}
	}
	return mux, backend, &resolved
}

// varPattern 匹配路由模板中的变量：{x} 或 {x=模式}。
var varPattern = regexp.MustCompile(`\{([^=}]+)(?:=([^}]*))?\}`)

const sampleID = "0190a6b2-6c1e-7cc0-8000-000000000001"

// samplePath 由路由模板构造示例路径：单段变量与模式中的 * 填 UUID，字面量保持原样。
func samplePath(template string) string {
	return varPattern.ReplaceAllStringFunc(template, func(m string) string {
		sub := varPattern.FindStringSubmatch(m)
		if sub[2] == "" {
			return sampleID
		}
		return strings.ReplaceAll(strings.ReplaceAll(sub[2], "**", sampleID), "*", sampleID)
	})
}

// TestGatewayResolvesEveryRoute 校验 D2：对路由表中的每条路由构造示例请求，认证中间件解析到的 RPC 与生成的 handler
// 实际调用的 RPC 一致；对只有 GET 的路由发送 form POST 返回 405，不进入认证中间件，也不到达后端。
func TestGatewayResolvesEveryRoute(t *testing.T) {
	t.Parallel()
	h, backend, resolved := routedGateway(t)
	routes := iamRoutes(t).Routes()
	posts := map[string]bool{}
	for _, r := range routes {
		if r.Method == http.MethodPost {
			posts[r.Template] = true
		}
	}
	for _, r := range routes {
		req := httptest.NewRequestWithContext(context.Background(), r.Method, samplePath(r.Template),
			strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		if !r.Anonymous {
			req.Header.Set("Authorization", "Bearer good")
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.Equal(t, http.StatusOK, w.Code, "%s %s: %s", r.Method, r.Template, w.Body.String())
		assert.Equal(t, []string{r.RPC}, *resolved, "%s %s 解析到的路由", r.Method, r.Template)
		assert.Equal(t, []string{r.RPC}, backend.take(), "%s %s 调用的 RPC", r.Method, r.Template)
		*resolved = nil
	}

	formPosts := 0
	for _, r := range routes {
		if r.Method != http.MethodGet || posts[r.Template] {
			continue
		}
		formPosts++
		req := httptest.NewRequestWithContext(context.Background(), http.MethodPost, samplePath(r.Template),
			strings.NewReader("a=b"))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Authorization", "Bearer good")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		assert.Equal(t, http.StatusMethodNotAllowed, w.Code, "form POST %s: %s", r.Template, w.Body.String())
		assert.Contains(t, w.Body.String(), "METHOD_NOT_ALLOWED")
		assert.Empty(t, *resolved, "form POST %s 不应进入认证中间件", r.Template)
		assert.Empty(t, backend.take(), "form POST %s 不应到达后端", r.Template)
	}
	assert.Positive(t, formPosts)

	// 方法覆盖不改变路由到的 RPC：GET 带 X-HTTP-Method-Override: DELETE 仍是 GetUser
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/users/"+sampleID, http.NoBody)
	req.Header.Set("Authorization", "Bearer good")
	req.Header.Set("X-HTTP-Method-Override", http.MethodDelete)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, []string{"/iot.iam.v1.UserService/GetUser"}, backend.take())

	// InternalService 没有对外路由
	req = httptest.NewRequestWithContext(context.Background(), http.MethodPost,
		"/iot.iam.v1.InternalService/ResolveAccessKey", http.NoBody)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	assert.Equal(t, http.StatusNotFound, w.Code)
}

func TestSamplePath(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "/api/v1/users/"+sampleID+"/sessions/"+sampleID+":revoke",
		samplePath("/api/v1/{name=users/*/sessions/*}:revoke"))
	assert.Equal(t, "/api/v1/account", samplePath("/api/v1/{account.name=account}"))
	assert.Equal(t, "/api/v1/x/"+sampleID, samplePath("/api/v1/x/{id}"))
}
