//go:build integration

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 包级共享的依赖容器（TEST-26）：每个测试启动独立的 apigw 实例，T1 不在 Valkey 中写入状态。
var valkey *pkgtestutil.Valkey

// unreachableNATS 是不可达的 NATS 地址：T1 不连接 NATS（由 T2 的后台组件在 Run 内建立），配置校验只要求非空。
const unreachableNATS = "nats://127.0.0.1:1"

func TestMain(m *testing.M) { os.Exit(runMain(m)) }

func runMain(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var err error
	if valkey, err = pkgtestutil.StartValkey(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = valkey.Terminate() }()
	return m.Run()
}

// blockedUser 是 fakeIAM 中阻塞到截止时间的用户 ID（504 用例）。
const blockedUser = "0190a6b2-6c1e-7cc0-8000-00000000dead"

// call 是假 iam 收到的一次调用。
type call struct {
	method   string
	md       metadata.MD
	deadline time.Duration // 收到请求时距截止时间的剩余时长
}

// recorder 记录假后端收到的调用。
type recorder struct {
	mu    sync.Mutex
	calls []call
}

// fakeIAM 是 bufconn 上的假 iam：一个匿名方法（Login）与 UserService 的几个方法，记录收到的 metadata 与截止时间。
type fakeIAM struct {
	iamv1.UnimplementedAuthServiceServer
	iamv1.UnimplementedUserServiceServer
	recorder
}

// fakeProduct 是 bufconn 上的假 product：ProductService.GetProduct，记录收到的 metadata 与截止时间。
type fakeProduct struct {
	productv1.UnimplementedProductServiceServer
	recorder
}

func (f *fakeProduct) GetProduct(ctx context.Context, req *productv1.GetProductRequest) (*productv1.Product, error) {
	f.record(ctx, "GetProduct")
	return &productv1.Product{Name: req.GetName(), DisplayName: "灯"}, nil
}

// fakeDevice 是 bufconn 上的假 device（api 模块生成的 DeviceService 服务桩）：GetDevice 与响应含明文密钥的 CreateDevice，
// 记录收到的 metadata 与截止时间。
type fakeDevice struct {
	devicev1.UnimplementedDeviceServiceServer
	recorder
}

// deviceSecretValue 是假 device 在 CreateDevice 响应中返回的明文密钥（核对它不写入幂等记录）。
const deviceSecretValue = "devSecretIdemItValue0123456789ab"

func (f *fakeDevice) GetDevice(ctx context.Context, req *devicev1.GetDeviceRequest) (*devicev1.Device, error) {
	f.record(ctx, "GetDevice")
	return &devicev1.Device{Name: req.GetName(), DisplayName: "温湿度计"}, nil
}

func (f *fakeDevice) CreateDevice(ctx context.Context, req *devicev1.CreateDeviceRequest,
) (*devicev1.CreateDeviceResponse, error) {
	f.record(ctx, "CreateDevice")
	d := req.GetDevice()
	return &devicev1.CreateDeviceResponse{
		Device:       &devicev1.Device{Name: "devices/" + sampleID, Product: d.GetProduct(), DeviceName: d.GetDeviceName()},
		DeviceSecret: deviceSecretValue,
	}, nil
}

// fakePKI 用标记值代替私钥，便于断言日志和幂等记录中没有该字段。
type fakePKI struct {
	pkiv1.UnimplementedDeviceCertificateServiceServer
	recorder
}

const pkiKeyMarker = "unique-private-key-response-marker"

func (f *fakePKI) GenerateDeviceCertificate(ctx context.Context, req *pkiv1.GenerateDeviceCertificateRequest,
) (*pkiv1.GenerateDeviceCertificateResponse, error) {
	f.record(ctx, "GenerateDeviceCertificate")
	return &pkiv1.GenerateDeviceCertificateResponse{
		DeviceCertificate: &pkiv1.DeviceCertificate{
			Name: "deviceCertificates/" + sampleID, ProductKey: req.GetProductKey(), DeviceName: req.GetDeviceName(),
		},
		PrivateKeyPem: pkiKeyMarker,
	}, nil
}

func (f *recorder) record(ctx context.Context, method string) {
	md, _ := metadata.FromIncomingContext(ctx)
	c := call{method: method, md: md.Copy()}
	if dl, ok := ctx.Deadline(); ok {
		c.deadline = time.Until(dl)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, c)
}

func (f *recorder) last(t *testing.T) call {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	require.NotEmpty(t, f.calls, "假后端没有收到调用")
	return f.calls[len(f.calls)-1]
}

func (f *recorder) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// countOf 返回收到的 method 调用次数。
func (f *recorder) countOf(method string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		if c.method == method {
			n++
		}
	}
	return n
}

func (f *fakeIAM) Login(ctx context.Context, _ *iamv1.LoginRequest) (*iamv1.LoginResponse, error) {
	f.record(ctx, "Login")
	return &iamv1.LoginResponse{}, nil
}

func (f *fakeIAM) ListUsers(ctx context.Context, _ *iamv1.ListUsersRequest) (*iamv1.ListUsersResponse, error) {
	f.record(ctx, "ListUsers")
	return &iamv1.ListUsersResponse{Users: []*iamv1.User{{Name: "users/u1", Username: "alice"}}}, nil
}

func (f *fakeIAM) GetUser(ctx context.Context, req *iamv1.GetUserRequest) (*iamv1.User, error) {
	f.record(ctx, "GetUser")
	if req.GetName() == "users/"+blockedUser {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &iamv1.User{Name: req.GetName()}, nil
}

func (f *fakeIAM) DeleteUser(ctx context.Context, _ *iamv1.DeleteUserRequest) (*emptypb.Empty, error) {
	f.record(ctx, "DeleteUser")
	return &emptypb.Empty{}, nil
}

func (f *fakeIAM) BatchCreateUsers(ctx context.Context, _ *iamv1.BatchCreateUsersRequest,
) (*iamv1.BatchCreateUsersResponse, error) {
	f.record(ctx, "BatchCreateUsers")
	return &iamv1.BatchCreateUsersResponse{}, nil
}

// jwksServer 是 httptest 上的 iam JWKS，可切换为不可用（就绪闸门用例）。
type jwksServer struct {
	srv  *httptest.Server
	keys *authn.KeySet
	down atomic.Bool
}

// passGuard 是替换 fail closed 状态桩的测试替身：放行令牌，带 X-Tenant-Id 时返回 TENANT_MISMATCH。
type passGuard struct{}

func (passGuard) Check(_ context.Context, tok biz.UserToken, req biz.UserRequest) (*principal.Principal, error) {
	if req.TargetTenant != "" {
		return nil, biz.ErrTenantMismatch
	}
	return tok.Principal(), nil
}

// env 是运行中的 apigw 实例与它的假依赖。
type env struct {
	cancel  context.CancelFunc
	done    <-chan error
	cfg     *conf.Config
	handle  *Handle
	iam     *fakeIAM
	product *fakeProduct
	device  *fakeDevice
	pki     *fakePKI
	jwks    *jwksServer
	users   *authn.UserTokenIssuer
	gwKeys  *authn.KeySet
	logs    *syncBuffer
	conns   map[string]*grpc.ClientConn
	baseURL string
}

// syncBuffer 是并发安全的日志缓冲。
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type envOptions struct {
	listeners map[string]*bufconn.Listener // 为指定后端提供独立的监听，便于单独阻塞与停止
	keepGuard bool                         // 使用钩子装配的状态判定（T2 的 Guard），不以测试替身替换
	jwksDown  bool                         // JWKS 起始不可用（不等待就绪）
	mutate    func(*conf.Config)
}

func newJWKS(t *testing.T) *jwksServer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	j := &jwksServer{keys: ks}
	inner := authn.JWKSHandler(ks, time.Minute)
	j.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if j.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		inner.ServeHTTP(w, r)
	}))
	t.Cleanup(j.srv.Close)
	return j
}

// testConfig 返回连接测试容器、后端为 bufconn 的开发配置（监听随机端口）。
func testConfig(jwksURL, signingKeyPEM string) conf.Config {
	cfg := conf.DefaultConfig()
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Log.Level = "info"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.HTTP.Addr = "127.0.0.1:0"
	for name := range cfg.Backends {
		cfg.Backends[name] = conf.BackendConfig{ClientConfig: grpcx.ClientConfig{Target: "passthrough:///bufnet"}}
	}
	cfg.IAMInternal.Target = "passthrough:///bufnet"
	cfg.JWKS.URL = jwksURL
	cfg.Cache.Addrs = []string{valkey.Addr}
	cfg.Cache.Username = ""
	cfg.Cache.Password = valkey.Password
	cfg.NATS.Servers = []string{unreachableNATS}
	cfg.PrincipalToken.Keys = map[string]conf.SigningKeyConfig{"apigwdev1": {PrivateKey: signingKeyPEM}}
	return cfg
}

func startEnv(t *testing.T, o envOptions) *env {
	t.Helper()
	e := &env{
		iam: &fakeIAM{}, product: &fakeProduct{}, device: &fakeDevice{}, pki: &fakePKI{},
		jwks: newJWKS(t), logs: &syncBuffer{},
		conns: map[string]*grpc.ClientConn{},
	}
	e.jwks.down.Store(o.jwksDown)
	// 各后端的假服务注册在同一个 bufconn 上，各后端连接都拨到这里（按方法全名区分）
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	iamv1.RegisterAuthServiceServer(gs, e.iam)
	iamv1.RegisterUserServiceServer(gs, e.iam)
	productv1.RegisterProductServiceServer(gs, e.product)
	devicev1.RegisterDeviceServiceServer(gs, e.device)
	pkiv1.RegisterDeviceCertificateServiceServer(gs, e.pki)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	gen, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	gwKey, err := authn.NewSigningKey("apigwdev1", gen.PrivateKey) // kid 与配置 principal_token.keys 的键一致
	require.NoError(t, err)
	e.gwKeys, err = authn.NewKeySet(&gwKey)
	require.NoError(t, err)
	pem, err := gwKey.MarshalPEM()
	require.NoError(t, err)
	e.users, err = authn.NewUserTokenIssuer(authn.DefaultUserTokenConfig(), e.jwks.keys, clock.Real(), idgen.V7{})
	require.NoError(t, err)

	cfg := testConfig(e.jwks.srv.URL+"/.well-known/jwks.json", string(pem))
	for name := range o.listeners {
		c := cfg.Backends[name]
		c.Target = "passthrough:///" + name
		cfg.Backends[name] = c
	}
	if o.mutate != nil {
		o.mutate(&cfg)
	}
	require.NoError(t, cfg.Validate())
	e.cfg = &cfg

	ro := registerOptions{
		dialOptions: []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, target string) (net.Conn, error) {
			if backend := o.listeners[target]; backend != nil {
				return backend.DialContext(ctx)
			}
			return lis.DialContext(ctx)
		})},
		onBackendConn: func(name string, conn *grpc.ClientConn) { e.conns[name] = conn },
	}
	if !o.keepGuard {
		ro.stages = func(s *stages) { s.userGuard = passGuard{} }
	}
	ctx, cancel := context.WithCancel(context.Background())
	h, err := newWith(ctx, &cfg, ro, app.WithLogWriter(e.logs), app.WithoutDefaultLogger())
	require.NoError(t, err)
	e.handle = h
	e.baseURL = "http://" + h.HTTPAddr()
	done := make(chan error, 1)
	e.cancel, e.done = cancel, done
	go func() {
		defer close(done)
		done <- h.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Error("apigw 未在 30 秒内退出")
		}
	})
	require.Eventually(t, func() bool { return h.AdminAddr() != "" }, 10*time.Second, 20*time.Millisecond)
	if !o.jwksDown {
		require.Eventually(t, func() bool { return e.ready() }, 10*time.Second, 20*time.Millisecond, "apigw 未就绪")
	}
	return e
}

func (e *env) ready() bool {
	resp, err := http.Get("http://" + e.handle.AdminAddr() + "/readyz") //nolint:noctx // 测试中的就绪轮询
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (e *env) token(t *testing.T) string {
	t.Helper()
	tok, _, err := e.users.Issue(authn.UserClaims{Subject: "u1", TenantID: "t1", SessionID: "s1", Roles: []string{"r"}})
	require.NoError(t, err)
	return tok
}

type reply struct {
	status int
	header http.Header
	body   httpx.ErrorBody
	raw    string
}

func (e *env) do(t *testing.T, method, path, body string, headers map[string]string) reply {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, e.baseURL+path, strings.NewReader(body))
	require.NoError(t, err)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	r := reply{status: resp.StatusCode, header: resp.Header, raw: string(raw)}
	if resp.StatusCode >= 400 && strings.HasPrefix(resp.Header.Get("Content-Type"), "application/json") {
		require.NoError(t, json.Unmarshal(raw, &r.body), r.raw)
	}
	return r
}

// verifyPrincipal 以 apigw 的公钥按受众 iot-internal-iam 校验后端收到的内部令牌。
func (e *env) verifyPrincipal(t *testing.T, md metadata.MD) *principal.Principal {
	t.Helper()
	p, err := e.verifyPrincipalFor(t, md, authn.AudienceInternalIAM)
	require.NoError(t, err)
	return p
}

// verifyPrincipalFor 以 apigw 的公钥按给定受众校验后端收到的内部令牌。
func (e *env) verifyPrincipalFor(t *testing.T, md metadata.MD, audience string) (*principal.Principal, error) {
	t.Helper()
	toks := md.Get("x-iot-principal")
	require.Len(t, toks, 1)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = audience
	v, err := authn.NewPrincipalTokenVerifier(cfg, e.gwKeys, clock.Real())
	require.NoError(t, err)
	return v.VerifyPrincipalToken(context.Background(), toks[0])
}

// whitelist 是设计第 8.3 节的出站 metadata 白名单，transportKeys 为 gRPC 传输层自带的键。
var (
	whitelist = []string{
		"x-iot-principal", "x-request-id", "accept-language", "if-match", "x-iot-client-ip", "x-iot-user-agent",
	}
	transportKeys = []string{":authority", "content-type", "user-agent", "grpc-accept-encoding"}
)

func assertWhitelisted(t *testing.T, md metadata.MD) {
	t.Helper()
	for k := range md {
		assert.True(t, slices.Contains(whitelist, k) || slices.Contains(transportKeys, k), "后端收到白名单外的键 %s", k)
	}
}

// forgedHeaders 是客户端试图伪造主体、客户端信息与网关行为的请求头（第 16 节安全用例）。
var forgedHeaders = map[string]string{
	"Grpc-Metadata-X-Iot-Principal": "forged",
	"Grpc-Metadata-X-Iot-Client-Ip": "6.6.6.6",
	"X-Iot-Client-Ip":               "6.6.6.6",
	"X-Iot-User-Agent":              "forged",
	"X-Forwarded-For":               "6.6.6.6",
	"X-Forwarded-Host":              "evil.example.com",
	"Forwarded":                     "for=6.6.6.6",
	"X-Real-Ip":                     "6.6.6.6",
	"Cookie":                        "sid=x",
}

func merge(ms ...map[string]string) map[string]string {
	out := map[string]string{}
	for _, m := range ms {
		for k, v := range m {
			out[k] = v
		}
	}
	return out
}

func TestUserTokenToBackend(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{})
	r := e.do(t, http.MethodGet, "/api/v1/users", "", merge(forgedHeaders, map[string]string{
		"Authorization": "Bearer " + e.token(t), "X-Request-Id": "req-it-1", "Accept-Language": "en",
		"Idempotency-Key": "k1", "User-Agent": "it-agent/1.0",
	}))
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, r.raw, `"alice"`)
	assert.Equal(t, "req-it-1", r.header.Get("X-Request-Id"))
	assert.Equal(t, "nosniff", r.header.Get("X-Content-Type-Options"))
	c := e.iam.last(t)
	assert.Equal(t, "ListUsers", c.method)
	assertWhitelisted(t, c.md)
	p := e.verifyPrincipal(t, c.md)
	assert.Equal(t, principal.TypeUser, p.Type)
	assert.Equal(t, "u1", p.ID)
	assert.Equal(t, "t1", p.TenantID)
	assert.Equal(t, "s1", p.SessionID)
	assert.Equal(t, []string{"127.0.0.1"}, c.md.Get("x-iot-client-ip"), "对端不是可信代理，忽略伪造的转发头")
	assert.Equal(t, []string{"it-agent/1.0"}, c.md.Get("x-iot-user-agent"))
	assert.Equal(t, []string{"req-it-1"}, c.md.Get("x-request-id"))
	assert.Equal(t, []string{"en"}, c.md.Get("accept-language"))

	// 访问日志（不采样，INFO）带还原的客户端 IP、主体与路由，不含令牌
	require.Eventually(t, func() bool { return strings.Contains(e.logs.String(), "req-it-1") }, 5*time.Second,
		20*time.Millisecond)
	line := logLine(t, e.logs.String(), "req-it-1")
	assert.Equal(t, "INFO", line["level"])
	assert.Equal(t, "127.0.0.1", line["client_ip"])
	assert.Equal(t, "jwt", line["auth"])
	assert.Equal(t, "/iot.iam.v1.UserService/ListUsers", line["rpc"])
	assert.Equal(t, "t1", line["tenant_id"])
	assert.Equal(t, "u1", line["user_id"])
	assert.Equal(t, "user", line["principal_type"])
	assert.Equal(t, "/api/v1/users", line["route"])
	assert.NotContains(t, e.logs.String(), e.token(t)[:20], "访问日志不含令牌")
}

// TestProductBackend 经完整的北向处理链调用 product 的路由（product 设计第 19 节 T6）：请求到达 product 后端，内部令牌的
// 受众是 iot-internal（不能重放到 iam）；请求计数按路由模板区分，耗时 histogram 的 route 固定为 "*"（G-N-6 方案 b）。
func TestProductBackend(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{})
	r := e.do(t, http.MethodGet, "/api/v1/products/"+sampleID, "", map[string]string{
		"Authorization": "Bearer " + e.token(t), "X-Request-Id": "req-product-1",
	})
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, r.raw, `"displayName":"灯"`)
	assert.Zero(t, e.iam.count(), "product 路由不到达 iam")
	c := e.product.last(t)
	assert.Equal(t, "GetProduct", c.method)
	assertWhitelisted(t, c.md)
	assert.Equal(t, []string{"req-product-1"}, c.md.Get("x-request-id"))
	p, err := e.verifyPrincipalFor(t, c.md, "iot-internal")
	require.NoError(t, err)
	assert.Equal(t, principal.TypeUser, p.Type)
	assert.Equal(t, "u1", p.ID)
	assert.Equal(t, "t1", p.TenantID)
	_, err = e.verifyPrincipalFor(t, c.md, authn.AudienceInternalIAM)
	require.Error(t, err, "发往 product 的令牌不能被 iam 接受")

	r = e.do(t, http.MethodGet, "/api/v1/users", "", map[string]string{"Authorization": "Bearer " + e.token(t)})
	require.Equal(t, http.StatusOK, r.status, r.raw)

	m := e.metrics(t)
	assert.Contains(t, m, `iot_http_requests_total{code="200",method="GET",route="/api/v1/{name=products/*}",server="api"} 1`)
	assert.Contains(t, m, `iot_http_requests_total{code="200",method="GET",route="/api/v1/users",server="api"} 1`)
	assert.Contains(t, m, `iot_http_request_duration_seconds_count{method="GET",route="*",server="api"} 2`,
		"两个后端的路由合并为一组耗时序列")
	for l := range strings.Lines(m) {
		if strings.HasPrefix(l, "iot_http_request_duration_seconds") {
			assert.Contains(t, l, `route="*"`, "耗时 histogram 不按路由区分：%s", l)
		}
	}
}

// TestDeviceBackend 经完整的北向处理链调用 device 的路由（device 设计第 19 节 T7）：请求到达 device 后端、不到达 iam，
// 内部令牌的受众是 iot-internal；返回明文密钥的 CreateDevice 不可回放（D19）：同键重试返回 409 completed_not_replayable，
// 后端只执行一次，明文密钥不出现在 409 响应与 Valkey 的幂等记录中。
func TestDeviceBackend(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{})
	auth := map[string]string{"Authorization": "Bearer " + e.token(t)}
	r := e.do(t, http.MethodGet, "/api/v1/devices/"+sampleID, "", merge(auth, map[string]string{
		"X-Request-Id": "req-device-1",
	}))
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, r.raw, `"displayName":"温湿度计"`)
	assert.Zero(t, e.iam.count(), "device 路由不到达 iam")
	assert.Zero(t, e.product.count(), "device 路由不到达 product")
	c := e.device.last(t)
	assert.Equal(t, "GetDevice", c.method)
	assertWhitelisted(t, c.md)
	assert.Equal(t, []string{"req-device-1"}, c.md.Get("x-request-id"))
	p, err := e.verifyPrincipalFor(t, c.md, "iot-internal")
	require.NoError(t, err)
	assert.Equal(t, principal.TypeUser, p.Type)
	assert.Equal(t, "u1", p.ID)
	assert.Equal(t, "t1", p.TenantID)
	_, err = e.verifyPrincipalFor(t, c.md, authn.AudienceInternalIAM)
	require.Error(t, err, "发往 device 的令牌不能被 iam 接受")

	body := `{"product":"products/` + sampleID + `","deviceName":"sensor-01"}`
	h := merge(auth, map[string]string{"Idempotency-Key": idgen.NewString()})
	r = e.do(t, http.MethodPost, "/api/v1/devices", body, h)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, r.raw, deviceSecretValue, "首次响应照常返回明文密钥")
	r = e.do(t, http.MethodPost, "/api/v1/devices", body, h)
	assert.Equal(t, http.StatusConflict, r.status, r.raw)
	assert.Equal(t, "completed_not_replayable", detail(r, "idempotency_state"))
	assert.NotContains(t, r.raw, deviceSecretValue)
	assert.Equal(t, 1, e.device.countOf("CreateDevice"), "不可回放的路由同样至多执行一次")
	assertNotInIdempotency(t, deviceSecretValue)

	m := e.metrics(t)
	assert.Contains(t, m, `iot_apigw_idempotency_requests_total{result="not_replayable"} 1`)
	assert.Contains(t, m, `iot_http_requests_total{code="200",method="GET",route="/api/v1/{name=devices/*}",server="api"} 1`)
	assert.Contains(t, m, `iot_http_requests_total{code="200",method="POST",route="/api/v1/devices",server="api"} 1`)
	assert.Contains(t, m, `iot_http_requests_total{code="409",method="POST",route="/api/v1/devices",server="api"} 1`)
}

// TestPKIBackend 经完整网关调用代生成，确保同键重试无法再次取得设备私钥。
func TestPKIBackend(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{})
	h := map[string]string{
		"Authorization":   "Bearer " + e.token(t),
		"Idempotency-Key": idgen.NewString(), "X-Request-Id": "req-pki-1",
	}
	const (
		path = "/api/v1/deviceCertificates:generate"
		body = `{"productKey":"a1B2c3D4e5F","deviceName":"pump-001"}`
	)
	r := e.do(t, http.MethodPost, path, body, h)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, r.raw, `"privateKeyPem":"`+pkiKeyMarker+`"`)
	assert.Contains(t, r.raw, `"deviceName":"pump-001"`)
	c := e.pki.last(t)
	assertWhitelisted(t, c.md)
	assert.Equal(t, []string{"req-pki-1"}, c.md.Get("x-request-id"))
	p, err := e.verifyPrincipalFor(t, c.md, audienceInternal)
	require.NoError(t, err)
	assert.Equal(t, principal.TypeUser, p.Type)
	assert.Equal(t, "t1", p.TenantID)
	_, err = e.verifyPrincipalFor(t, c.md, authn.AudienceInternalIAM)
	require.Error(t, err)

	r = e.do(t, http.MethodPost, path, body, h)
	require.Equal(t, http.StatusConflict, r.status, r.raw)
	assert.Equal(t, "completed_not_replayable", detail(r, "idempotency_state"))
	assert.NotContains(t, r.raw, pkiKeyMarker)
	assert.Equal(t, 1, e.pki.countOf("GenerateDeviceCertificate"))
	assert.Zero(t, e.iam.count()+e.product.count()+e.device.count())
	assertNotInIdempotency(t, pkiKeyMarker)
	require.Eventually(t, func() bool { return strings.Contains(e.logs.String(), "req-pki-1") }, 5*time.Second, 10*time.Millisecond)
	assert.NotContains(t, e.logs.String(), pkiKeyMarker)
	assert.Contains(t, e.metrics(t), `iot_apigw_idempotency_requests_total{result="not_replayable"} 1`)
}

// assertNotInIdempotency 核对所有幂等记录中没有一次性交付的标记值。
func assertNotInIdempotency(t *testing.T, marker string) {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password})
	t.Cleanup(func() { _ = rdb.Close() })
	ctx := t.Context()
	keys, err := rdb.Keys(ctx, "iot:apigw:idem:*").Result()
	require.NoError(t, err)
	require.NotEmpty(t, keys, "应写入幂等记录")
	for _, k := range keys {
		fields, err := rdb.HGetAll(ctx, k).Result()
		require.NoError(t, err)
		for f, v := range fields {
			assert.NotContains(t, v, marker, "%s 的字段 %s", k, f)
		}
	}
}

// logLine 返回包含 marker 的访问日志行。
func logLine(t *testing.T, logs, marker string) map[string]any {
	t.Helper()
	for l := range strings.Lines(logs) {
		if strings.Contains(l, marker) && strings.Contains(l, `"status"`) {
			var m map[string]any
			require.NoError(t, json.Unmarshal([]byte(l), &m))
			return m
		}
	}
	t.Fatalf("没有找到包含 %s 的访问日志", marker)
	return nil
}

func TestAnonymousRoute(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{})
	r := e.do(t, http.MethodPost, "/api/v1/auth:login", `{"username":"a","password":"b"}`, merge(forgedHeaders,
		map[string]string{"Authorization": "Bearer garbage", "X-Tenant-Id": "t9", "Idempotency-Key": "k"}))
	require.Equal(t, http.StatusOK, r.status, r.raw)
	c := e.iam.last(t)
	assert.Equal(t, "Login", c.method)
	assertWhitelisted(t, c.md)
	p := e.verifyPrincipal(t, c.md)
	assert.Equal(t, principal.TypeService, p.Type, "匿名路由只附 apigw 服务令牌")
	assert.Equal(t, "apigw", p.ID)
	assert.Equal(t, []string{"127.0.0.1"}, c.md.Get("x-iot-client-ip"))
}

// TestStubsFailClosed：状态表不可用（租户状态表从未同步：iam_internal 不可达）时已认证请求 fail closed，签名头格式非法的
// AK/SK 请求返回 401，匿名路由不经状态判定。
func TestStubsFailClosed(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{keepGuard: true})
	tok, _, err := e.users.Issue(authn.UserClaims{
		Subject: idgen.NewString(), TenantID: idgen.NewString(), SessionID: idgen.NewString(), Roles: []string{"r"},
	})
	require.NoError(t, err)
	tok = "Bearer " + tok
	r := e.do(t, http.MethodGet, "/api/v1/users", "", map[string]string{"Authorization": tok})
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "UNAVAILABLE", r.body.Reason)
	assert.Equal(t, "1", r.header.Get("Retry-After"))

	r = e.do(t, http.MethodGet, "/api/v1/users", "", map[string]string{"Authorization": tok, "X-Tenant-Id": "t9"})
	assert.Equal(t, http.StatusForbidden, r.status, r.raw)
	assert.Equal(t, "TENANT_MISMATCH", r.body.Reason)

	r = e.do(t, http.MethodGet, "/api/v1/users", "", map[string]string{
		"X-Iot-AccessKey": "ak1-00000000000000000000000000000001-x", "X-Iot-Signature": "s",
	})
	assert.Equal(t, http.StatusUnauthorized, r.status, r.raw)
	assert.Equal(t, "SIGNATURE_INVALID", r.body.Reason, "签名头格式非法，不查询 AK")

	r = e.do(t, http.MethodGet, "/api/v1/users", "", nil)
	assert.Equal(t, http.StatusUnauthorized, r.status, r.raw)
	assert.Zero(t, e.iam.count(), "fail closed 的请求不到达后端")

	// 匿名路由不经状态桩，照常可用
	r = e.do(t, http.MethodPost, "/api/v1/auth:login", `{}`, map[string]string{"X-Tenant-Id": "t9"})
	assert.Equal(t, http.StatusOK, r.status, r.raw)
}

func TestGatewayGuards(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{mutate: func(c *conf.Config) { c.Gateway.MaxBodyBytes = conf.KiB }})
	auth := map[string]string{"Authorization": "Bearer " + e.token(t)}

	// form POST 到只有 GET 的路由：405 而不是 500，不到达后端
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, e.baseURL+"/api/v1/users:batchGet",
		strings.NewReader("names=users/u1"))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Authorization", auth["Authorization"])
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	assert.Equal(t, http.StatusMethodNotAllowed, resp.StatusCode, string(body))
	assert.Contains(t, string(body), "METHOD_NOT_ALLOWED")

	// 方法覆盖不改变路由到的 RPC
	id := "0190a6b2-6c1e-7cc0-8000-000000000001"
	r := e.do(t, http.MethodGet, "/api/v1/users/"+id, "", merge(auth, map[string]string{
		"X-HTTP-Method-Override": "DELETE",
	}))
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Equal(t, "GetUser", e.iam.last(t).method)

	// 客户端的 Grpc-Timeout 无效：后端看到的截止时间等于 gateway.request_timeout
	for _, v := range []string{"1n", "1H"} {
		r = e.do(t, http.MethodGet, "/api/v1/users/"+id, "", merge(auth, map[string]string{"Grpc-Timeout": v}))
		require.Equal(t, http.StatusOK, r.status, r.raw)
		dl := e.iam.last(t).deadline
		assert.Greater(t, dl, e.cfg.Gateway.RequestTimeout-time.Second, "Grpc-Timeout %s", v)
		assert.LessOrEqual(t, dl, e.cfg.Gateway.RequestTimeout, "Grpc-Timeout %s", v)
	}

	// 请求体超过上限：413
	big := `{"requests":[{"user":{"username":"` + strings.Repeat("a", 2*conf.KiB) + `"}}]}`
	r = e.do(t, http.MethodPost, "/api/v1/users:batchCreate", big, auth)
	assert.Equal(t, http.StatusRequestEntityTooLarge, r.status, r.raw)
	assert.Equal(t, "REQUEST_BODY_TOO_LARGE", r.body.Reason)

	// InternalService 与 testing.v1 没有对外路由
	calls := e.iam.count()
	for _, p := range []string{
		"/api/v1/testing/echo", "/api/v1/testing/public-echo/x", "/iot.iam.v1.InternalService/ResolveAccessKey",
		"/api/v1/internal/accessKeys:resolve",
	} {
		r = e.do(t, http.MethodPost, p, `{}`, auth)
		assert.Equal(t, http.StatusNotFound, r.status, p)
		assert.Equal(t, "ROUTE_NOT_FOUND", r.body.Reason, p)
	}
	assert.Equal(t, calls, e.iam.count())

	// 北向 JWKS 与 iam 相同
	r = e.do(t, http.MethodGet, "/.well-known/jwks.json", "", nil)
	require.Equal(t, http.StatusOK, r.status)
	want, err := json.Marshal(e.jwks.keys.JWKS())
	require.NoError(t, err)
	assert.JSONEq(t, string(want), r.raw)
	assert.Equal(t, "public, max-age=300", r.header.Get("Cache-Control"))
}

func TestBackendTimeout(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{mutate: func(c *conf.Config) { c.Gateway.RequestTimeout = time.Second }})
	r := e.do(t, http.MethodGet, "/api/v1/users/"+blockedUser, "", map[string]string{
		"Authorization": "Bearer " + e.token(t), "Accept-Language": "en", "X-Request-Id": "req-timeout",
	})
	assert.Equal(t, http.StatusGatewayTimeout, r.status, r.raw)
	assert.Equal(t, "TIMEOUT", r.body.Reason)
	assert.Equal(t, "Request timed out", r.body.Message, "网关本地超时按目录本地化，不是 context deadline exceeded")
	require.Eventually(t, func() bool { return strings.Contains(e.logs.String(), "req-timeout") }, 5*time.Second,
		20*time.Millisecond)
	line := logLine(t, e.logs.String(), "req-timeout")
	assert.Equal(t, "TIMEOUT", line["error_reason"])
	assert.Equal(t, "ERROR", line["level"])
}

func TestBypassAuthMiddleware(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{})
	// 用同一个后端连接注册到没有认证中间件的 ServeMux：TokenSource 没有认证结果，调用失败，后端收不到 x-iot-principal
	mux := runtime.NewServeMux(httpx.GatewayOptions(httpx.ErrorWriter{})...)
	require.NoError(t, iamv1.RegisterUserServiceHandler(context.Background(), mux, e.conns["iam"]))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/api/v1/users", http.NoBody))
	assert.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
	assert.Zero(t, e.iam.count())
	assert.Contains(t, e.logs.String(), "出站调用缺少认证结果")
	assert.Contains(t, e.metrics(t), `iot_apigw_outbound_token_errors_total{reason="no_auth_result"} 1`)
}

func (e *env) metrics(t *testing.T) string {
	t.Helper()
	resp, err := http.Get("http://" + e.handle.AdminAddr() + "/metrics") //nolint:noctx // 测试读取指标
	require.NoError(t, err)
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(b)
}

func TestReadinessGate(t *testing.T) {
	t.Parallel()
	e := startEnv(t, envOptions{jwksDown: true})
	// JWKS 首次拉取成功之前不就绪，首次成功后保持就绪
	assert.False(t, e.ready())
	r := e.do(t, http.MethodGet, "/api/v1/users", "", map[string]string{"Authorization": "Bearer " + e.token(t)})
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "1", r.header.Get("Retry-After"), "JWKS 不可用带 Retry-After（设计第 8.4 节）")
	r = e.do(t, http.MethodGet, "/.well-known/jwks.json", "", nil)
	assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
	assert.Equal(t, "1", r.header.Get("Retry-After"))
	e.jwks.down.Store(false)
	require.Eventually(t, e.ready, 15*time.Second, 50*time.Millisecond, "JWKS 恢复后应就绪")
	// 首次成功后保持就绪
	e.jwks.down.Store(true)
	assert.True(t, e.ready())

	m := e.metrics(t)
	bucket := `iot_http_request_duration_seconds_bucket{method="GET",route="*",server="api",le="%s"}`
	assert.Contains(t, m, fmt.Sprintf(bucket, "0.005"), "北向专用桶")
	assert.NotContains(t, m, fmt.Sprintf(bucket, "0.001"))
	assert.NotContains(t, m, fmt.Sprintf(bucket, "10"))
	assert.Contains(t, m, `iot_apigw_auth_requests_total{auth="jwt",result="unavailable"}`)
	assert.Contains(t, m, "iot_authn_jwks_last_success_timestamp_seconds")
}

// deadAddr 返回一个占用后关闭的本地地址：连接必然失败。
func deadAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 取一个已关闭的端口
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())
	return addr
}

// TestValkeyDownKeepsReadiness：Valkey 不可用不阻塞启动与就绪（设计第 14 节），匿名路由不依赖 Valkey。
func TestValkeyDownKeepsReadiness(t *testing.T) {
	t.Parallel()
	dead := deadAddr(t)
	// startEnv 断言装配成功且 /readyz 为 200
	e := startEnv(t, envOptions{mutate: func(c *conf.Config) { c.Cache.Addrs = []string{dead} }})
	r := e.do(t, http.MethodPost, "/api/v1/auth:login", `{"username":"a","password":"b"}`, nil)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.True(t, e.ready())
}

// TestNATSDownKeepsReadiness：NATS 停止时 apigw 启动后能就绪并处理已认证请求（设计第 12、14、16 节）。
func TestNATSDownKeepsReadiness(t *testing.T) {
	t.Parallel()
	dead := deadAddr(t)
	// startEnv 断言装配成功且 /readyz 为 200；状态桩由测试替身替换
	e := startEnv(t, envOptions{mutate: func(c *conf.Config) {
		c.NATS.Servers = []string{"nats://" + dead}
		c.NATS.ConnectTimeout = time.Second
	}})
	r := e.do(t, http.MethodGet, "/api/v1/users", "", map[string]string{"Authorization": "Bearer " + e.token(t)})
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Equal(t, "ListUsers", e.iam.last(t).method)
	r = e.do(t, http.MethodPost, "/api/v1/auth:login", `{"username":"a","password":"b"}`, nil)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.True(t, e.ready())
}

func TestStartupFailures(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	busy, err := net.Listen("tcp", "127.0.0.1:0") //nolint:noctx // 占用端口制造监听冲突
	require.NoError(t, err)
	t.Cleanup(func() { _ = busy.Close() })
	cases := map[string]struct {
		mutate func(*conf.Config)
		want   string
	}{
		"后端配置与登记表不一致": {
			func(c *conf.Config) { c.Backends["unregistered"] = c.Backends["iam"] }, "不一致",
		},
		"HTTP 端口冲突": {func(c *conf.Config) { c.HTTP.Addr = busy.Addr().String() }, "监听 HTTP"},
		"可信代理非法":    {func(c *conf.Config) { c.Gateway.TrustedProxies = []string{"x"} }, "CIDR"},
	}
	for name, c := range cases {
		cfg := testConfig("http://127.0.0.1:1/.well-known/jwks.json", string(pem))
		c.mutate(&cfg)
		_, err := New(ctx, &cfg, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), c.want, name)
	}

	// Serve 先加载配置：缺少必填项时直接失败
	require.Error(t, Serve(ctx, filepath.Join(t.TempDir(), "absent.yaml")))

	// Register 在调用方提供的 app 上装配（allinone 复用）
	cfg := testConfig("http://127.0.0.1:1/.well-known/jwks.json", string(pem))
	a, err := app.New(ctx, cfg.App, app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	h, err := Register(ctx, a, &cfg)
	require.NoError(t, err)
	assert.NotEmpty(t, h.HTTPAddr())
	require.NoError(t, h.httpLn.Close())
	require.NoError(t, a.Close(ctx))
}
