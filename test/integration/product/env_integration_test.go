//go:build integration

package product

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/services/product/server"
)

const (
	// 各签发方的 kid（小写字母数字，与部署中的 kid 约定相同）。
	apigwKID   = "apigwit1"
	deviceKID  = "deviceit1"
	dataKID    = "datait1"
	productKID = "productit1"
	// productAdminRole 是替身 iam 授予全部 product 权限的角色。
	productAdminRole = "product_admin"
	// readyWait 是进程就绪等启动阶段的等待上限。
	readyWait = 45 * time.Second
)

// signer 以一把内部令牌签名密钥签发主体令牌（受众 iot-internal）。
type signer struct {
	issuer *authn.PrincipalTokenIssuer
	// public 与 private 为公钥与私钥 PEM（公钥登记到 product 的 principal_token.keys，product 自身的私钥经配置注入）。
	public, private string
}

// newSigner 生成 kid 的签名密钥与签发器。
func newSigner(t *testing.T, kid string) *signer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := k.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	ks, err := authn.NewKeySetFromConfig(authn.KeySetConfig{
		Active: kid, Keys: []authn.KeyConfig{{ID: kid, PrivateKey: string(priv)}},
	})
	require.NoError(t, err)
	iss, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	return &signer{issuer: iss, public: string(pub), private: string(priv)}
}

// serviceTokens 以 service 的服务身份签发令牌（grpcx.TokenSource），模拟下游服务经 pkg/productclient 调用。
func (s *signer) serviceTokens(t *testing.T, service string) grpcx.TokenSource {
	t.Helper()
	src, err := authn.NewServiceTokenSource(s.issuer, service, authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	return src
}

// fakeIAM 是 iam InternalService 的替身：productAdminRole 拥有全部 product 权限。
type fakeIAM struct {
	iamv1.UnimplementedInternalServiceServer
}

// ResolveRolePermissions 实现 iamv1.InternalServiceServer。
func (fakeIAM) ResolveRolePermissions(_ context.Context, req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	var perms []string
	if req.GetRole() == productAdminRole {
		perms = []string{"product:*:*"}
	}
	return &iamv1.ResolveRolePermissionsResponse{Permissions: perms, PermVersion: 1}, nil
}

// unusedScriptPool 用于未绑定脚本的产品。任何草稿调用都会使测试失败。
type unusedScriptPool struct {
	scriptv1.UnimplementedInternalServiceServer
	t *testing.T
}

// RunDraftScript 拒绝执行任何脚本。
func (s unusedScriptPool) RunDraftScript(context.Context, *scriptv1.RunDraftScriptRequest,
) (*scriptv1.RunDraftScriptResponse, error) {
	s.t.Error("未配置脚本的 JSON 产品不应调用脚本池")
	return nil, status.Error(codes.FailedPrecondition, "场景未配置脚本")
}

// startFakeBackends 让 iam 和脚本池替身共用一个本机临时端口。
func startFakeBackends(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	iamv1.RegisterInternalServiceServer(s, fakeIAM{})
	scriptv1.RegisterInternalServiceServer(s, unusedScriptPool{t: t})
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	t.Cleanup(func() {
		s.Stop()
		require.NoError(t, <-done)
	})
	return ln.Addr().String()
}

// logBuffer 是并发安全的日志缓冲：测试失败时输出，便于排查。
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// stack 是进程内运行的 product 及其调用方。
type stack struct {
	handle *server.Handle
	// gw 签发用户主体令牌（模拟 apigw 转码后的调用）。
	gw *signer
	// conn 是经 gRPC 调用 product 对外服务的连接（每次调用在 metadata 中携带主体令牌）。
	conn *grpc.ClientConn
	// device、data 以下游服务的身份调用内部接口（白名单见 product 的 internal.callers 默认值）。
	device, data *productclient.Client
	// cache 经 data 的客户端回源，由 broadcast 订阅 dom.product.product.changed 失效。
	cache *productclient.Cache
	// metrics 是缓存与广播组件的指标注册表。
	metrics *prometheus.Registry
	nats    *mq.Conn
}

// startStack 迁移独立测试库并启动 product，再以下游服务的身份建立 productclient 客户端、缓存与广播订阅。
func startStack(t *testing.T) *stack {
	t.Helper()
	logs := &logBuffer{}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("product 的 WARN 及以上日志：\n%s", logs.String())
		}
	})
	s := &stack{gw: newSigner(t, apigwKID)}
	device, data := newSigner(t, deviceKID), newSigner(t, dataKID)
	self := newSigner(t, productKID)

	ctx := context.Background()
	d := pg.NewDatabase(t)
	pool := func(dsn string) db.Config {
		c := db.DefaultConfig("product-scenario")
		c.DSN, c.Password = dsn, d.Password
		return c
	}
	cfg := conf.DefaultConfig()
	cfg.App.Log.Level = "warn"
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.GRPC.Addr = "127.0.0.1:0"
	cfg.DB = pool(d.AppDSN)
	cfg.Migrate.Config = pool(d.MigratorDSN)
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.NATS.Servers = []string{natsURL}
	cfg.NATS.User = ""
	cfg.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	backend := "passthrough:///" + startFakeBackends(t)
	cfg.IAM.Target = backend
	cfg.Script.Pools = map[string]grpcx.ClientConfig{"p0": {Target: backend, MaxAttempts: 1}}
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: productKID, Keys: map[string]conf.ServiceKey{
		productKID: {PrivateKey: self.private},
	}}
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		apigwKID:  {PublicKey: s.gw.public, Service: "apigw", PrincipalTypes: []string{"user", "app", "service"}},
		deviceKID: {PublicKey: device.public, Service: "device", PrincipalTypes: []string{"service"}},
		dataKID:   {PublicKey: data.public, Service: "data", PrincipalTypes: []string{"service"}},
	}
	cfg.Pagination.Key = strings.Repeat("p", 40)
	require.NoError(t, cfg.Validate())
	require.NoError(t, server.RunMigrate(ctx, &cfg, []string{db.MigrateUp}, io.Discard))

	h, err := server.New(ctx, &cfg, app.WithLogWriter(logs), app.WithoutDefaultLogger())
	require.NoError(t, err)
	s.handle = h
	run(t, "product", h.Run)
	require.Eventually(t, func() bool { return ready(ctx, h.AdminAddr()) }, readyWait, 50*time.Millisecond,
		"product 未就绪")

	target := grpcx.DefaultClientConfig("passthrough:///" + h.GRPCAddr())
	s.conn, err = grpcx.Dial(target, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.conn.Close() })
	s.device = s.downstream(t, target, device.serviceTokens(t, "device"))
	s.data = s.downstream(t, target, data.serviceTokens(t, "data"))

	// 下游的产品缓存：经 data 的客户端回源，广播组件订阅 dom.product.product.changed（与下游服务的装配相同）
	s.metrics = prometheus.NewRegistry()
	opts := productclient.DefaultOptions()
	opts.Clock, opts.Registerer = clock.Real(), s.metrics
	s.cache, err = productclient.NewCache(s.data, opts)
	require.NoError(t, err)
	mc := mq.DefaultConfig()
	mc.Name, mc.Servers = "product-scenario", []string{natsURL}
	s.nats, err = mq.Connect(ctx, mc)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.nats.Close(context.Background()) })
	b, err := productclient.NewBroadcast(s.nats, slog.New(slog.NewJSONHandler(logs, nil)), s.cache,
		productclient.WithRegisterer(s.metrics))
	require.NoError(t, err)
	run(t, "product-cache", s.cache.Run)
	run(t, "product-broadcast", b.Run)
	return s
}

// downstream 返回以给定服务身份调用 product 内部接口的客户端。
func (s *stack) downstream(t *testing.T, target grpcx.ClientConfig, tokens grpcx.TokenSource) *productclient.Client {
	t.Helper()
	c, err := productclient.Dial(target, tokens)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// user 返回以租户 tenant 中拥有全部 product 权限的用户身份调用的 context。
func (s *stack) user(t *testing.T, tenant uuid.UUID) context.Context {
	t.Helper()
	tok, _, err := s.gw.issuer.Issue(&principal.Principal{
		Type: principal.TypeUser, ID: "u-" + tenant.String()[:8], TenantID: tenant.String(),
		Roles: []string{productAdminRole},
	})
	require.NoError(t, err)
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, tok)
}

// products、thingModels、topicClasses 返回对外服务的客户端。
func (s *stack) products() productv1.ProductServiceClient {
	return productv1.NewProductServiceClient(s.conn)
}

func (s *stack) thingModels() productv1.ThingModelServiceClient {
	return productv1.NewThingModelServiceClient(s.conn)
}

func (s *stack) topicClasses() productv1.TopicClassServiceClient {
	return productv1.NewTopicClassServiceClient(s.conn)
}

// run 在后台运行组件，测试结束时取消并等待退出。
func run(t *testing.T, name string, fn func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- fn(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("%s 退出失败: %v", name, err)
			}
		case <-time.After(30 * time.Second):
			t.Errorf("%s 未在 30s 内退出", name)
		}
	})
}

// ready 判断管理端口的 /readyz 是否返回 200。
func ready(ctx context.Context, addr string) bool {
	if addr == "" {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/readyz", http.NoBody)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false
	}
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}
