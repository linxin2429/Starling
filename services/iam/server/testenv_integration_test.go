//go:build integration

package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// 包级共享的依赖容器（TEST-26：每个测试包启动一次，测试之间用独立的库、key 前缀与 leader bucket 隔离）。
var (
	pg      *pkgtestutil.Postgres
	valkey  *pkgtestutil.Valkey
	natsURL string
	seq     atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(runMain(m))
}

func runMain(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var err error
	if pg, err = pkgtestutil.StartPostgres(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = pg.Terminate() }()
	if valkey, err = pkgtestutil.StartValkey(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = valkey.Terminate() }()
	nc, err := tcnats.Run(ctx, pkgtestutil.NATSImage, testcontainers.WithCmd("-js"), pkgtestutil.NATSReady())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = testcontainers.TerminateContainer(nc) }()
	if natsURL, err = nc.ConnectionString(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	if err := ensureStreams(ctx); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

// ensureStreams 创建 DOMAIN / AUDIT / DLQ stream（生产由部署流程创建，iam 启动时只校验）。
func ensureStreams(ctx context.Context) error {
	c, err := nats.Connect(natsURL)
	if err != nil {
		return err
	}
	defer c.Close()
	js, err := jetstream.New(c)
	if err != nil {
		return err
	}
	return mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}),
		mq.DLQStream(mq.StreamOptions{}))
}

// signer 是一个内部令牌签发方（测试中模拟 apigw 与业务服务）。
type signer struct {
	key  authn.SigningKey
	iss  *authn.PrincipalTokenIssuer
	kcfg authn.VerifierKeyConfig
}

func newSigner(t *testing.T, service string, types []string, audience string) signer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = audience
	iss, err := authn.NewPrincipalTokenIssuer(cfg, ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	return signer{key: k, iss: iss, kcfg: authn.VerifierKeyConfig{PublicKey: string(pub), Service: service, PrincipalTypes: types}}
}

func (s signer) token(t *testing.T, p *principal.Principal) string {
	t.Helper()
	tok, _, err := s.iss.Issue(p)
	require.NoError(t, err)
	return tok
}

// testEnv 是运行中的 iam 实例。
type testEnv struct {
	cfg    *conf.Config
	db     *testutil.DB
	handle *Handle
	apigw  signer
	device signer
	data   signer // data 服务（internal.callers 中登记了 iam:tenantState:read）
	rogue  signer // kid 已登记、但不在 internal.callers 中
	conn   *grpc.ClientConn
	cancel context.CancelFunc
	done   chan error
}

// testConfig 构造可通过校验的完整配置（开发值，不用于生产）。
func testConfig(t *testing.T, d *pkgtestutil.Database, signers map[string]signer) *conf.Config {
	t.Helper()
	n := seq.Add(1)
	cfg := conf.DefaultConfig()
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Log.Level = "error"
	cfg.App.Shutdown.DrainDelay = 0 // 直接连接测试实例，没有负载均衡需要摘流。
	cfg.App.Shutdown.Timeout = 20 * time.Second
	cfg.GRPC.Addr, cfg.HTTP.Addr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.DB = testutil.Config(d.AppDSN, d.Password, nil)
	cfg.DBDEK = testutil.Config(d.AppDSN, d.Password, func(c *db.Config) { c.MaxConns = 4 })
	cfg.DBPlatform = testutil.Config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true })
	cfg.Migrate.Config = testutil.Config(d.MigratorDSN, d.Password, nil)
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Cache.Addrs = []string{valkey.Addr}
	cfg.Cache.Password = valkey.Password
	cfg.NATS.Servers = []string{natsURL}
	cfg.Leader.Bucket = fmt.Sprintf("iam_it_%d", n)
	cfg.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	jwtKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pemKey, err := jwtKey.MarshalPEM()
	require.NoError(t, err)
	cfg.JWT = conf.JWTConfig{Active: "jwt-1", Keys: map[string]conf.JWTKey{"jwt-1": {PrivateKey: string(pemKey)}}}
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	for _, s := range signers {
		cfg.PrincipalToken.Keys[s.key.ID] = s.kcfg // kid 取签名密钥的标识（JWK 指纹）
	}
	secret := func(label string) string { return strings.Repeat(label, 40/len(label)+1)[:40] }
	cfg.Refresh = conf.RefreshConfig{
		Active: "r1", Keys: map[string]conf.RefreshKey{"r1": {Key: secret("refresh")}},
		ReuseGrace: 5 * time.Second,
	}
	cfg.Captcha.Key = secret("captcha")
	cfg.PII.HMACKey = secret("pii")
	cfg.Login.KeyHashKey = secret("keyhash")
	cfg.Pagination.Key = secret("paging")
	cfg.Catalog.SyncInterval = time.Hour
	require.NoError(t, cfg.Validate())
	return &cfg
}

// startServer 迁移测试库并以默认测试配置启动 iam，等待就绪。
func startServer(t *testing.T) *testEnv {
	t.Helper()
	return startServerWith(t, nil)
}

// startServerWith 与 startServer 相同，但在启动前用 mutate（可为 nil）调整配置；调整后的配置须仍能通过校验。
func startServerWith(t *testing.T, mutate func(*conf.Config)) *testEnv {
	t.Helper()
	e := prepareServer(t)
	if mutate != nil {
		mutate(e.cfg)
		require.NoError(t, e.cfg.Validate())
	}
	e.start(t)
	return e
}

// prepareServer 准备独立测试库和服务配置，后台任务在 start 后才会写入。
func prepareServer(t *testing.T) *testEnv {
	t.Helper()
	d := testutil.NewDB(t, pg, clock.Real())
	e := &testEnv{
		db:     d,
		apigw:  newSigner(t, "apigw", []string{"user", "app", "service"}, authn.AudienceInternalIAM),
		device: newSigner(t, "device", []string{"service"}, authn.AudienceInternalIAM),
		data:   newSigner(t, "data", []string{"service"}, authn.AudienceInternalIAM),
		rogue:  newSigner(t, "rogue", []string{"service"}, authn.AudienceInternalIAM),
	}
	e.cfg = testConfig(t, d.Database, map[string]signer{
		"gw-1": e.apigw, "device-1": e.device, "data-1": e.data, "rogue-1": e.rogue,
	})
	return e
}

func (e *testEnv) start(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	h, err := New(ctx, e.cfg)
	require.NoError(t, err)
	e.handle = h
	runCtx, cancel := context.WithCancel(ctx)
	e.cancel, e.done = cancel, make(chan error, 1)
	go func() { e.done <- h.Run(runCtx) }()
	t.Cleanup(e.stop)
	require.Eventually(t, func() bool {
		if h.AdminAddr() == "" {
			return false
		}
		resp, err := http.Get("http://" + h.AdminAddr() + "/readyz") //nolint:noctx // 测试
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 30*time.Second, 50*time.Millisecond, "iam 未就绪")
	e.conn, err = grpcx.Dial(grpcx.DefaultClientConfig(h.GRPCAddr()), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.conn.Close() })
}

func (e *testEnv) stop() {
	e.cancel()
	select {
	case <-e.done:
	case <-time.After(30 * time.Second):
	}
}

// httpRequest 请求 iam HTTP 端口上的资源。
func (e *testEnv) httpRequest(t *testing.T, method, path string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, "http://"+e.handle.HTTPAddr()+path, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body), resp.Header
}
