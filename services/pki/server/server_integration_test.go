//go:build integration

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/pki/conf"
)

// ensureStreams 创建 DOMAIN / AUDIT stream（生产由部署流程创建，pki 启动时只校验）。
func ensureStreams(ctx context.Context, natsURL string) error {
	c, err := nats.Connect(natsURL)
	if err != nil {
		return err
	}
	defer c.Close()
	js, err := jetstream.New(c)
	if err != nil {
		return err
	}
	return mq.EnsureStreams(ctx, js, mq.DomainStream(mq.StreamOptions{}), mq.AuditStream(mq.StreamOptions{}))
}

// fakeIAM 是 iam InternalService 的替身：按角色返回权限，并记录调用身份（pki 须以自身服务身份调用）。
type fakeIAM struct {
	iamv1.UnimplementedInternalServiceServer
	verifier *authn.PrincipalTokenVerifier
	mu       sync.Mutex
	callers  []string
}

// rolePermissions 是替身 iam 的角色 → 权限。
var rolePermissions = map[string][]string{
	"pki_admin": {"pki:*:*"},
	"viewer":    {"pki:deviceCertificate:read"},
	"issuer":    {"pki:deviceCertificate:issue"},
	"generator": {"pki:deviceCertificate:generate"},
	"revoker":   {"pki:deviceCertificate:revoke"},
}

// ResolveRolePermissions 实现 iamv1.InternalServiceServer。
func (f *fakeIAM) ResolveRolePermissions(ctx context.Context, req *iamv1.ResolveRolePermissionsRequest,
) (*iamv1.ResolveRolePermissionsResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	caller := "anonymous"
	if v := md.Get(grpcx.HeaderPrincipal); len(v) == 1 {
		if p, err := f.verifier.VerifyPrincipalToken(ctx, v[0]); err == nil {
			caller = p.Type.String() + ":" + p.ID
		} else {
			caller = "invalid"
		}
	}
	f.mu.Lock()
	f.callers = append(f.callers, caller)
	f.mu.Unlock()
	return &iamv1.ResolveRolePermissionsResponse{Permissions: rolePermissions[req.GetRole()], PermVersion: 1}, nil
}

func (f *fakeIAM) seenCallers() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.callers...)
}

// Signer 是一个内部主体令牌签发方（测试中模拟 apigw 与下游服务，ADR-0027）。
type Signer struct {
	// Key 为签名密钥（kid 为 JWK 指纹）。
	Key authn.SigningKey
	// Verifier 为在 pki 的 principal_token.keys 中登记的公钥与签发策略。
	Verifier authn.VerifierKeyConfig
	issuer   *authn.PrincipalTokenIssuer
}

// NewSigner 创建签发方：service 为登记的服务名，types 为允许签发的主体类型（user / app / service），
// audience 为令牌受众（发往 pki 为 iot-internal）。
func NewSigner(t *testing.T, service string, types []string, audience string) *Signer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	if err != nil {
		t.Fatal(err)
	}
	ks, err := authn.NewKeySet(&k)
	if err != nil {
		t.Fatal(err)
	}
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = audience
	iss, err := authn.NewPrincipalTokenIssuer(cfg, ks, clock.Real(), idgen.V7{})
	if err != nil {
		t.Fatal(err)
	}
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	if err != nil {
		t.Fatal(err)
	}
	return &Signer{
		Key: k, issuer: iss,
		Verifier: authn.VerifierKeyConfig{PublicKey: string(pub), Service: service, PrincipalTypes: types},
	}
}

// Token 为主体 p 签发内部主体令牌。
func (s *Signer) Token(t *testing.T, p *principal.Principal) string {
	t.Helper()
	tok, _, err := s.issuer.Issue(p)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

const (
	productKey = "a1B2c3D4e5F"
	deviceName = "pump-001"
)

// fakeDevice 对两个后端的受众强制区分，错误身份一律拒绝。
type fakeDevice struct {
	devicev1.UnimplementedInternalServiceServer
	verifier *authn.PrincipalTokenVerifier
	request  atomic.Pointer[devicev1.ResolveDeviceIdentityRequest]
	id       atomic.Value
	tenant   string
	creator  string
	disabled atomic.Bool
}

func (f *fakeDevice) ResolveDeviceIdentity(ctx context.Context, req *devicev1.ResolveDeviceIdentityRequest,
) (*devicev1.ResolveDeviceIdentityResponse, error) {
	tokens := metadata.ValueFromIncomingContext(ctx, grpcx.HeaderPrincipal)
	if len(tokens) != 1 {
		return nil, status.Error(codes.Unauthenticated, "丢失服务令牌")
	}
	p, err := f.verifier.VerifyPrincipalToken(ctx, tokens[0])
	if err != nil || p.Type != principal.TypeService || p.ID != "pki" || p.TenantID != "" {
		return nil, status.Error(codes.PermissionDenied, "服务身份或受众错误")
	}
	f.request.Store(req)
	if req.GetDeviceName() == "broken" {
		return nil, status.Error(codes.Unavailable, "设备服务不可用")
	}
	if req.GetTenantId() != f.tenant || req.GetProductKey() != productKey || req.GetDeviceName() != deviceName {
		return nil, status.Error(codes.NotFound, "设备不可见")
	}
	if req.GetScope().GetDataScope() == iamv1.DataScope_DATA_SCOPE_SELF && req.GetScope().GetCreator() != f.creator {
		return nil, status.Error(codes.NotFound, "设备不可见")
	}
	id, _ := f.id.Load().(string)
	return &devicev1.ResolveDeviceIdentityResponse{ProductId: idgen.NewString(), DeviceId: id, Disabled: f.disabled.Load()}, nil
}

type testEnv struct {
	cfg                     *conf.Config
	pg                      *pkgtestutil.Database
	admin                   *pgx.Conn
	app, platform, importer *db.DB
	handle                  *Handle
	iam                     *fakeIAM
	device                  *fakeDevice
	gw, connector           *Signer
	api                     pkiv1.DeviceCertificateServiceClient
	internal                pkiv1.InternalServiceClient
	tenant, actor           string
	cli, dir, config        string
	nats                    string
}

func (e *testEnv) clientContext(t *testing.T, scope principal.DataScope) context.Context {
	t.Helper()
	return e.signed(t, e.gw, &principal.Principal{
		Type: principal.TypeUser, ID: e.actor,
		TenantID: e.tenant, Roles: []string{"pki_admin"}, DataScope: scope,
	})
}

func (e *testEnv) signed(t *testing.T, signer *Signer, p *principal.Principal) context.Context {
	t.Helper()
	return principal.WithToken(t.Context(), signer.Token(t, p))
}

func (e *testEnv) backend(t *testing.T) context.Context {
	t.Helper()
	return e.signed(t, e.connector, &principal.Principal{Type: principal.TypeService, ID: "connector"})
}

func prepareDB(t *testing.T, e *testEnv) {
	t.Helper()
	ctx := t.Context()
	pg, err := pkgtestutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	e.pg = d
	e.admin, err = pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, e.admin.Close(context.WithoutCancel(ctx))) })
	importer, ro := d.Name+"_importer", d.Name+"_ro"
	// 新角色取自随机测试库名，口令同样由测试容器生成。
	for _, role := range []string{importer, ro} {
		_, err = e.admin.Exec(ctx, fmt.Sprintf("CREATE ROLE %s LOGIN NOBYPASSRLS PASSWORD '%s'", role, d.Password))
		require.NoError(t, err)
		_, err = e.admin.Exec(ctx, "GRANT USAGE ON SCHEMA public TO "+role)
		require.NoError(t, err)
	}
	t.Setenv("IOT_PKI_MIGRATE__DSN", d.MigratorDSN)
	t.Setenv("IOT_PKI_MIGRATE__PASSWORD", d.Password)
	t.Setenv("IOT_PKI_MIGRATE__APP_ROLE", d.AppRole())
	t.Setenv("IOT_PKI_MIGRATE__PLATFORM_ROLE", d.PlatformRole())
	t.Setenv("IOT_PKI_MIGRATE__IMPORT_ROLE", importer)
	t.Setenv("IOT_PKI_MIGRATE__READ_ONLY_ROLE", ro)
	t.Setenv("IOT_PKI_DB_IMPORT__DSN", strings.Replace(d.AppDSN, d.AppRole(), importer, 1))
	t.Setenv("IOT_PKI_DB_IMPORT__PASSWORD", d.Password)
	for _, cmd := range []string{"up", "status", "reset", "up", "up"} {
		require.NoError(t, Migrate(ctx, e.config, []string{cmd}))
	}
	e.cfg.DB.DSN, e.cfg.DB.Password = d.AppDSN, d.Password
	e.cfg.DBPlatform.DSN, e.cfg.DBPlatform.Password = d.PlatformDSN, d.Password
	e.app, err = db.Open(ctx, e.cfg.DB)
	require.NoError(t, err)
	t.Cleanup(e.app.Close)
	e.platform, err = db.Open(ctx, e.cfg.DBPlatform)
	require.NoError(t, err)
	t.Cleanup(e.platform.Close)
}

func (e *testEnv) iotctl(t *testing.T, args ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), e.cli, args...)
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
}

func caFingerprint(t *testing.T, dir, name string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, name))
	require.NoError(t, err)
	block, _ := pem.Decode(raw)
	require.NotNil(t, block)
	digest := sha256.Sum256(block.Bytes)
	return hex.EncodeToString(digest[:])
}

// deniedImport 使用真实 iotctl 证书，确认根和中间 CA 都在导入事务前被检查。
func (e *testEnv) deniedImport(t *testing.T) {
	t.Helper()
	t.Setenv("IOT_PKI_APP__ENV", app.EnvStaging)
	for _, name := range []string{"root-ca-g1.crt", "intermediate-ca-g1.crt"} {
		fp := caFingerprint(t, e.dir, name)
		path := filepath.Join(t.TempDir(), "dev-secret.sha256")
		require.NoError(t, os.WriteFile(path, []byte(fp+"\n"), 0o600))
		t.Setenv("IOT_PKI_APP__DEV_SECRET_SHA256_FILE", path)
		err := ImportCA(t.Context(), e.config, e.dir)
		require.ErrorContains(t, err, "CA 命中禁用指纹")
		assert.NotContains(t, err.Error(), fp)
	}
	var count int
	require.NoError(t, e.admin.QueryRow(t.Context(), "SELECT count(*) FROM pki_ca").Scan(&count))
	assert.Zero(t, count)
}

// prepareCA 在真实 iotctl 与服务之间做文件互操作测试，不导入其他模块的内部实现。
func prepareCA(t *testing.T, e *testEnv) {
	t.Helper()
	base := t.TempDir()
	e.cli = filepath.Join(base, "iotctl")
	e.dir = filepath.Join(base, "ca")
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", e.cli, "./cmd/iotctl")
	cmd.Dir = "../../../apps/iotctl"
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	kek := filepath.Join(base, "kek")
	e.iotctl(t, "kek", "init", "--dir", kek)
	for _, prefix := range []string{"IOT_IOTCTL_", "IOT_PKI_"} {
		t.Setenv(prefix+"KMS__LOCAL__KEYS_FILE", filepath.Join(kek, "kek.keys"))
		t.Setenv(prefix+"KMS__LOCAL__PRIMARY_FILE", filepath.Join(kek, "kek.primary"))
	}
	e.iotctl(t, "ca", "init", "--dir", e.dir, "--org", "PKI Integration")
	e.iotctl(t, "ca", "verify", "--dir", e.dir)
	// 根密钥离线保管，导入端没有访问它的必要。
	root := filepath.Join(e.dir, "root-ca-g1.key.sealed")
	offline := filepath.Join(base, "offline")
	require.NoError(t, os.Rename(root, offline))
	t.Run("staging rejects development chain", e.deniedImport)
	require.NoError(t, ImportCA(t.Context(), e.config, e.dir))
	require.NoError(t, ImportCA(t.Context(), e.config, e.dir))
	require.NoError(t, os.Rename(offline, root))
	cfg, err := conf.LoadImport(e.config)
	require.NoError(t, err)
	e.cfg.KMS = cfg.KMS
	e.importer, err = db.Open(t.Context(), cfg.DB)
	require.NoError(t, err)
	t.Cleanup(e.importer.Close)
}

func prepareNATS(t *testing.T, e *testEnv) {
	t.Helper()
	ctx := t.Context()
	nc, err := tcnats.Run(ctx, pkgtestutil.NATSImage, testcontainers.WithCmd("-js"), pkgtestutil.NATSReady())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, testcontainers.TerminateContainer(nc)) })
	e.nats, err = nc.ConnectionString(ctx)
	require.NoError(t, err)
	require.NoError(t, ensureStreams(ctx, e.nats))
	e.cfg.NATS.Servers = []string{e.nats}
}

// startBackends 启动两个替身，各自只接受对应受众的 pki 服务令牌。
func (e *testEnv) startBackends(t *testing.T, pkiPub string) string {
	t.Helper()
	keys, policies, err := authn.NewVerifierKeys(map[string]authn.VerifierKeyConfig{
		"pkiit1": {PublicKey: pkiPub, Service: "pki", PrincipalTypes: []string{"service"}},
	})
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = authn.AudienceInternalIAM
	v, err := authn.NewPrincipalTokenVerifier(cfg, keys, clock.Real(), authn.WithKeyPolicies(policies))
	require.NoError(t, err)
	e.iam = &fakeIAM{verifier: v}
	dv, err := authn.NewPrincipalTokenVerifier(authn.DefaultPrincipalTokenConfig(), keys, clock.Real(),
		authn.WithKeyPolicies(policies))
	require.NoError(t, err)
	e.device = &fakeDevice{verifier: dv, tenant: e.tenant, creator: "user:" + e.actor}
	e.device.id.Store(idgen.NewString())
	var lc net.ListenConfig
	ln, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	// 与 grpcx 服务端的探活约束一致。长时间只调用 PKI 时，IAM 和 device 连接会空闲。
	s := grpc.NewServer(grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
		MinTime: 10 * time.Second, PermitWithoutStream: true,
	}))
	iamv1.RegisterInternalServiceServer(s, e.iam)
	devicev1.RegisterInternalServiceServer(s, e.device)
	done := make(chan error, 1)
	go func() { done <- s.Serve(ln) }()
	t.Cleanup(func() { s.Stop(); assert.NoError(t, <-done) })
	return ln.Addr().String()
}

func startServer(t *testing.T) *testEnv {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.App.Admin.Addr, cfg.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.Pagination.Key = strings.Repeat("p", 40)
	cfg.Purge.DB.Password = idgen.NewString()
	cfg.RateLimit = ratelimit.PerSecond(100)
	e := &testEnv{cfg: &cfg, tenant: idgen.NewString(), actor: idgen.NewString(), config: "../../../configs/pki.yaml"}
	prepareDB(t, e)
	prepareCA(t, e)
	prepareNATS(t, e)
	e.gw = NewSigner(t, "apigw", []string{"user", "app", "service"}, "iot-internal")
	e.connector = NewSigner(t, "connector", []string{"service"}, "iot-internal")
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		e.gw.Key.ID: e.gw.Verifier, e.connector.Key.ID: e.connector.Verifier,
	}
	sk, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	private, err := sk.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
	require.NoError(t, err)
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: "pkiit1", Keys: map[string]conf.ServiceKey{
		"pkiit1": {PrivateKey: string(private)},
	}}
	addr := e.startBackends(t, string(pub))
	cfg.Device.Target, cfg.IAM.Target = addr, addr
	require.NoError(t, cfg.Validate())
	h, err := New(t.Context(), &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	e.serve(t, h)
	return e
}

func (e *testEnv) serve(t *testing.T, h *Handle) {
	t.Helper()
	e.handle = h
	run, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Run(run) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(30 * time.Second):
			t.Error("服务未在超时内停止")
		}
	})
	require.Eventually(t, func() bool {
		if h.AdminAddr() == "" {
			return false
		}
		return strings.Contains(e.adminGet(t, "/readyz"), "pki-issuer")
	}, 10*time.Second, 25*time.Millisecond)
	client := grpcx.DefaultClientConfig(h.GRPCAddr())
	client.MaxAttempts = 1
	conn, err := grpcx.Dial(client, nil)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })
	e.api = pkiv1.NewDeviceCertificateServiceClient(conn)
	e.internal = pkiv1.NewInternalServiceClient(conn)
}

func (e *testEnv) adminGet(t *testing.T, path string) string {
	t.Helper()
	code, body := e.adminResponse(t, path)
	if code != http.StatusOK {
		return ""
	}
	return body
}

func (e *testEnv) adminResponse(t *testing.T, path string) (int, string) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+e.handle.AdminAddr()+path, http.NoBody)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, ""
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

func (e *testEnv) startFailures(t *testing.T) {
	t.Helper()
	t.Run("staging rejects restored development chain", func(t *testing.T) {
		cfg := *e.cfg
		cfg.App.Env = app.EnvStaging
		fp := caFingerprint(t, e.dir, "root-ca-g1.crt")
		cfg.App.DevSecretSHA256 = pkgconf.Fingerprints(fp)
		_, err := New(t.Context(), &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
		require.ErrorContains(t, err, "启动时签发链检查失败")
		assert.NotContains(t, err.Error(), fp)
	})
	for _, tc := range []struct {
		name   string
		mutate func(*conf.Config)
	}{
		{"nats unavailable", func(c *conf.Config) {
			c.NATS.Servers = []string{"nats://127.0.0.1:1"}
			c.NATS.ConnectTimeout = 200 * time.Millisecond
		}},
		{"port conflict", func(c *conf.Config) { c.GRPC.Addr = e.handle.GRPCAddr() }},
		{"invalid keys", func(c *conf.Config) { c.KMS.Local.Keys = "" }},
		{"no verifier", func(c *conf.Config) { c.PrincipalToken.Keys = nil }},
		{"no signer", func(c *conf.Config) { c.ServiceToken.Keys = nil }},
		{"no pagination", func(c *conf.Config) { c.Pagination.Key = "" }},
		{"wrong database", func(c *conf.Config) { c.DB.DSN = "" }},
		{"invalid app", func(c *conf.Config) { c.App.Env = "invalid" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := *e.cfg
			tc.mutate(&cfg)
			_, err := New(t.Context(), &cfg, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
			require.Error(t, err)
		})
	}
}
