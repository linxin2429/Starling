//go:build integration

package apigw

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
	gwconf "github.com/linxin2429/Starling/services/apigw/conf"
	gwserver "github.com/linxin2429/Starling/services/apigw/server"
	iamconf "github.com/linxin2429/Starling/services/iam/conf"
	iamserver "github.com/linxin2429/Starling/services/iam/server"
)

const (
	// apigwKID 是 apigw 内部主体令牌的 kid（iam 的 principal_token.keys 登记其公钥），userKeyKID 是 iam 用户令牌的 kid；
	// 都沿用部署中的 kid 约定（小写字母数字）。
	apigwKID   = "apigwit1"
	userKeyKID = "iamit1"
	// rootUsername 与 bootstrapPassword 是 bootstrap 创建的平台超级管理员。
	rootUsername      = "root"
	bootstrapPassword = "Corr3ct-Horse-Battery"
	// readyWait 是进程就绪、durable 创建等启动阶段的等待上限。
	readyWait = 45 * time.Second
	// durableRevocations 与 durableTenantStates 是 apigw 在 DOMAIN 上的两个 durable（设计第 9 节）。
	durableRevocations  = "apigw-dom-token"
	durableTenantStates = "apigw-dom-tenant"
)

// stack 是进程内运行的 iam + apigw，测试只经 apigw 的北向 REST 访问业务接口。
type stack struct {
	gwURL string
	// users 以 iam 的用户令牌签名密钥签发访问令牌：平台租户的验证码恒为 ALWAYS（iam 设计第 6.1 节），场景中平台超级
	// 管理员的令牌由测试按 iam 登录时的声明签发（同 test/integration/iam），其余用户一律经 apigw 登录。
	users *authn.UserTokenIssuer
	// platform 与 root 是 bootstrap 创建的平台租户与超级管理员。
	platform, root uuid.UUID
	js             jetstream.JetStream
}

// randomSecret 返回 64 个十六进制字符的随机密钥（满足 iam 的 HMAC 类密钥 ≥ 32 字符）。
func randomSecret(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}

// signingKeyPEM 生成 kid 的签名密钥，返回私钥与公钥 PEM。
func signingKeyPEM(t *testing.T) (private, public string) {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := k.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	return string(priv), string(pub)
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

// startStack 启动 iam（独立测试库、迁移、bootstrap）与 apigw，等待 apigw 就绪、两个 durable 创建完成，并等到 apigw
// 接受新签发的令牌（纪元恢复窗口之后，设计第 6.1 节）。
func startStack(t *testing.T) *stack {
	t.Helper()
	logs := &logBuffer{}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("iam 与 apigw 的 WARN 及以上日志：\n%s", logs.String())
		}
	})
	gwPrivate, gwPublic := signingKeyPEM(t)
	userPrivate, _ := signingKeyPEM(t)

	iamCfg := startIAM(t, gwPublic, userPrivate, logs)
	s := &stack{}
	var err error
	ks, err := authn.NewKeySetFromConfig(authn.KeySetConfig{
		Active: userKeyKID, Keys: []authn.KeyConfig{{ID: userKeyKID, PrivateKey: userPrivate}},
	})
	require.NoError(t, err)
	s.users, err = authn.NewUserTokenIssuer(iamCfg.cfg.UserToken, ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	s.platform = iamCfg.bootstrap(t)
	s.root = iamCfg.userID(t, s.platform, rootUsername)

	s.gwURL = startGateway(t, iamCfg.handle, gwPrivate, logs)
	mc := mq.DefaultConfig()
	mc.Name, mc.Servers = "apigw-scenario", []string{natsURL}
	conn, err := mq.Connect(context.Background(), mc)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	s.js = conn.JetStream()
	// durable 只在缺口回调成功之后创建（apigw-dom-token 覆盖纪元，apigw-dom-tenant 删除 _synced 并触发重建）
	for _, durable := range []string{durableRevocations, durableTenantStates} {
		require.Eventually(t, func() bool {
			_, err := s.js.Consumer(context.Background(), mq.StreamDomain, durable)
			return err == nil
		}, readyWait, 50*time.Millisecond, "durable %s 未创建", durable)
	}
	// 纪元刚由缺口回调覆盖：恢复窗口内签发时间早于「纪元 + 余量」的令牌须刷新。每次以新签发的令牌重试，直到放行
	var (
		last    reply
		lastErr error
	)
	if !assert.Eventually(t, func() bool {
		h, err := s.tryPadm()
		if err != nil {
			lastErr = err
			return false
		}
		last, lastErr = s.tryCall(t.Context(), http.MethodGet, "/api/v1/tenants/"+s.platform.String(), nil, h)
		return lastErr == nil && last.status == http.StatusOK
	}, readyWait, 200*time.Millisecond, "apigw 未接受新签发的令牌") {
		t.Fatalf("最后一次：err=%v status=%d body=%s", lastErr, last.status, last.raw)
	}
	return s
}

// iamProc 是运行中的 iam。
type iamProc struct {
	cfgPath string
	cfg     iamconf.Config
	handle  *iamserver.Handle
	query   *db.DB
}

// startIAM 生成 iam 配置（登记 apigw 公钥与用户令牌私钥），在独立测试库上迁移并启动 iam，等待就绪。
func startIAM(t *testing.T, gwPublic, userPrivate string, logs io.Writer) *iamProc {
	t.Helper()
	ctx := context.Background()
	d := pg.NewDatabase(t)
	pool := func(dsn string) map[string]any { return map[string]any{"dsn": dsn, "password": d.Password} }
	raw, err := yaml.Marshal(map[string]any{
		"app": map[string]any{
			"log":      map[string]any{"level": "warn"},
			"admin":    map[string]any{"addr": "127.0.0.1:0"},
			"shutdown": map[string]any{"drain_delay": "0s"},
		},
		"grpc":        map[string]any{"addr": "127.0.0.1:0"},
		"http":        map[string]any{"addr": "127.0.0.1:0"},
		"db":          pool(d.AppDSN),
		"db_dek":      pool(d.AppDSN),
		"db_platform": pool(d.PlatformDSN),
		"migrate": map[string]any{
			"dsn": d.MigratorDSN, "password": d.Password, "app_role": d.AppRole(), "platform_role": d.PlatformRole(),
		},
		"cache": map[string]any{"addrs": []string{valkey.Addr}, "password": valkey.Password},
		"nats":  map[string]any{"servers": []string{natsURL}},
		"kms": map[string]any{"provider": "local", "local": map[string]any{
			"primary": 1, "keys": crypto.FormatKeyringEntry(1, crypto.GenerateKey()),
		}},
		"jwt": map[string]any{
			"active": userKeyKID, "keys": map[string]any{userKeyKID: map[string]any{"private_key": userPrivate}},
		},
		"principal_token": map[string]any{"keys": map[string]any{apigwKID: map[string]any{
			"public_key": gwPublic, "service": "apigw", "principal_types": []string{"user", "app", "service"},
		}}},
		"refresh": map[string]any{
			"active": "r1", "keys": map[string]any{"r1": map[string]any{"key": randomSecret(t)}},
		},
		"captcha":    map[string]any{"key": randomSecret(t)},
		"pii":        map[string]any{"hmac_key": randomSecret(t)},
		"login":      map[string]any{"key_hash_key": randomSecret(t)},
		"pagination": map[string]any{"key": randomSecret(t)},
	})
	require.NoError(t, err)
	p := &iamProc{cfgPath: filepath.Join(t.TempDir(), "iam.yaml")}
	require.NoError(t, os.WriteFile(p.cfgPath, raw, 0o600))
	p.cfg, err = iamconf.LoadConfig(p.cfgPath)
	require.NoError(t, err)
	require.NoError(t, iamserver.RunMigrate(ctx, &p.cfg, []string{db.MigrateUp}, io.Discard))

	p.handle, err = iamserver.New(ctx, &p.cfg, app.WithLogWriter(logs), app.WithoutDefaultLogger())
	require.NoError(t, err)
	run(t, "iam", p.handle.Run)
	require.Eventually(t, func() bool { return ready(ctx, p.handle.AdminAddr()) }, readyWait, 50*time.Millisecond,
		"iam 未就绪")
	p.query, err = db.Open(ctx, p.cfg.DB, db.WithName("scenario-query"))
	require.NoError(t, err)
	t.Cleanup(p.query.Close)
	return p
}

// startGateway 以 iam 的地址生成 apigw 配置并启动 apigw，等待就绪，返回北向地址。
func startGateway(t *testing.T, iam *iamserver.Handle, signingKey string, logs io.Writer) string {
	t.Helper()
	ctx := context.Background()
	cfg := gwconf.DefaultConfig()
	cfg.App.Log.Level = "warn"
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.App.Shutdown.DrainDelay = 0
	cfg.HTTP.Addr = "127.0.0.1:0"
	iamTarget := "passthrough:///" + iam.GRPCAddr()
	b := cfg.Backends["iam"]
	b.Target = iamTarget
	cfg.Backends["iam"] = b
	cfg.IAMInternal.Target = iamTarget
	cfg.JWKS.URL = "http://" + iam.HTTPAddr() + iamserver.JWKSPath
	cfg.Cache.Addrs = []string{valkey.Addr}
	cfg.Cache.Username = apigwValkeyUser
	cfg.Cache.Password = apigwValkeyPassword
	cfg.NATS.Servers = []string{natsURL}
	cfg.NATS.User = ""
	cfg.PrincipalToken.Active = apigwKID
	cfg.PrincipalToken.Keys = map[string]gwconf.SigningKeyConfig{apigwKID: {PrivateKey: signingKey}}
	// 未知租户回源触发的重建不受默认 5s 最小间隔拖慢（新建租户后立即访问）
	cfg.TenantState.RebuildMinInterval = 100 * time.Millisecond
	require.NoError(t, cfg.Validate())

	h, err := gwserver.New(ctx, &cfg, app.WithLogWriter(logs), app.WithoutDefaultLogger())
	require.NoError(t, err)
	run(t, "apigw", h.Run)
	require.Eventually(t, func() bool { return ready(ctx, h.AdminAddr()) }, readyWait, 50*time.Millisecond,
		"apigw 未就绪")
	return "http://" + h.HTTPAddr()
}

// run 在后台运行服务，测试结束时取消并等待退出（后启动的先退出：apigw 先于 iam）。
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

// bootstrapCreated 匹配 bootstrap 创建平台租户时的输出，取平台租户 ID。
var bootstrapCreated = regexp.MustCompile(`已创建平台租户 platform（([0-9a-f-]{36})）与超级管理员 (\S+)；`)

// bootstrap 以 iam 根命令执行 bootstrap（与部署相同经 --config 加载配置），返回平台租户 ID。
func (p *iamProc) bootstrap(t *testing.T) uuid.UUID {
	t.Helper()
	pwFile := filepath.Join(t.TempDir(), "bootstrap-password")
	require.NoError(t, os.WriteFile(pwFile, []byte(bootstrapPassword+"\n"), 0o600))
	var out, errOut bytes.Buffer
	root := cli.NewRootCommand(cli.Spec{
		Name: "iam", EnvPrefix: iamconf.EnvPrefix, Commands: iamserver.Commands(), Out: &out,
	})
	root.SetErr(&errOut)
	root.SetArgs([]string{
		"--config", p.cfgPath, "bootstrap", "--admin-password-file", pwFile, "--admin-username", rootUsername,
	})
	require.NoError(t, root.ExecuteContext(t.Context()), errOut.String())
	m := bootstrapCreated.FindStringSubmatch(out.String())
	require.NotNil(t, m, "bootstrap 输出：%s", out.String())
	return uuid.MustParse(m[1])
}

// userID 查询租户 tenant 中用户 username 的 ID（只用于取 bootstrap 创建的超级管理员，API 不返回它）。
func (p *iamProc) userID(t *testing.T, tenant uuid.UUID, username string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	err := p.query.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
		return p.query.Conn(ctx).Raw("SELECT id FROM iam_user WHERE tenant_id = ? AND username = ?", tenant, username).
			Row().Scan(&id)
	})
	require.NoError(t, err)
	return id
}

// padm 返回平台超级管理员的 Authorization 头，见 tryPadm。
func (s *stack) padm(t *testing.T) map[string]string {
	t.Helper()
	h, err := s.tryPadm()
	require.NoError(t, err)
	return h
}

// tryPadm 签发平台超级管理员的访问令牌并返回 Authorization 头：声明与 iam 登录时签发的一致（平台租户、
// platform_super_admin、数据范围 ALL、padm），每次调用签发新令牌（新会话 ID）。
func (s *stack) tryPadm() (map[string]string, error) {
	tok, _, err := s.users.Issue(authn.UserClaims{
		Subject: s.root.String(), TenantID: s.platform.String(), SessionID: idgen.NewString(),
		Roles: []string{"platform_super_admin"}, DataScope: principal.ScopeAll, AMR: []string{"pwd"},
		PlatformAdmin: true,
	})
	if err != nil {
		return nil, fmt.Errorf("签发平台超级管理员令牌: %w", err)
	}
	return bearer(tok), nil
}

// bearer 返回携带用户访问令牌的请求头。
func bearer(token string) map[string]string {
	return map[string]string{"Authorization": "Bearer " + token}
}

// withTenant 在请求头上附加代租户目标 X-Tenant-Id。
func withTenant(h map[string]string, tenant string) map[string]string {
	out := map[string]string{"X-Tenant-Id": tenant}
	for k, v := range h {
		out[k] = v
	}
	return out
}

// reply 是一次北向调用的结果；4xx / 5xx 时 body 为统一错误体。
type reply struct {
	status int
	header http.Header
	raw    string
	body   struct {
		Code    int    `json:"code"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	}
}

// decode 把 2xx 响应体解析为 m。
func (r reply) decode(t *testing.T, m proto.Message) {
	t.Helper()
	require.Equal(t, 2, r.status/100, r.raw)
	require.NoError(t, protojson.UnmarshalOptions{DiscardUnknown: true}.Unmarshal([]byte(r.raw), m), r.raw)
}

// call 经 apigw 发送请求，失败即终止测试；轮询条件中改用 tryCall（require 只能在测试 goroutine 中调用）。
func (s *stack) call(t *testing.T, method, path string, body proto.Message, headers map[string]string) reply {
	t.Helper()
	r, err := s.tryCall(t.Context(), method, path, body, headers)
	require.NoError(t, err)
	return r
}

// tryCall 经 apigw 发送请求：body 为 nil 时不带请求体，否则按 protojson 编码（与 grpc-gateway 的 body 映射一致）。
func (s *stack) tryCall(ctx context.Context, method, path string, body proto.Message, headers map[string]string,
) (reply, error) {
	var payload io.Reader = http.NoBody
	if body != nil {
		raw, err := protojson.Marshal(body)
		if err != nil {
			return reply{}, fmt.Errorf("编码请求体: %w", err)
		}
		payload = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, s.gwURL+path, payload)
	if err != nil {
		return reply{}, fmt.Errorf("构造请求 %s %s: %w", method, path, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	return do(req)
}

// do 发送请求并读取响应；4xx / 5xx 时解析统一错误体。
func do(req *http.Request) (reply, error) {
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return reply{}, fmt.Errorf("%s %s: %w", req.Method, req.URL.Path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return reply{}, fmt.Errorf("读取 %s %s 的响应: %w", req.Method, req.URL.Path, err)
	}
	r := reply{status: resp.StatusCode, header: resp.Header, raw: string(raw)}
	if resp.StatusCode >= 400 {
		if err := json.Unmarshal(raw, &r.body); err != nil {
			return r, fmt.Errorf("解析错误体（%d %s）: %w", r.status, r.raw, err)
		}
	}
	return r, nil
}

// signed 以 AK/SK 签名发送 GET path，失败即终止测试；轮询条件中改用 trySigned。
func (s *stack) signed(t *testing.T, accessKey, secret, path string) reply {
	t.Helper()
	r, err := s.trySigned(t.Context(), accessKey, secret, path)
	require.NoError(t, err)
	return r
}

// trySigned 以 AK/SK 签名发送 GET path。
func (s *stack) trySigned(ctx context.Context, accessKey, secret, path string) (reply, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.gwURL+path, http.NoBody)
	if err != nil {
		return reply{}, fmt.Errorf("构造请求 GET %s: %w", path, err)
	}
	signer, err := authn.NewAKSKSigner(accessKey, []byte(secret), clock.Real())
	if err != nil {
		return reply{}, fmt.Errorf("创建签名器: %w", err)
	}
	if err := signer.Sign(req); err != nil {
		return reply{}, fmt.Errorf("签名: %w", err)
	}
	return do(req)
}

// resourceID 返回资源名（<collection>/<id>）中的 ID。
func resourceID(name string) string { return name[strings.LastIndexByte(name, '/')+1:] }
