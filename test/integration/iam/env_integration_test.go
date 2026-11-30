//go:build integration

package iam

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/server"
)

const (
	// apigwKID 与 userKeyKID 沿用部署中的 kid 约定（小写字母数字，可直接用于 *_FILE 环境变量）。
	apigwKID   = "apigwit1"
	userKeyKID = "iamit1"
	// clientIP 与 userAgent 是 apigw 转发的客户端信息（登录需要可信来源）。
	clientIP  = "198.18.0.10"
	userAgent = "iam-scenario/1.0"
)

// signer 模拟 apigw：持有内部令牌私钥，iam 只登记其公钥与「服务名 + 主体类型」策略。
type signer struct {
	pub string
	iss *authn.PrincipalTokenIssuer
}

func newSigner(t *testing.T, kid string) signer {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	k.ID = kid
	ks, err := authn.NewKeySet(&k)
	require.NoError(t, err)
	cfg := authn.DefaultPrincipalTokenConfig()
	cfg.Audience = authn.AudienceInternalIAM
	iss, err := authn.NewPrincipalTokenIssuer(cfg, ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	return signer{pub: string(pub), iss: iss}
}

// ctx 返回携带主体 p 的内部令牌的出站 context。
func (s signer) ctx(t *testing.T, p *principal.Principal) context.Context {
	t.Helper()
	tok, _, err := s.iss.Issue(p)
	require.NoError(t, err)
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, tok)
}

// iamEnv 是运行中的 iam 实例。
type iamEnv struct {
	cfgPath  string
	cfg      conf.Config
	handle   *server.Handle
	conn     *grpc.ClientConn
	apigw    signer
	verifier *authn.UserTokenVerifier
	// query 为只供断言查询的连接池（iam_app 账号，受 RLS 约束）。
	query *db.DB
}

// randomSecret 返回 64 个十六进制字符的随机密钥（满足 iam 的 HMAC 类密钥 ≥ 32 字符）。
func randomSecret(t *testing.T) string {
	t.Helper()
	b := make([]byte, 32)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}

// writeConfig 把完整配置写成 YAML（与部署相同经 conf.LoadConfig 加载），返回文件路径。
func writeConfig(t *testing.T, d *pkgtestutil.Database, gw signer) string {
	t.Helper()
	userKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	userPEM, err := userKey.MarshalPEM()
	require.NoError(t, err)
	pool := func(dsn string) map[string]any { return map[string]any{"dsn": dsn, "password": d.Password} }
	cfg := map[string]any{
		"app": map[string]any{
			"log":      map[string]any{"level": "error"},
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
			"active": userKeyKID, "keys": map[string]any{userKeyKID: map[string]any{"private_key": string(userPEM)}},
		},
		"principal_token": map[string]any{"keys": map[string]any{apigwKID: map[string]any{
			"public_key": gw.pub, "service": "apigw", "principal_types": []string{"user", "app", "service"},
		}}},
		"refresh": map[string]any{
			"active": "r1", "keys": map[string]any{"r1": map[string]any{"key": randomSecret(t)}},
		},
		"captcha":    map[string]any{"key": randomSecret(t)},
		"pii":        map[string]any{"hmac_key": randomSecret(t)},
		"login":      map[string]any{"key_hash_key": randomSecret(t)},
		"pagination": map[string]any{"key": randomSecret(t)},
	}
	raw, err := yaml.Marshal(cfg)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "iam.yaml")
	require.NoError(t, os.WriteFile(path, raw, 0o600))
	return path
}

// startIAM 在独立测试库上迁移并启动 iam，等待就绪。
func startIAM(t *testing.T) *iamEnv {
	t.Helper()
	ctx := context.Background()
	e := &iamEnv{apigw: newSigner(t, apigwKID)}
	e.cfgPath = writeConfig(t, pg.NewDatabase(t), e.apigw)
	var err error
	e.cfg, err = conf.LoadConfig(e.cfgPath)
	require.NoError(t, err)
	require.NoError(t, server.RunMigrate(ctx, &e.cfg, []string{db.MigrateUp}, io.Discard))

	h, err := server.New(ctx, &e.cfg)
	require.NoError(t, err)
	e.handle = h
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- h.Run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("iam 退出失败: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Error("iam 未在 30s 内退出")
		}
	})
	require.Eventually(t, func() bool { return e.ready(ctx) }, 30*time.Second, 50*time.Millisecond, "iam 未就绪")

	e.conn, err = grpcx.Dial(grpcx.DefaultClientConfig(h.GRPCAddr()), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.conn.Close() })
	jwks, err := authn.NewRemoteJWKS(authn.DefaultRemoteJWKSConfig("http://"+h.HTTPAddr()+server.JWKSPath), nil,
		clock.Real())
	require.NoError(t, err)
	e.verifier, err = authn.NewUserTokenVerifier(e.cfg.UserToken, jwks, clock.Real())
	require.NoError(t, err)
	e.query, err = db.Open(ctx, e.cfg.DB, db.WithName("scenario-query"))
	require.NoError(t, err)
	t.Cleanup(e.query.Close)
	return e
}

// ready 判断管理端口的 /readyz 是否返回 200。
func (e *iamEnv) ready(ctx context.Context) bool {
	addr := e.handle.AdminAddr()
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
func (e *iamEnv) bootstrap(t *testing.T, username, password string) uuid.UUID {
	t.Helper()
	pwFile := filepath.Join(t.TempDir(), "bootstrap-password")
	require.NoError(t, os.WriteFile(pwFile, []byte(password+"\n"), 0o600))
	var out, errOut bytes.Buffer
	root := cli.NewRootCommand(cli.Spec{Name: "iam", EnvPrefix: conf.EnvPrefix, Commands: server.Commands(), Out: &out})
	root.SetErr(&errOut)
	root.SetArgs([]string{
		"--config", e.cfgPath, "bootstrap", "--admin-password-file", pwFile, "--admin-username", username,
	})
	require.NoError(t, root.ExecuteContext(t.Context()), errOut.String())
	m := bootstrapCreated.FindStringSubmatch(out.String())
	require.NotNil(t, m, "bootstrap 输出：%s", out.String())
	require.Equal(t, username, m[2])
	require.NotContains(t, out.String(), password, "输出不含口令")
	return uuid.MustParse(m[1])
}

// userID 查询租户 tenant 中用户 username 的 ID（只用于取 bootstrap 创建的超级管理员，API 不返回它）。
func (e *iamEnv) userID(t *testing.T, tenant uuid.UUID, username string) uuid.UUID {
	t.Helper()
	var id uuid.UUID
	err := e.query.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
		return e.query.Conn(ctx).Raw("SELECT id FROM iam_user WHERE tenant_id = ? AND username = ?", tenant, username).
			Row().Scan(&id)
	})
	require.NoError(t, err)
	return id
}

// gateway 返回 apigw 服务主体令牌加客户端 IP 与 User-Agent 的出站 context（匿名方法的可信来源）。
func (e *iamEnv) gateway(t *testing.T) context.Context {
	t.Helper()
	ctx := e.apigw.ctx(t, &principal.Principal{Type: principal.TypeService, ID: "apigw"})
	return metadata.AppendToOutgoingContext(ctx, grpcx.HeaderClientIP, clientIP, grpcx.HeaderUserAgent, userAgent)
}

// claims 经 iam 公开的 JWKS 校验并解析用户访问令牌。
func (e *iamEnv) claims(t *testing.T, accessToken string) *authn.UserClaims {
	t.Helper()
	c, err := e.verifier.Verify(t.Context(), accessToken)
	require.NoError(t, err)
	return c
}

// userCtx 模拟 apigw 把用户访问令牌换成内部令牌：声明原样取自访问令牌。
func (e *iamEnv) userCtx(t *testing.T, c *authn.UserClaims) context.Context {
	t.Helper()
	return e.apigw.ctx(t, &principal.Principal{
		Type: principal.TypeUser, ID: c.Subject, TenantID: c.TenantID, SessionID: c.SessionID, Roles: c.Roles,
		DataScope: c.DataScope, OrgIDs: c.OrgIDs, PermVersion: c.PermVersion, PlatformAdmin: c.PlatformAdmin,
	})
}
