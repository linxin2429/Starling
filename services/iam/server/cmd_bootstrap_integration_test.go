//go:build integration

package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/netip"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/catalog"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// cmdITPassword 满足平台口令策略与生产部署口令检查。
const cmdITPassword = "Corr3ct-Horse-Battery"

// runIAM 以 iam 根命令执行运维子命令（配置由 loader 提供），返回标准输出与命令返回的错误（cli.ExecuteArgs 把错误写到
// stderr，取不到错误本身）。
func runIAM(t *testing.T, loader configLoader, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	root := cli.NewRootCommand(cli.Spec{Name: "iam", Commands: opsCommands(loader), Out: &out})
	root.SetErr(io.Discard)
	root.SetArgs(args)
	err := root.ExecuteContext(context.Background())
	return out.String(), err
}

// staticLoader 返回直接给出内存配置的 loader（不经 Validate，使生产分支的业务检查在本地 KMS 下也能执行）。
func staticLoader(cfg conf.Config) configLoader {
	return func(string) (conf.Config, error) { return cfg, nil }
}

// prodLoader 返回 app.env = prod 的 loader。
func prodLoader(cfg conf.Config) configLoader {
	cfg.App.Env = app.EnvProd
	cfg.Platform.RequireLoginAllowlist = true
	return staticLoader(cfg)
}

// cmdITScalar 在租户 tenant 的事务中执行返回单个值的查询。
func cmdITScalar[T any](t *testing.T, d *testutil.DB, tenant uuid.UUID, sql string, args ...any) T {
	t.Helper()
	var v T
	err := d.App.InTx(db.WithTenant(context.Background(), tenant.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Raw(sql, args...).Row().Scan(&v)
	})
	require.NoError(t, err)
	return v
}

// cmdITOutbox 返回租户 outbox 中各 subject 的条数。
func cmdITOutbox(t *testing.T, d *testutil.DB, tenant uuid.UUID) map[string]int {
	t.Helper()
	var rows []struct {
		Subject string
		N       int
	}
	err := d.App.Conn(context.Background()).Raw(
		"SELECT subject, count(*) AS n FROM mq_outbox WHERE tenant_id = ? GROUP BY subject", tenant).Scan(&rows).Error
	require.NoError(t, err)
	out := map[string]int{}
	for _, r := range rows {
		out[r.Subject] = r.N
	}
	return out
}

// cmdITAudits 返回租户 outbox 中 subject 的审计记录。
func cmdITAudits(t *testing.T, d *testutil.DB, tenant uuid.UUID, subject string) []*eventv1.AuditRecord {
	t.Helper()
	var payloads [][]byte
	err := d.App.Conn(context.Background()).Raw(
		"SELECT payload FROM mq_outbox WHERE tenant_id = ? AND subject = ? ORDER BY id", tenant, subject).
		Scan(&payloads).Error
	require.NoError(t, err)
	out := make([]*eventv1.AuditRecord, 0, len(payloads))
	for _, p := range payloads {
		rec := &eventv1.AuditRecord{}
		require.NoError(t, proto.Unmarshal(p, rec))
		out = append(out, rec)
	}
	return out
}

// cmdITTenants 返回 tenant 表的行数（平台级表，不受 RLS 约束）。
func cmdITTenants(t *testing.T, d *testutil.DB) int64 {
	t.Helper()
	var n int64
	require.NoError(t, d.App.Conn(context.Background()).Raw("SELECT count(*) FROM tenant").Row().Scan(&n))
	return n
}

// cmdITSystemActor 断言审计的操作者为 system:<name>。
func cmdITSystemActor(t *testing.T, rec *eventv1.AuditRecord, name string) {
	t.Helper()
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, rec.GetActor().GetType())
	assert.Equal(t, name, rec.GetActor().GetId())
}

// TestBootstrapCommand 在后台任务启动前检查 bootstrap 的创建和幂等性，避免把周期采样审计算成命令写入。
// 随后在同一个库上启动 IAM，验证创建出的超级管理员经 gRPC 建租户成功。
func TestBootstrapCommand(t *testing.T) {
	e := prepareServer(t)
	loader := staticLoader(*e.cfg)
	platform := biz.PlatformTenantID

	_, err := runIAM(t, loader, "bootstrap")
	require.ErrorContains(t, err, "--admin-password-file", "平台租户不存在时需要口令文件")
	assert.Zero(t, cmdITTenants(t, e.db))

	pwFile := writeSecret(t, cmdITPassword+"\n")
	out, err := runIAM(t, loader, "bootstrap", "--admin-password-file", pwFile, "--admin-username", "Root",
		"--platform-login-cidrs", "198.51.100.0/24, 192.0.2.0/24")
	require.NoError(t, err)
	assert.Contains(t, out, "已创建平台租户 platform（"+platform.String()+"）与超级管理员 root")
	assert.NotContains(t, out, cmdITPassword)

	assert.Equal(t, "platform", cmdITScalar[string](t, e.db, platform,
		"SELECT plan_code FROM tenant WHERE id = ? AND is_platform AND code = 'platform'", platform))
	cat, err := catalog.Load()
	require.NoError(t, err)
	assert.Equal(t, int64(len(cat.TemplatesFor(true))), cmdITScalar[int64](t, e.db, platform,
		"SELECT count(*) FROM role WHERE tenant_id = ? AND template_code IS NOT NULL", platform), "平台模板角色")
	assert.Equal(t, int64(3), cmdITScalar[int64](t, e.db, platform, "SELECT count(*) FROM role WHERE tenant_id = ?", platform))
	adminID := cmdITScalar[uuid.UUID](t, e.db, platform,
		"SELECT id FROM iam_user WHERE tenant_id = ? AND username = 'root'", platform)
	assert.True(t, cmdITScalar[bool](t, e.db, platform,
		"SELECT is_password_change_required FROM iam_user WHERE id = ?", adminID), "首次登录必须改密")
	assert.Equal(t, "system:iam-bootstrap", cmdITScalar[string](t, e.db, platform,
		"SELECT created_by FROM iam_user WHERE id = ?", adminID))
	assert.Equal(t, biz.TemplatePlatformSuperAdmin, cmdITScalar[string](t, e.db, platform, `SELECT r.code FROM role_binding b
JOIN role r ON r.id = b.role_id WHERE b.tenant_id = ? AND b.subject_id = ?`, platform, adminID), "绑定平台超级管理员")

	d := data.New(e.db.App, clock.Real(), idgen.V7{})
	var stored *biz.SecurityPolicy
	require.NoError(t, data.NewTransactor(d).InTx(context.Background(), platform, func(ctx context.Context) error {
		var err error
		stored, err = data.NewPolicyReader(d).GetSecurityPolicy(ctx, platform)
		return err
	}))
	assert.Equal(t, []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.51.100.0/24")},
		stored.LoginIPAllowlist)
	assert.Equal(t, biz.CaptchaAlways, stored.Captcha.Mode, "平台钳制后的策略（完整取值）")
	assert.NotZero(t, stored.Password.MaxAge)

	require.Equal(t, map[string]int{
		"dom.iam.tenant.created": 1, "dom.iam.user.created": 1,
		"audit.iam.tenant.created": 1, "audit.iam.user.created": 1,
	}, cmdITOutbox(t, e.db, platform))
	for _, s := range []string{"audit.iam.tenant.created", "audit.iam.user.created"} {
		recs := cmdITAudits(t, e.db, platform, s)
		require.Len(t, recs, 1, s)
		cmdITSystemActor(t, recs[0], biz.ActorBootstrap)
	}

	// 再次执行（换口令文件）：已存在，不修改任何数据。
	snapshot := func() []any {
		return []any{
			cmdITScalar[string](t, e.db, platform, "SELECT password_hash FROM iam_user WHERE id = ?", adminID),
			cmdITScalar[int64](t, e.db, platform, "SELECT revision FROM tenant WHERE id = ?", platform),
			cmdITTenants(t, e.db),
			cmdITScalar[int64](t, e.db, platform, "SELECT count(*) FROM iam_user WHERE tenant_id = ?", platform),
			cmdITOutbox(t, e.db, platform),
		}
	}
	before := snapshot()
	pwFile2 := writeSecret(t, "An0ther-Battery-Staple\n")
	out, err = runIAM(t, loader, "bootstrap", "--admin-password-file", pwFile2)
	require.NoError(t, err)
	assert.Equal(t, "平台租户已存在（"+platform.String()+"），未做任何修改。\n", out)
	assert.Equal(t, before, snapshot())

	// 删除口令文件后，不带任何创建参数、以生产配置重跑：仍以成功结束（发布流程不被打断）。
	require.NoError(t, os.Remove(pwFile2))
	out, err = runIAM(t, prodLoader(*e.cfg), "bootstrap")
	require.NoError(t, err)
	assert.Contains(t, out, "平台租户已存在")
	assert.Equal(t, before, snapshot())

	// 端到端：超级管理员经 gRPC 建租户。
	e.start(t)
	padm := withToken(e.apigw.token(t, &principal.Principal{
		Type: principal.TypeUser, ID: adminID.String(), Name: "root", TenantID: platform.String(), PlatformAdmin: true,
		DataScope: principal.ScopeAll,
	}))
	tn, err := iamv1.NewTenantServiceClient(e.conn).CreateTenant(padm, tenantITCreateReq("acme", "basic"))
	require.NoError(t, err)
	assert.Equal(t, "acme", tn.GetCode())
}

// TestBootstrapCommandProd 在独立库（无平台租户）上以生产配置验证创建前的检查：每个失败用例之后 tenant 表仍为空，
// 最后以合格输入创建成功（证明前面的失败不是环境问题）。
func TestBootstrapCommandProd(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	loader := prodLoader(*cfg)
	t.Run("预发布引导与种子口令命中部署指纹", func(t *testing.T) {
		staging := *cfg
		staging.App.Env = app.EnvStaging
		sum := sha256.Sum256([]byte(cmdITPassword))
		staging.App.DevSecretSHA256 = pkgconf.Fingerprints(hex.EncodeToString(sum[:]))
		file := writeSecret(t, cmdITPassword)
		for _, args := range [][]string{{"bootstrap", "--admin-password-file", file}, {"seed", "demo", "--password-file", file}} {
			_, err := runIAM(t, staticLoader(staging), args...)
			require.ErrorContains(t, err, "指纹")
			assert.NotContains(t, err.Error(), cmdITPassword)
			assert.Zero(t, cmdITTenants(t, d))
		}
	})
	const cidrs = "192.0.2.0/24"
	cases := []struct {
		name, password, cidrs string
		errParts              []string
	}{
		{"缺少白名单", cmdITPassword, "", []string{"--platform-login-cidrs"}},
		{"开发前缀口令", "dev-Platform-Admin-42", cidrs, []string{"PASSWORD_POLICY_VIOLATED", "开发"}},
		{"已知弱口令", "admin123", cidrs, []string{"PASSWORD_POLICY_VIOLATED", "弱口令"}},
		{"白名单全放行", cmdITPassword, "0.0.0.0/0", []string{"SECURITY_POLICY_INVALID"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			args := []string{"bootstrap", "--admin-password-file", writeSecret(t, c.password)}
			if c.cidrs != "" {
				args = append(args, "--platform-login-cidrs", c.cidrs)
			}
			_, err := runIAM(t, loader, args...)
			require.Error(t, err)
			for _, p := range c.errParts {
				assert.Contains(t, err.Error(), p)
			}
			assert.NotContains(t, err.Error(), c.password, "错误不含口令")
			assert.Zero(t, cmdITTenants(t, d), "不写任何数据")
		})
	}

	out, err := runIAM(t, loader, "bootstrap", "--admin-password-file", writeSecret(t, cmdITPassword),
		"--platform-login-cidrs", cidrs)
	require.NoError(t, err)
	assert.Contains(t, out, "已创建平台租户 platform")
	assert.Equal(t, int64(1), cmdITTenants(t, d))
}

// cmdITDemo 执行 seed demo 并返回演示租户 ID。
func cmdITDemo(t *testing.T, d *testutil.DB, loader configLoader) uuid.UUID {
	t.Helper()
	out, err := runIAM(t, loader, "seed", "demo", "--password-file", writeSecret(t, cmdITPassword+"\r\n"))
	require.NoError(t, err)
	require.Contains(t, out, "已创建演示租户 demo")
	var id uuid.UUID
	require.NoError(t, d.App.Conn(context.Background()).Raw("SELECT id FROM tenant WHERE code = 'demo'").Row().Scan(&id))
	return id
}

func TestSeedDemoCommand(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	loader := staticLoader(*cfg)

	_, err := runIAM(t, prodLoader(*cfg), "seed", "demo", "--password-file", writeSecret(t, cmdITPassword))
	require.ErrorContains(t, err, "生产环境禁止执行 seed")
	_, err = runIAM(t, loader, "seed")
	require.ErrorContains(t, err, "缺少子命令")
	_, err = runIAM(t, loader, "seed", "demo")
	require.ErrorContains(t, err, "--password-file")
	assert.Zero(t, cmdITTenants(t, d))

	id := cmdITDemo(t, d, loader)
	assert.Equal(t, "standard", cmdITScalar[string](t, d, id, "SELECT plan_code FROM tenant WHERE id = ?", id))
	for _, u := range []struct{ username, role string }{{"admin", "tenant_admin"}, {"viewer", "tenant_viewer"}} {
		assert.False(t, cmdITScalar[bool](t, d, id,
			"SELECT is_password_change_required FROM iam_user WHERE tenant_id = ? AND username = ?", id, u.username),
			"%s 不需要改密", u.username)
		assert.Equal(t, u.role, cmdITScalar[string](t, d, id, `SELECT r.code FROM role_binding b
JOIN role r ON r.id = b.role_id JOIN iam_user u ON u.id = b.subject_id WHERE u.tenant_id = ? AND u.username = ?`,
			id, u.username))
	}
	outbox := map[string]int{
		"dom.iam.tenant.created": 1, "dom.iam.user.created": 2, "audit.iam.tenant.created": 1, "audit.iam.user.created": 2,
	}
	assert.Equal(t, outbox, cmdITOutbox(t, d, id))
	for _, s := range []string{"audit.iam.tenant.created", "audit.iam.user.created"} {
		for _, rec := range cmdITAudits(t, d, id, s) {
			cmdITSystemActor(t, rec, biz.ActorSeed)
		}
	}

	out, err := runIAM(t, loader, "seed", "demo", "--password-file", writeSecret(t, "An0ther-Battery-Staple"))
	require.NoError(t, err)
	assert.Equal(t, "演示租户 demo 已存在（"+id.String()+"），未做任何修改。\n", out)
	assert.Equal(t, outbox, cmdITOutbox(t, d, id), "二次执行无写入")
	assert.Equal(t, int64(1), cmdITTenants(t, d))
	assert.Equal(t, int64(2), cmdITScalar[int64](t, d, id, "SELECT count(*) FROM iam_user WHERE tenant_id = ?", id))
}

// TestUserUnlockCommand 验证 break-glass 解锁：库内锁定、Valkey 锁标记与活动会话在 --force-logout 后全部清除，并在租户与
// 平台租户留痕；Valkey 不可达时库内已解锁、命令失败并提示；租户或用户不存在时返回对应错误。
func TestUserUnlockCommand(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	loader := staticLoader(*cfg)
	tenant := cmdITDemo(t, d, loader)
	platform := biz.PlatformTenantID
	userID := cmdITScalar[uuid.UUID](t, d, tenant,
		"SELECT id FROM iam_user WHERE tenant_id = ? AND username = 'viewer'", tenant)
	exec := func(sql string, args ...any) {
		t.Helper()
		err := d.App.InTx(db.WithTenant(context.Background(), tenant.String()), func(ctx context.Context) error {
			return d.App.Conn(ctx).Exec(sql, args...).Error
		})
		require.NoError(t, err)
	}
	lock := func() {
		exec(`UPDATE iam_user SET locked_until = now() + interval '10 minutes', failed_login_count = 5,
failed_window_start = now() WHERE id = ?`, userID)
	}
	locked := func() bool {
		return cmdITScalar[bool](t, d, tenant,
			"SELECT locked_until IS NOT NULL OR failed_login_count > 0 FROM iam_user WHERE id = ?", userID)
	}

	lock()
	c, err := cache.Open(cfg.Cache, cache.WithName("unlock-it"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	ls := data.NewLoginState(c, []byte(cfg.Login.KeyHashKey), []byte(cfg.Captcha.Key), clock.Real())
	ctx := context.Background()
	sub := biz.LoginSubject{TenantID: tenant, Username: "viewer"}
	require.NoError(t, ls.Lock(ctx, sub, time.Now().Add(10*time.Minute)))
	_, err = ls.AddFailure(ctx, sub, time.Minute)
	require.NoError(t, err)
	sessionID := uuid.Must(uuid.NewV7())
	exec(`INSERT INTO session (id, tenant_id, user_id, refresh_salt, refreshed_at, idle_expire_at, absolute_expire_at,
created_by, updated_by) VALUES (?, ?, ?, decode(repeat('ab', 32), 'hex'), now(), now() + interval '1 hour',
now() + interval '1 day', 'system:test', 'system:test')`, sessionID, tenant, userID)

	out, err := runIAM(t, loader, "user", "unlock", "--tenant", "demo", "--username", "Viewer", "--force-logout")
	require.NoError(t, err)
	assert.Contains(t, out, "已强制下线 1 个会话")
	assert.Contains(t, out, "已解锁用户 viewer")
	assert.False(t, locked(), "库内已解锁")
	_, lk, err := ls.LockedUntil(ctx, sub)
	require.NoError(t, err)
	assert.False(t, lk, "lk 键已删除")
	failures, err := ls.Failures(ctx, sub)
	require.NoError(t, err)
	assert.Zero(t, failures, "lf 键已删除")
	assert.Equal(t, "revoked", cmdITScalar[string](t, d, tenant, "SELECT state FROM session WHERE id = ?", sessionID))

	assert.Equal(t, 1, cmdITOutbox(t, d, tenant)["dom.iam.token.revoked"])
	for _, tid := range []uuid.UUID{tenant, platform} {
		for _, s := range []string{"audit.iam.user.force_logged_out", "audit.iam.user.unlocked"} {
			recs := cmdITAudits(t, d, tid, s)
			require.Len(t, recs, 1, "%s %s", tid, s)
			cmdITSystemActor(t, recs[0], biz.ActorCLI)
		}
	}

	// Valkey 不可达：库内已解锁，命令失败并提示。
	lock()
	unreachable := *cfg
	unreachable.Cache.Addrs = []string{"127.0.0.1:1"}
	out, err = runIAM(t, staticLoader(unreachable), "user", "unlock", "--tenant", "demo", "--username", "viewer")
	require.Error(t, err)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
	assert.Contains(t, out, "库内已解锁")
	assert.False(t, locked())

	// 参数与对象不存在。
	_, err = runIAM(t, loader, "user", "unlock", "--tenant", "nope", "--username", "viewer")
	assert.Equal(t, "TENANT_NOT_FOUND", errorx.ReasonOf(err))
	_, err = runIAM(t, loader, "user", "unlock", "--tenant", "demo", "--username", "nobody", "--force-logout")
	assert.Equal(t, "USER_NOT_FOUND", errorx.ReasonOf(err))
	_, err = runIAM(t, loader, "user", "unlock", "--tenant", "demo", "--username", "nobody")
	assert.Equal(t, "USER_NOT_FOUND", errorx.ReasonOf(err))
	_, err = runIAM(t, loader, "user", "unlock", "--tenant", "demo")
	require.ErrorContains(t, err, "--username")
	_, err = runIAM(t, loader, "user")
	require.ErrorContains(t, err, "缺少子命令")
}

func TestSeedDemoIsolatedCommand(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	loader := staticLoader(*cfg)
	ordinary := cmdITDemo(t, d, loader)
	id := uuid.MustParse("019ba570-0000-7000-8000-000000000001")
	args := []string{"seed", "demo", "--password-file", writeSecret(t, cmdITPassword), "--tenant-code", "p3fixture", "--tenant-id", id.String()}
	_, err := runIAM(t, prodLoader(*cfg), args...)
	require.ErrorContains(t, err, "生产环境禁止执行 seed")
	_, err = runIAM(t, loader, args[:6]...)
	require.Error(t, err)
	for range 2 {
		out, err := runIAM(t, loader, args...)
		require.NoError(t, err)
		assert.Contains(t, out, id.String())
	}
	assert.Equal(t, int64(2), cmdITTenants(t, d))
	assert.Equal(t, "demo", cmdITScalar[string](t, d, ordinary, "SELECT code FROM tenant WHERE id = ?", ordinary))
	assert.Equal(t, "p3fixture", cmdITScalar[string](t, d, id, "SELECT code FROM tenant WHERE id = ?", id))
	assert.Equal(t, int64(2), cmdITScalar[int64](t, d, id, "SELECT count(*) FROM iam_user WHERE tenant_id = ?", id))
}
