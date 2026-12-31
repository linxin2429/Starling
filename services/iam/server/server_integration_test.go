//go:build integration

package server

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// withToken 返回携带内部主体令牌的出站 context。
func withToken(token string) context.Context {
	return metadata.AppendToOutgoingContext(context.Background(), grpcx.HeaderPrincipal, token)
}

func TestServeEndToEnd(t *testing.T) {
	e := startServer(t)

	// 通过完整中间件链检查 JWKS 的缓存语义与路由标签。HEAD 匹配 GET 模板，错误方法不会进入处理器。
	for _, tt := range []struct {
		method, path, route string
		status              int
	}{
		{http.MethodGet, JWKSPath, JWKSPath, http.StatusOK},
		{http.MethodHead, JWKSPath, JWKSPath, http.StatusOK},
		{http.MethodPost, JWKSPath, "unmatched", http.StatusMethodNotAllowed},
		{http.MethodGet, "/nope", "unmatched", http.StatusNotFound},
	} {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			status, body, header := e.httpRequest(t, tt.method, tt.path)
			require.Equal(t, tt.status, status)
			if tt.status == http.StatusOK {
				assert.Equal(t, "public, max-age=300", header.Get("Cache-Control"))
				if tt.method == http.MethodGet {
					assert.Contains(t, body, `"kid":"jwt-1"`)
				} else {
					assert.Empty(t, body)
				}
			}
			labels := []string{`server="http"`, `method="` + tt.method + `"`, `route="` + tt.route + `"`}
			assert.InDelta(t, 1, authITMetric(t, e, "iot_http_requests_total", labels...), 0)
			assert.InDelta(t, 1, authITMetric(t, e, "iot_http_request_duration_seconds_count", labels...), 0)
		})
	}

	// 测试租户已是当前目录版本，启动时的目录同步不改动它，因此没有内置角色。
	tenant := e.db.CreateTenant(t, testutil.TenantSpec{})
	internal := iamv1.NewInternalServiceClient(e.conn)
	device := e.device.token(t, &principal.Principal{Type: principal.TypeService, ID: "device"})
	_, err := internal.ResolveRolePermissions(withToken(device), &iamv1.ResolveRolePermissionsRequest{
		TenantId: tenant.String(), Role: "tenant_viewer",
	})
	require.Equal(t, errorx.CodeNotFound, errorx.CodeOf(grpcx.FromError(err)), "登记的调用方通过鉴权，角色不存在")

	// 服务主体调用方白名单：rogue 的 kid 已登记，但不在 internal.callers 中。
	rogue := e.rogue.token(t, &principal.Principal{Type: principal.TypeService, ID: "rogue"})
	_, err = internal.ResolveRolePermissions(withToken(rogue), &iamv1.ResolveRolePermissionsRequest{
		TenantId: tenant.String(), Role: "tenant_viewer",
	})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))

	// 受众为 iot-internal 的令牌（grpcx 透传给业务服务的令牌）重放到 iam 被拒（ADR-0027）。
	ks, err := authn.NewKeySet(&e.device.key)
	require.NoError(t, err)
	foreign, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	replayed, _, err := foreign.Issue(&principal.Principal{Type: principal.TypeService, ID: "device"})
	require.NoError(t, err)
	_, err = internal.ResolveRolePermissions(withToken(replayed),
		&iamv1.ResolveRolePermissionsRequest{TenantId: tenant.String(), Role: "tenant_viewer"})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(grpcx.FromError(err)))

	// 用户主体不能调用内部接口；平台级接口只允许平台租户的用户（该 padm 属于普通租户且不是代租户，鉴权通过后由 biz 拒绝）。
	user := e.apigw.token(t, &principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: tenant.String(), PlatformAdmin: true,
	})
	_, err = internal.ResolveRolePermissions(withToken(user), &iamv1.ResolveRolePermissionsRequest{
		TenantId: tenant.String(), Role: "tenant_viewer",
	})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))
	_, err = iamv1.NewTenantServiceClient(e.conn).ListPlans(withToken(user), &iamv1.ListPlansRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(grpcx.FromError(err)))
	_, err = iamv1.NewTenantServiceClient(e.conn).ListPlans(context.Background(), &iamv1.ListPlansRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(grpcx.FromError(err)))

	// partman 当选即维护一次（不等下个周期），/metrics 随即出现分区余量与选主指标。
	require.Eventually(t, func() bool {
		resp, err := http.Get("http://" + e.handle.AdminAddr() + "/metrics") //nolint:noctx // 测试
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		return err == nil &&
			strings.Contains(string(body), `iot_db_partman_future_partitions{table="audit_log"}`) &&
			strings.Contains(string(body), `iot_leader_is_leader{election="partman.iam"} 1`)
	}, 30*time.Second, 50*time.Millisecond, "partman 当选后未执行维护")
}

func TestCatalogSyncComponent(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	// 先建目录版本落后的租户再启动：启动时的同步为它写入内置角色并递增权限版本。
	tenant := d.CreateTenant(t, testutil.TenantSpec{CatalogBehind: true})
	e := &testEnv{
		db:     d,
		device: newSigner(t, "device", []string{"service"}, authn.AudienceInternalIAM),
	}
	e.apigw = newSigner(t, "apigw", []string{"user", "app", "service"}, authn.AudienceInternalIAM)
	e.cfg = testConfig(t, d.Database, map[string]signer{"gw-1": e.apigw, "device-1": e.device})
	h, err := New(context.Background(), e.cfg)
	require.NoError(t, err)
	e.handle = h
	ctx, cancel := context.WithCancel(context.Background())
	e.cancel, e.done = cancel, make(chan error, 1)
	go func() { e.done <- h.Run(ctx) }()
	t.Cleanup(e.stop)
	e.conn, err = grpcx.Dial(grpcx.DefaultClientConfig(h.GRPCAddr()), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.conn.Close() })

	internal := iamv1.NewInternalServiceClient(e.conn)
	device := e.device.token(t, &principal.Principal{Type: principal.TypeService, ID: "device"})
	var resp *iamv1.ResolveRolePermissionsResponse
	require.Eventually(t, func() bool {
		resp, err = internal.ResolveRolePermissions(withToken(device), &iamv1.ResolveRolePermissionsRequest{
			TenantId: tenant.String(), Role: "tenant_viewer",
		})
		return err == nil
	}, 30*time.Second, 100*time.Millisecond, "目录同步组件应在当选后为已有租户写入内置角色")
	assert.Contains(t, resp.GetPermissions(), "iam:user:read")
	assert.Equal(t, int64(2), resp.GetPermVersion())

	// outbox relay 把权限变更与审计发布出去（mq_outbox 记录被标记为已发布）。
	require.Eventually(t, func() bool {
		var pending int
		err := d.App.Conn(context.Background()).Raw("SELECT count(*) FROM mq_outbox WHERE published_at IS NULL").
			Row().Scan(&pending)
		return err == nil && pending == 0
	}, 30*time.Second, 100*time.Millisecond, "outbox relay 应发布全部事件")
	var published int
	require.NoError(t, d.App.Conn(context.Background()).Raw("SELECT count(*) FROM mq_outbox").Row().Scan(&published))
	assert.GreaterOrEqual(t, published, 2)
}

// TestMigrationJob 从空库验证独立作业仅凭迁移配置建表，可重复执行且生产环境拒绝回退。
func TestMigrationJob(t *testing.T) {
	ctx := t.Context()
	d := pg.NewDatabase(t)
	dir := t.TempDir()
	password := filepath.Join(dir, "migrator")
	require.NoError(t, os.WriteFile(password, []byte(d.Password+"\n"), 0o600))
	t.Setenv(conf.EnvPrefix+"MIGRATE__PASSWORD_FILE", password)
	t.Setenv(conf.EnvPrefix+"DB__PASSWORD_FILE", filepath.Join(dir, "absent"))
	t.Setenv(conf.EnvPrefix+"KMS__LOCAL__KEYS_FILE", filepath.Join(dir, "absent"))
	cfg := fmt.Sprintf("app:\n  env: prod\nmigrate:\n  dsn: %s\n  app_role: %s\n  platform_role: %s\naudit:\n  retention: 8760h\nlogin_log:\n  retention: 4320h\n",
		d.MigratorDSN, d.AppRole(), d.PlatformRole())
	file := filepath.Join(dir, "migration.yaml")
	require.NoError(t, os.WriteFile(file, []byte(cfg), 0o600))
	for range 2 {
		require.NoError(t, Migrate(ctx, file, []string{db.MigrateUp}))
	}
	require.ErrorIs(t, Migrate(ctx, file, []string{db.MigrateDown}), db.ErrDestructiveMigration)
	appDB, err := db.Open(ctx, testutil.Config(d.AppDSN, d.Password, nil))
	require.NoError(t, err)
	t.Cleanup(appDB.Close)
	var n int
	require.NoError(t, appDB.Conn(ctx).Raw("SELECT count(id) FROM mq_outbox").Row().Scan(&n))
	assert.Zero(t, n)
	for _, parent := range []string{"audit_log", "login_log", "log_seal"} {
		err := appDB.Conn(ctx).Raw("SELECT count(*) FROM pg_inherits WHERE inhparent = ?::regclass", parent).Row().Scan(&n)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, n, 4, parent)
	}
}

func TestIAMExpansionMigrationJob(t *testing.T) {
	d := pg.NewDatabase(t)
	cfg := conf.DefaultConfig()
	cfg.Migrate.Config = testutil.Config(d.MigratorDSN, d.Password, nil)
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	ctx := t.Context()
	var out bytes.Buffer
	for _, version := range []string{"20261111010100", "20261227052301"} {
		out.Reset()
		require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUpTo, version}, &out))
		require.NotContains(t, out.String(), "partman log_seal")
	}
	require.Contains(t, out.String(), "partman audit_log")
	out.Reset()
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateRedo}, &out))
	require.Contains(t, out.String(), "partman audit_log")
	require.NotContains(t, out.String(), "partman log_seal")
	out.Reset()
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUp}, &out))
	require.Contains(t, out.String(), "partman log_seal")

	// 构造已过保留期的分区。迁移命令没有归档能力，重复执行后它们仍须挂载。
	pool, err := db.Open(ctx, cfg.Migrate.Config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	roles := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()}
	specs := data.PartitionSpecs(roles, 0, 0)
	past := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	pm, err := db.NewPartman(pool, specs, db.WithPartmanClock(clock.NewFake(past)))
	require.NoError(t, err)
	_, err = pm.Maintain(ctx)
	require.NoError(t, err)
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUp}, &out))
	for _, spec := range specs {
		var attached bool
		require.NoError(t, pool.Conn(ctx).Raw(`SELECT EXISTS(SELECT 1 FROM pg_inherits
 WHERE inhparent=?::regclass AND inhrelid=to_regclass(?))`, spec.Table, db.PartitionName(spec.Table, past)).
			Row().Scan(&attached))
		require.True(t, attached, spec.Table)
	}
}

func TestMigrateAndCommands(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	var out bytes.Buffer
	require.NoError(t, RunMigrate(context.Background(), cfg, []string{db.MigrateStatus}, &out))
	assert.Contains(t, out.String(), "20261111019000")
	out.Reset()
	require.NoError(t, RunMigrate(context.Background(), cfg, []string{db.MigrateUp}, &out), "已是最新时幂等")
	assert.Contains(t, out.String(), "partman audit_log")
	require.Error(t, RunMigrate(context.Background(), cfg, []string{"bogus"}, &out))

	// 迁移仍要求明确的迁移连接，服务仍需完整运行时配置。
	file := filepath.Join(t.TempDir(), "iam.yaml")
	require.NoError(t, os.WriteFile(file, []byte("app:\n  env: dev\n"), 0o600))
	require.Error(t, Migrate(context.Background(), file, []string{db.MigrateStatus}), "缺少迁移连接时拒绝")
	require.Error(t, Serve(context.Background(), file))

	for _, name := range []string{"bootstrap", "seed", "user", "dek"} {
		code := cli.ExecuteArgs(context.Background(), cli.Spec{Name: "iam", Commands: Commands(), Out: &out},
			[]string{name})
		assert.Equal(t, 1, code, "%s 缺少配置或子命令时失败", name)
	}
}

func TestRegisterFailsFast(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.Real())
	cfg := testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	cfg.NATS.Servers = []string{"nats://127.0.0.1:1"}
	cfg.NATS.ConnectTimeout = 200 * time.Millisecond
	_, err := New(context.Background(), cfg)
	require.Error(t, err, "NATS 不可用时装配失败并释放资源")

	cfg = testConfig(t, d.Database, map[string]signer{
		"gw-1": newSigner(t, "apigw", []string{"user"}, authn.AudienceInternalIAM),
	})
	ln, err := netListen(t)
	require.NoError(t, err)
	cfg.GRPC.Addr = ln
	_, err = New(context.Background(), cfg)
	require.Error(t, err, "端口冲突时立即失败")
}
