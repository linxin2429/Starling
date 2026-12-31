//go:build integration

package db_test

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

const pgBouncerPort = "6432/tcp"

// startPgBouncer 启动真实的 PgBouncer 事务池容器（PG-05、PG-67），不配置 ignore_startup_parameters 或
// track_extra_parameters，用于验证 DefaultConfig 的启动参数与事务池语义。
func startPgBouncer(t *testing.T, d *testutil.Database, maxPrepared int) string {
	t.Helper()
	ini := fmt.Sprintf(`[databases]
* = host=postgres port=5432

[pgbouncer]
listen_addr = 0.0.0.0
listen_port = 6432
auth_type = scram-sha-256
auth_file = /etc/pgbouncer/userlist.txt
pool_mode = transaction
default_pool_size = 1
max_client_conn = 20
max_prepared_statements = %d
`, maxPrepared)
	userlist := fmt.Sprintf("%q %q\n%q %q\n", d.AppRole(), d.Password, d.PlatformRole(), d.Password)

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ctr, err := testcontainers.Run(ctx, testutil.PgBouncerImage,
		network.WithNetwork([]string{"pgbouncer"}, pgNet),
		testcontainers.WithExposedPorts(pgBouncerPort),
		testcontainers.WithEntrypoint("/usr/bin/pgbouncer"),
		testcontainers.WithCmd("/etc/pgbouncer/pgbouncer.ini"),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{
				Reader: strings.NewReader(ini), ContainerFilePath: "/etc/pgbouncer/pgbouncer.ini", FileMode: 0o644,
			},
			testcontainers.ContainerFile{
				Reader: strings.NewReader(userlist), ContainerFilePath: "/etc/pgbouncer/userlist.txt", FileMode: 0o644,
			},
		),
		testcontainers.WithWaitStrategyAndDeadline(time.Minute,
			wait.ForAll(
				wait.ForLog("process up: PgBouncer"),
				wait.ForListeningPort(pgBouncerPort),
			)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctr.Terminate(context.Background(), testcontainers.StopTimeout(0)) })
	endpoint, err := ctr.PortEndpoint(ctx, pgBouncerPort, "")
	require.NoError(t, err)
	return endpoint
}

func pgBouncerDSN(endpoint, user, database string) string {
	return (&url.URL{
		Scheme:   "postgres",
		User:     url.User(user),
		Host:     endpoint,
		Path:     "/" + database,
		RawQuery: "sslmode=disable",
	}).String()
}

// applyRoleTimeouts 按 PG-42（同 iotctl pg init）为测试角色设置账号级超时。
func applyRoleTimeouts(t *testing.T, d *testutil.Database) {
	t.Helper()
	ctx := t.Context()
	admin, err := pgx.Connect(ctx, pg.AdminDSN())
	require.NoError(t, err)
	defer func() { _ = admin.Close(context.Background()) }()
	stmts := []string{
		fmt.Sprintf("ALTER ROLE %s SET statement_timeout = '5s'", d.AppRole()),
		fmt.Sprintf("ALTER ROLE %s SET lock_timeout = '2s'", d.AppRole()),
		fmt.Sprintf("ALTER ROLE %s SET idle_in_transaction_session_timeout = '30s'", d.AppRole()),
		fmt.Sprintf("ALTER ROLE %s SET statement_timeout = '60s'", d.PlatformRole()),
		fmt.Sprintf("ALTER ROLE %s SET lock_timeout = '5s'", d.PlatformRole()),
		fmt.Sprintf("ALTER ROLE %s SET idle_in_transaction_session_timeout = '60s'", d.PlatformRole()),
	}
	for _, stmt := range stmts {
		_, err := admin.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}
}

func readSessionSettings(ctx context.Context, t *testing.T, pool *db.DB) (stmt, lock, idle, appName string) {
	t.Helper()
	require.NoError(t, pool.InTx(ctx, func(ctx context.Context) error {
		return pool.Conn(ctx).Raw(`SELECT current_setting('statement_timeout'),
			current_setting('lock_timeout'),
			current_setting('idle_in_transaction_session_timeout'),
			current_setting('application_name')`).Row().Scan(&stmt, &lock, &idle, &appName)
	}, db.TenantOptional()))
	return stmt, lock, idle, appName
}

// TestPgBouncerTransactionPool 使用真实的 PgBouncer 1.24.1 事务池验证 DefaultConfig 能直接建连、
// 沿用 ALTER ROLE 账号级超时（PG-42），并覆盖 RLS 复用、管道化事务与 simple_protocol 回退（PG-67）。
func TestPgBouncerTransactionPool(t *testing.T) {
	d := setup(t)
	applyRoleTimeouts(t, d)
	endpoint := startPgBouncer(t, d, 200)
	ctx := t.Context()

	appCfg := db.DefaultConfig("pgbouncer-app")
	appCfg.DSN, appCfg.Password = pgBouncerDSN(endpoint, d.AppRole(), d.Name), d.Password
	appCfg.MaxConns = 4
	app := open(t, appCfg, db.WithName("pgbouncer-app"))

	require.NoError(t, app.Ping(ctx), "DefaultConfig 经 PgBouncer 建连不得因未登记启动参数失败")
	stmt, lock, idle, appName := readSessionSettings(ctx, t, app)
	assert.Equal(t, "5s", stmt)
	assert.Equal(t, "2s", lock)
	assert.Equal(t, "30s", idle)
	assert.Equal(t, "pgbouncer-app", appName)

	platCfg := db.DefaultConfig("pgbouncer-platform")
	platCfg.DSN, platCfg.Password = pgBouncerDSN(endpoint, d.PlatformRole(), d.Name), d.Password
	platCfg.MaxConns = 2
	platCfg.AllowPlatform = true
	platform := open(t, platCfg, db.WithName("pgbouncer-platform"))

	stmt, lock, idle, appName = readSessionSettings(ctx, t, platform)
	assert.Equal(t, "1min", stmt, "平台角色应沿用 ALTER ROLE 的 60s，不被默认值覆盖")
	assert.Equal(t, "5s", lock)
	assert.Equal(t, "1min", idle)
	assert.Equal(t, "pgbouncer-platform", appName)

	t.Run("rls_and_local_timeout", func(t *testing.T) {
		verifyPgBouncerRLSAndTimeout(t, app, platform)
	})
	t.Run("pipeline_and_read_row", func(t *testing.T) {
		verifyPgBouncerPipeline(t, app)
	})
	t.Run("explicit_startup_timeout_rejected", func(t *testing.T) {
		for _, tc := range []struct {
			param  string
			mutate func(*db.Config)
		}{
			{"statement_timeout", func(c *db.Config) { c.StatementTimeout = 5 * time.Second }},
			{"lock_timeout", func(c *db.Config) { c.LockTimeout = 2 * time.Second }},
			{"idle_in_transaction_session_timeout", func(c *db.Config) { c.IdleInTxTimeout = 30 * time.Second }},
		} {
			badCfg := db.DefaultConfig("pgbouncer-bad")
			badCfg.DSN, badCfg.Password = pgBouncerDSN(endpoint, d.AppRole(), d.Name), d.Password
			tc.mutate(&badCfg)
			bad := open(t, badCfg, db.WithName("pgbouncer-bad-"+tc.param))
			err := bad.Ping(t.Context())
			require.Error(t, err, "验证测试用的 PgBouncer 确实会拒绝 %s 启动参数", tc.param)
			assert.Contains(t, err.Error(), "unsupported startup parameter: "+tc.param)
		}
	})
	t.Run("simple_protocol_without_prepared_statements", func(t *testing.T) {
		simpleEndpoint := startPgBouncer(t, d, 0)
		cfg := db.DefaultConfig("pgbouncer-simple")
		cfg.DSN, cfg.Password = pgBouncerDSN(simpleEndpoint, d.AppRole(), d.Name), d.Password
		cfg.QueryExecMode = db.QueryExecModeSimpleProtocol
		simple := open(t, cfg, db.WithName("pgbouncer-simple"))

		subCtx := db.WithTenant(t.Context(), tenantA)
		require.NoError(t, insertDevice(subCtx, simple, tenantA, "pgb-simple-1"))
		n, err := countDevices(subCtx, simple)
		require.NoError(t, err)
		assert.Positive(t, n)
	})
}

func verifyPgBouncerRLSAndTimeout(t *testing.T, app, platform *db.DB) {
	t.Helper()
	ctx := t.Context()
	ctxA, ctxB := db.WithTenant(ctx, tenantA), db.WithTenant(ctx, tenantB)

	require.NoError(t, insertDevice(ctxA, app, tenantA, "pgb-a-1"))
	require.NoError(t, insertDevice(ctxB, app, tenantB, "pgb-b-1"))

	n, err := countDevices(ctxA, app)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	n, err = countDevices(ctxB, app)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	n, err = countDevices(db.AsPlatform(ctx), platform)
	require.NoError(t, err)
	assert.Equal(t, 2, n)

	// 复用同一条后端连接后，缺租户事务仍须 fail closed。
	_, err = countDevices(ctx, app)
	require.Error(t, err)
	assert.True(t, db.IsTenantRequired(err), err)

	// 事务内 SET LOCAL 生效，且提交/回滚后不泄漏到复用同一后端连接的下一次事务。
	err = app.InTx(ctxA, func(ctx context.Context) error {
		if err := app.Conn(ctx).Exec("SET LOCAL statement_timeout = '50ms'").Error; err != nil {
			return err
		}
		return db.MapError(app.Conn(ctx).Exec("SELECT pg_sleep(2)").Error)
	})
	assert.Equal(t, errorx.CodeDeadlineExceeded, errorx.CodeOf(err))
	stmt, _, _, _ := readSessionSettings(ctx, t, app)
	assert.Equal(t, "5s", stmt, "SET LOCAL 不应泄漏到后续事务")
}

func verifyPgBouncerPipeline(t *testing.T, app *db.DB) {
	t.Helper()
	ctx := db.WithTenant(t.Context(), tenantA)
	id := idgen.New()
	require.NoError(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
		return p.Writes(ctx).Exec(insertSQL, id, tenantA, product, "pgb-pipe-1").Error
	}))
	require.NoError(t, app.InPipeline(ctx, func(ctx context.Context, p *db.Pipeline) error {
		var rev int64
		if err := p.QueryRow(ctx, scanInto(&rev), lockSQL, tenantA, id); err != nil {
			return err
		}
		return p.Writes(ctx).Exec(updateSQL, rev+1, tenantA, id).Error
	}))
	assert.Equal(t, int64(2), revision(ctx, t, app, id))

	var mode string
	require.NoError(t, app.InTx(ctx, func(ctx context.Context) error {
		return scanOne(ctx, app, &mode, "SELECT current_setting('plan_cache_mode')")
	}))
	assert.Equal(t, "auto", mode, "管道化事务的 plan_cache_mode 不应泄漏到后续事务")
}
