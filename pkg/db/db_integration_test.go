//go:build integration

package db_test

import (
	"bytes"
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/pressly/goose/v3"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

//go:embed testdata/migrations/*.sql
var migrationFiles embed.FS

const (
	tenantA = "0190f5a0-0000-7000-8000-00000000000a"
	tenantB = "0190f5a0-0000-7000-8000-00000000000b"
	product = "0190f5a0-0000-7000-8000-0000000000f1"
)

var (
	pg    *testutil.Postgres
	pgNet *testcontainers.DockerNetwork
)

// TestMain 为整个包启动一次 PostgreSQL 容器，每个测试使用独立的 database 与账号（TEST-26）。
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	var err error
	pgNet, err = network.New(ctx)
	if err != nil {
		cancel()
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	pg, err = testutil.StartPostgresWithOptions(ctx, network.WithNetwork([]string{"postgres"}, pgNet))
	cancel()
	if err != nil {
		_ = pgNet.Remove(context.Background())
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	if err := pg.Terminate(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	if err := pgNet.Remove(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func migrations(t *testing.T) fs.FS {
	t.Helper()
	sub, err := fs.Sub(migrationFiles, "testdata/migrations")
	require.NoError(t, err)
	return sub
}

// rlsMigration 构造用 db.EnableRLS 生成策略的 Go 迁移。
func rlsMigration(version int64, table, platformRole string) *goose.Migration {
	up := &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		stmt, err := db.EnableRLS(table, db.RLSOptions{PlatformRole: platformRole})
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, stmt)
		return err
	}}
	down := &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
		stmt, err := db.DisableRLS(table)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, stmt)
		return err
	}}
	return goose.NewGoMigration(version, up, down)
}

func goMigrations(d *testutil.Database) db.MigratorOption {
	return db.WithGoMigrations(
		rlsMigration(20261108000002, "device", d.PlatformRole()),
		rlsMigration(20261108000004, "audit_log", d.PlatformRole()),
	)
}

func config(dsn, password string, mutate func(c *db.Config)) db.Config {
	c := db.DefaultConfig("it")
	c.DSN, c.Password = dsn, password
	c.MaxConns = 4
	if mutate != nil {
		mutate(&c)
	}
	return c
}

func newMigrator(t *testing.T, d *testutil.Database, out *bytes.Buffer, opts ...db.MigratorOption) *db.Migrator {
	t.Helper()
	cfg := db.DefaultMigrateConfig("it")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	m, err := db.OpenMigrator(cfg, migrations(t), append([]db.MigratorOption{db.WithOutput(out), goMigrations(d)}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

// setup 创建独立测试库并执行全部迁移。
func setup(t *testing.T) *testutil.Database {
	t.Helper()
	d := pg.NewDatabase(t)
	var out bytes.Buffer
	require.NoError(t, newMigrator(t, d, &out).Run(t.Context(), []string{"up"}))
	return d
}

func open(t *testing.T, cfg db.Config, opts ...db.Option) *db.DB {
	t.Helper()
	pool, err := db.Open(t.Context(), cfg, opts...)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func insertDevice(ctx context.Context, pool *db.DB, tenant, name string) error {
	return pool.InTx(ctx, func(ctx context.Context) error {
		err := pool.Conn(ctx).Exec(`INSERT INTO device (id, tenant_id, product_id, name, created_by, updated_by)
VALUES (?, ?, ?, ?, 'system:test', 'system:test')`, idgen.NewString(), tenant, product, name).Error
		return db.MapError(err)
	})
}

// scanOne 执行返回单行单列的查询。
func scanOne(ctx context.Context, pool *db.DB, dest any, query string, args ...any) error {
	return pool.Conn(ctx).Raw(query, args...).Row().Scan(dest)
}

// countDevices 不带 tenant_id 条件统计设备数：故意省略应用层过滤，验证 RLS 兜底（TEST-49）。
func countDevices(ctx context.Context, pool *db.DB) (int, error) {
	var n int
	err := pool.InTx(ctx, func(ctx context.Context) error {
		return scanOne(ctx, pool, &n, "SELECT count(*) FROM device")
	}, db.ReadOnly())
	return n, err
}

func TestMigratorLifecycle(t *testing.T) {
	d := pg.NewDatabase(t)
	var out bytes.Buffer
	m := newMigrator(t, d, &out)
	ctx := t.Context()
	run := func(args ...string) string {
		t.Helper()
		out.Reset()
		require.NoError(t, m.Run(ctx, args), strings.Join(args, " "))
		return out.String()
	}

	assert.Contains(t, run("up"), "OK     up   20261108000003_create_audit_log.sql")
	assert.Contains(t, run("version"), "当前版本：20261108000004")
	assert.Contains(t, run("up"), "没有可执行的迁移")
	status := run("status")
	assert.Equal(t, 4, strings.Count(status, "applied"))

	// 注释完整性（PG-19，database-postgresql.md 12.3）：迁移后不允许存在缺少注释的表或列。
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	var missing int
	require.NoError(t, admin.QueryRow(ctx, `SELECT count(*) FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
  AND c.relname <> 'goose_db_version'
  AND (col_description(c.oid, a.attnum) IS NULL OR obj_description(c.oid, 'pg_class') IS NULL)`).Scan(&missing))
	assert.Zero(t, missing)

	// RLS 已由 Go 迁移启用 ENABLE + FORCE。
	var rls, force bool
	require.NoError(t, admin.QueryRow(ctx,
		"SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = 'device'").Scan(&rls, &force))
	assert.True(t, rls)
	assert.True(t, force)

	assert.Contains(t, run("down"), "OK     down 20261108000004")
	assert.Contains(t, run("version"), "当前版本：20261108000003")
	run("down-to", "20261108000001")
	assert.Contains(t, run("version"), "当前版本：20261108000001")
	redo := run("redo")
	assert.Contains(t, redo, "down 20261108000001_create_device.sql")
	assert.Contains(t, redo, "up   20261108000001_create_device.sql")
	run("up-to", "20261108000002")
	assert.Contains(t, run("version"), "当前版本：20261108000002")
	run("reset")
	assert.Contains(t, run("version"), "当前版本：0")
	assert.Contains(t, run("down"), "没有可执行的迁移")
	run("up")

	// 生产模式拒绝回退。
	prod := newMigrator(t, d, &out, db.WithProduction(true))
	require.ErrorIs(t, prod.Run(ctx, []string{"reset"}), db.ErrDestructiveMigration)
}

// 多个实例同时执行迁移时，会话级 advisory lock 保证串行执行且结果一致（PG-49）。
func TestMigratorConcurrentUp(t *testing.T) {
	d := pg.NewDatabase(t)
	const n = 4
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for range n {
		m := newMigrator(t, d, &bytes.Buffer{})
		wg.Go(func() { errs <- m.Run(t.Context(), []string{"up"}) })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	var out bytes.Buffer
	require.NoError(t, newMigrator(t, d, &out).Run(t.Context(), []string{"version"}))
	assert.Contains(t, out.String(), "当前版本：20261108000004")
}

func TestMigrateFunc(t *testing.T) {
	d := pg.NewDatabase(t)
	var out bytes.Buffer
	fn := db.MigrateFunc(migrations(t), func(file string) (db.Config, bool, error) {
		assert.Equal(t, "device.yaml", file)
		cfg := db.DefaultMigrateConfig("it")
		cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
		return cfg, false, nil
	}, db.WithOutput(&out), goMigrations(d))
	require.NoError(t, fn(t.Context(), "device.yaml", []string{"up"}))
	require.NoError(t, fn(t.Context(), "device.yaml", []string{"version"}))
	assert.Contains(t, out.String(), "当前版本：20261108000004")
}

func TestRLSIsolation(t *testing.T) {
	d := setup(t)
	ctx := t.Context()
	app := open(t, config(d.AppDSN, d.Password, nil), db.WithName("app"))
	ctxA, ctxB := db.WithTenant(ctx, tenantA), db.WithTenant(ctx, tenantB)

	require.NoError(t, insertDevice(ctxA, app, tenantA, "a-1"))
	require.NoError(t, insertDevice(ctxA, app, tenantA, "a-2"))
	require.NoError(t, insertDevice(ctxB, app, tenantB, "b-1"))

	n, err := countDevices(ctxA, app)
	require.NoError(t, err)
	assert.Equal(t, 2, n, "租户 A 只能看到自己的设备")
	n, err = countDevices(ctxB, app)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// 写入其他租户的数据被 WITH CHECK 拒绝（42501 → PERMISSION_DENIED）。
	err = insertDevice(ctxA, app, tenantB, "sneaky")
	require.Error(t, err)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))

	// 更新其他租户的数据影响 0 行。
	err = app.InTx(ctxA, func(ctx context.Context) error {
		res := app.Conn(ctx).Exec("UPDATE device SET name = 'hijacked' WHERE name = 'b-1'")
		if res.Error != nil {
			return res.Error
		}
		assert.Zero(t, res.RowsAffected)
		return nil
	})
	require.NoError(t, err)

	// 未设置租户（fail closed）：InTx 直接返回 ErrTenantRequired（INTERNAL），连接池直连由 RLS 报错。
	_, err = countDevices(ctx, app)
	require.Error(t, err)
	assert.True(t, db.IsTenantRequired(err), err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	var x int
	require.Error(t, scanOne(ctx, app, &x, "SELECT count(*) FROM device"))

	// 迁移账号是 owner，在 FORCE 下同样受策略约束。
	owner := open(t, config(d.MigratorDSN, d.Password, nil), db.WithName("owner"))
	_, err = countDevices(ctx, owner)
	assert.True(t, db.IsTenantRequired(err), err)
	require.NoError(t, owner.InTx(ctx, func(ctx context.Context) error {
		return scanOne(ctx, owner, &n, "SELECT count(*) FROM device")
	}, db.TenantOptional()))
	assert.Zero(t, n, "owner 在无租户事务中同样看不到数据")
	n, err = countDevices(ctxB, owner)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// 应用账号不是表 owner。
	var tableOwner string
	require.NoError(t, scanOne(ctx, app, &tableOwner, "SELECT tableowner FROM pg_tables WHERE tablename = 'device'"))
	assert.Equal(t, d.MigratorRole(), tableOwner)
}

// 缺租户的事务在新连接与复用连接上表现一致（复用连接时，之前事务的 SET LOCAL 已把 app.tenant_id 留成空串）。
func TestTenantRequiredOnReusedConnection(t *testing.T) {
	d := setup(t)
	ctx := t.Context()
	// 单连接的连接池保证后续事务复用同一条连接。
	app := open(t, config(d.AppDSN, d.Password, func(c *db.Config) { c.MaxConns = 1 }), db.WithName("app"))
	countOptional := func() (int, error) {
		var n int
		err := app.InTx(ctx, func(ctx context.Context) error {
			return db.MapError(scanOne(ctx, app, &n, "SELECT count(*) FROM device"))
		}, db.TenantOptional())
		return n, err
	}

	// 新连接：TenantOptional 时租户表读取为空，不报错；未声明时返回 ErrTenantRequired。
	n, err := countOptional()
	require.NoError(t, err)
	assert.Zero(t, n)
	_, err = countDevices(ctx, app)
	assert.True(t, db.IsTenantRequired(err), err)

	// 用同一条连接执行带租户的事务，使会话中留下 app.tenant_id 占位变量。
	require.NoError(t, insertDevice(db.WithTenant(ctx, tenantA), app, tenantA, "a-1"))
	var setting string
	require.NoError(t, scanOne(ctx, app, &setting, "SELECT current_setting('app.tenant_id')"))
	assert.Empty(t, setting, "事务结束后占位变量为空串")

	// 复用连接：结果与新连接一致，不会变成 22P02 / INVALID_ARGUMENT。
	_, err = countDevices(ctx, app)
	require.Error(t, err)
	assert.True(t, db.IsTenantRequired(err), err)
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	n, err = countOptional()
	require.NoError(t, err)
	assert.Zero(t, n, "无租户事务看不到任何租户的数据")

	// 无租户事务写租户表被 WITH CHECK 拒绝。
	err = app.InTx(ctx, func(ctx context.Context) error {
		err := app.Conn(ctx).Exec(`INSERT INTO device (id, tenant_id, product_id, name, created_by, updated_by)
VALUES (?, ?, ?, 'none', 'system:test', 'system:test')`, idgen.NewString(), tenantA, product).Error
		return db.MapError(err)
	}, db.TenantOptional())
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
}

func TestRLSPlatformBypass(t *testing.T) {
	d := setup(t)
	ctx := t.Context()
	app := open(t, config(d.AppDSN, d.Password, nil), db.WithName("app"))
	require.NoError(t, insertDevice(db.WithTenant(ctx, tenantA), app, tenantA, "a-1"))
	require.NoError(t, insertDevice(db.WithTenant(ctx, tenantB), app, tenantB, "b-1"))

	platform := open(t, config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true }),
		db.WithName("platform"))
	n, err := countDevices(db.AsPlatform(ctx), platform)
	require.NoError(t, err)
	assert.Equal(t, 2, n, "平台模式可跨租户读取")
	require.NoError(t, insertDevice(db.AsPlatform(ctx), platform, tenantB, "b-by-platform"), "平台模式可写任意租户")

	n, err = countDevices(db.WithTenant(ctx, tenantA), platform)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "平台账号未进入平台模式时同样受租户隔离")

	_, err = countDevices(db.AsPlatform(ctx), app)
	require.ErrorIs(t, err, db.ErrPlatformNotAllowed)

	// 即使误把应用连接池配置为允许平台模式，平台策略只授予平台角色，应用账号仍看不到跨租户数据。
	misconfigured := open(t, config(d.AppDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true }),
		db.WithName("misconfigured"))
	n, err = countDevices(db.AsPlatform(ctx), misconfigured)
	require.NoError(t, err)
	assert.Zero(t, n)

	// 应用账号自行设置 app.bypass_rls 也无效。
	err = app.InTx(db.WithTenant(ctx, tenantA), func(ctx context.Context) error {
		if err := app.Conn(ctx).Exec("SELECT set_config('app.bypass_rls', 'on', true)").Error; err != nil {
			return err
		}
		var n int
		if err := scanOne(ctx, app, &n, "SELECT count(*) FROM device"); err != nil {
			return err
		}
		assert.Equal(t, 1, n)
		return nil
	})
	require.NoError(t, err)
}

func TestRLSSimpleProtocol(t *testing.T) {
	d := setup(t)
	ctx := t.Context()
	app := open(t, config(d.AppDSN, d.Password, func(c *db.Config) {
		c.QueryExecMode = db.QueryExecModeSimpleProtocol
		c.StatementTimeout, c.LockTimeout, c.IdleInTxTimeout = 0, 0, 0
	}), db.WithName("simple"))
	require.NoError(t, insertDevice(db.WithTenant(ctx, tenantA), app, tenantA, "a-1"))
	require.NoError(t, insertDevice(db.WithTenant(ctx, tenantB), app, tenantB, "b-1"))
	n, err := countDevices(db.WithTenant(ctx, tenantA), app)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

// gatherCounter 汇总 registry 中指定计数器的全部序列。
func gatherCounter(t *testing.T, reg *prometheus.Registry, name string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	var sum float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			sum += metricValue(m)
		}
	}
	return sum
}

func metricValue(m *dto.Metric) float64 {
	if c := m.GetCounter(); c != nil {
		return c.GetValue()
	}
	return m.GetGauge().GetValue()
}

// barrier 让两个事务都完成读取后再继续写入，从而稳定制造冲突。
type barrier struct {
	wg sync.WaitGroup
}

func newBarrier(n int) *barrier {
	b := &barrier{}
	b.wg.Add(n)
	return b
}

func (b *barrier) wait() {
	b.wg.Done()
	b.wg.Wait()
}

// 两个 SERIALIZABLE 事务读同一谓词后各自插入（写偏斜），其中一个提交时收到 40001，由 InTx 重试成功。
func TestInTxSerializationRetry(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	reg := prometheus.NewRegistry()
	app := open(t, config(d.AppDSN, d.Password, func(c *db.Config) {
		c.TxRetryBaseDelay, c.TxRetryMaxDelay = 5*time.Millisecond, 20*time.Millisecond
	}), db.WithName("app"), db.WithRegisterer(reg))

	b := newBarrier(2)
	var attempts atomic.Int32
	work := func(name string) error {
		first := true
		return app.InTx(ctx, func(ctx context.Context) error {
			attempts.Add(1)
			var n int
			if err := scanOne(ctx, app, &n, "SELECT count(*) FROM device WHERE name LIKE 'ser-%'"); err != nil {
				return err
			}
			if first {
				first = false
				b.wait()
			}
			return app.Conn(ctx).Exec(`INSERT INTO device (id, tenant_id, product_id, name, created_by, updated_by)
VALUES (?, ?, ?, ?, 'system:test', 'system:test')`, idgen.NewString(), tenantA, product, fmt.Sprintf("%s-%d", name, n)).Error
		}, db.WithIsolation(db.Serializable))
	}
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Go(func() { errs <- work("ser-a") })
	wg.Go(func() { errs <- work("ser-b") })
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	assert.GreaterOrEqual(t, attempts.Load(), int32(3), "至少有一个事务被重试")
	assert.GreaterOrEqual(t, gatherCounter(t, reg, "iot_db_tx_retries_total"), 1.0)
	n, err := countDevices(ctx, app)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
}

// 两个事务以相反顺序更新两行形成死锁，被选为牺牲者的事务收到 40P01，由 InTx 重试成功。
func TestInTxDeadlockRetry(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	reg := prometheus.NewRegistry()
	app := open(t, config(d.AppDSN, d.Password, func(c *db.Config) {
		c.LockTimeout = 30 * time.Second // 让死锁检测（deadlock_timeout 默认 1s）先于锁超时触发
		c.TxRetryBaseDelay, c.TxRetryMaxDelay = 5*time.Millisecond, 20*time.Millisecond
	}), db.WithName("app"), db.WithRegisterer(reg))
	require.NoError(t, insertDevice(ctx, app, tenantA, "row-1"))
	require.NoError(t, insertDevice(ctx, app, tenantA, "row-2"))

	b := newBarrier(2)
	work := func(firstRow, secondRow string) error {
		first := true
		return app.InTx(ctx, func(ctx context.Context) error {
			if err := app.Conn(ctx).Exec("UPDATE device SET revision = revision + 1 WHERE name = ?", firstRow).Error; err != nil {
				return err
			}
			if first {
				first = false
				b.wait()
			}
			return app.Conn(ctx).Exec("UPDATE device SET revision = revision + 1 WHERE name = ?", secondRow).Error
		})
	}
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	wg.Go(func() { errs <- work("row-1", "row-2") })
	wg.Go(func() { errs <- work("row-2", "row-1") })
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	mfs, err := reg.Gather()
	require.NoError(t, err)
	found := false
	for _, mf := range mfs {
		if mf.GetName() != "iot_db_tx_retries_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "sqlstate" && l.GetValue() == db.SQLStateDeadlockDetected {
					found = m.GetCounter().GetValue() >= 1
				}
			}
		}
	}
	assert.True(t, found, "应记录一次 40P01 重试")
	var total int64
	require.NoError(t, app.InTx(ctx, func(ctx context.Context) error {
		return scanOne(ctx, app, &total, "SELECT sum(revision) FROM device")
	}))
	assert.Equal(t, int64(6), total, "两个事务各把两行的 revision 加 1")
}

func TestMapErrorIntegration(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	app := open(t, config(d.AppDSN, d.Password, nil), db.WithName("app"))
	require.NoError(t, insertDevice(ctx, app, tenantA, "dup"))

	err := insertDevice(ctx, app, tenantA, "dup")
	require.Error(t, err)
	assert.Equal(t, errorx.CodeAlreadyExists, errorx.CodeOf(err))
	assert.Equal(t, "uk_device_product_id_name", errorx.From(err).Metadata()[db.MetaConstraint])
	assert.True(t, db.IsUniqueViolation(err, "uk_device_product_id_name"))

	err = insertDevice(ctx, app, tenantA, strings.Repeat("x", 65))
	require.Error(t, err)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	assert.Equal(t, "ck_device_name", errorx.From(err).Metadata()[db.MetaConstraint])

	err = app.InTx(ctx, func(ctx context.Context) error {
		var id string
		return db.MapError(scanOne(ctx, app, &id, "SELECT id FROM device WHERE name = 'none'"))
	})
	assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(err))

	err = app.InTx(ctx, func(ctx context.Context) error {
		if err := app.Conn(ctx).Exec("SET LOCAL statement_timeout = '50ms'").Error; err != nil {
			return err
		}
		return db.MapError(app.Conn(ctx).Exec("SELECT pg_sleep(2)").Error)
	})
	assert.Equal(t, errorx.CodeDeadlineExceeded, errorx.CodeOf(err))

	err = app.InTx(ctx, func(ctx context.Context) error {
		return db.MapError(app.Conn(ctx).Exec("SELECT 'x'::uuid").Error)
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestPartmanIntegration(t *testing.T) {
	d := setup(t)
	ctx := t.Context()
	owner := open(t, config(d.MigratorDSN, d.Password, nil), db.WithName("owner"))
	clk := clock.NewFake(time.Date(2026, 11, 15, 8, 0, 0, 0, time.UTC))
	var archived []string
	pm, err := db.NewPartman(owner, []db.PartitionSpec{{
		Table:     "audit_log",
		Retention: 90 * 24 * time.Hour,
		RLS:       &db.RLSOptions{PlatformRole: d.PlatformRole()},
		Grants: []db.PartitionGrant{
			{Revoke: true, Privileges: []string{"UPDATE", "DELETE", "TRUNCATE"}, Role: d.AppRole()},
		},
		BeforeDrop: func(_ context.Context, partition string) error {
			archived = append(archived, partition)
			return nil
		},
	}}, db.WithPartmanClock(clk))
	require.NoError(t, err)
	reg := prometheus.NewRegistry()
	require.NoError(t, pm.Register(reg))

	reports, err := pm.Maintain(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"audit_log_p202611", "audit_log_p202612", "audit_log_p202701", "audit_log_p202702"},
		reports[0].Created)
	assert.Equal(t, 3, reports[0].FuturePartitions)
	assert.InDelta(t, 3, gatherCounter(t, reg, "iot_db_partman_future_partitions"), 0)

	// 再次维护是幂等的。
	reports, err = pm.Maintain(ctx)
	require.NoError(t, err)
	assert.Empty(t, reports[0].Created)

	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	var parts, withRLS, defaults int
	require.NoError(t, admin.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE c.relrowsecurity AND c.relforcerowsecurity),
  count(*) FILTER (WHERE pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT')
FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
WHERE i.inhparent = 'audit_log'::regclass`).Scan(&parts, &withRLS, &defaults))
	assert.Equal(t, 4, parts)
	assert.Equal(t, 4, withRLS, "新分区同步启用 RLS")
	assert.Zero(t, defaults, "不建 DEFAULT 分区")

	app := open(t, config(d.AppDSN, d.Password, nil), db.WithName("app"))
	insert := func(ctx context.Context, tenant string, at time.Time) error {
		return app.InTx(ctx, func(ctx context.Context) error {
			err := app.Conn(ctx).Exec(`INSERT INTO audit_log (id, tenant_id, action, created_at, created_by, updated_by)
VALUES (?, ?, 'login', ?, 'system:test', 'system:test')`, idgen.NewString(), tenant, at).Error
			return db.MapError(err)
		})
	}
	nov := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	require.NoError(t, insert(db.WithTenant(ctx, tenantA), tenantA, nov))
	require.NoError(t, insert(db.WithTenant(ctx, tenantB), tenantB, nov))
	err = insert(db.WithTenant(ctx, tenantA), tenantA, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "没有对应分区的行被拒绝")

	// 直接查询分区同样受 RLS 约束。
	var n int
	require.NoError(t, app.InTx(db.WithTenant(ctx, tenantA), func(ctx context.Context) error {
		return scanOne(ctx, app, &n, "SELECT count(*) FROM audit_log_p202611")
	}))
	assert.Equal(t, 1, n)
	require.NoError(t, app.InTx(ctx, func(ctx context.Context) error {
		return scanOne(ctx, app, &n, "SELECT count(*) FROM audit_log_p202611")
	}, db.TenantOptional()))
	assert.Zero(t, n, "无租户事务看不到分区中的数据")

	// 新分区撤销了应用账号的 UPDATE / DELETE / TRUNCATE（只追加，N-3）：直接操作分区被拒。
	for _, stmt := range []string{
		"UPDATE audit_log_p202611 SET action = 'x'",
		"DELETE FROM audit_log_p202611",
		"TRUNCATE audit_log_p202611",
	} {
		err := app.InTx(db.WithTenant(ctx, tenantA), func(ctx context.Context) error {
			return db.MapError(app.Conn(ctx).Exec(stmt).Error)
		})
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), stmt)
	}

	// 7 个月后：保留期 90 天，截止 2027-03-17，上界不晚于截止时间的 4 个旧分区被分离并删除。
	clk.Set(time.Date(2027, 6, 15, 0, 0, 0, 0, time.UTC))
	reports, err = pm.Maintain(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"audit_log_p202611", "audit_log_p202612", "audit_log_p202701", "audit_log_p202702"},
		reports[0].Dropped)
	assert.Equal(t, reports[0].Dropped, archived)
	assert.Equal(t, []string{"audit_log_p202706", "audit_log_p202707", "audit_log_p202708", "audit_log_p202709"},
		reports[0].Created)
	var exists bool
	require.NoError(t, admin.QueryRow(ctx, "SELECT to_regclass('audit_log_p202611') IS NOT NULL").Scan(&exists))
	assert.False(t, exists)
	assert.InDelta(t, 4, gatherCounter(t, reg, "iot_db_partman_dropped_total"), 0)
}

func TestObservability(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	reg := prometheus.NewRegistry()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	app := open(t, config(d.AppDSN, d.Password, nil), db.WithName("app"), db.WithRegisterer(reg),
		db.WithTracerProvider(tp))

	require.NoError(t, app.Checker().Check(ctx))
	require.NoError(t, insertDevice(ctx, app, tenantA, "obs"))
	_, err := countDevices(ctx, app)
	require.NoError(t, err)
	err = app.InTx(ctx, func(ctx context.Context) error {
		return app.Conn(ctx).Exec("UPDATE device SET revision = revision + 1 WHERE name = ?", "obs").Error
	})
	require.NoError(t, err)

	assert.Positive(t, gatherCounter(t, reg, "iot_db_pool_acquires_total"))
	assert.Positive(t, gatherCounter(t, reg, "iot_db_pool_new_conns_total"))
	assert.InDelta(t, 4, gatherCounter(t, reg, "iot_db_pool_max_conns"), 0)
	assert.InDelta(t, 3, gatherCounter(t, reg, "iot_db_tx_total"), 0)

	names := map[string]bool{}
	for _, s := range rec.Ended() {
		names[s.Name()] = true
	}
	for _, want := range []string{"CONNECT", "INSERT", "SELECT", "UPDATE"} {
		assert.True(t, names[want], "缺少 span %s，实际 %v", want, names)
	}

	// 数据库不可用时 Checker 报告 UNAVAILABLE。
	bad := open(t, config("postgres://nobody@127.0.0.1:1/none?sslmode=disable", "", func(c *db.Config) {
		c.ConnectTimeout = time.Second
	}), db.WithName("bad"))
	err = bad.Checker().Check(t.Context())
	require.Error(t, err)
	assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
}

// device 是 GORM 模型示例：显式列名、关闭自动时间（ADR-0029 落地约定第 3 条）。
type device struct {
	ID        uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID  uuid.UUID `gorm:"column:tenant_id"`
	ProductID uuid.UUID `gorm:"column:product_id"`
	Name      string    `gorm:"column:name"`
	Revision  int64     `gorm:"column:revision"`
	CreatedAt time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy string    `gorm:"column:created_by"`
	UpdatedBy string    `gorm:"column:updated_by"`
}

func (device) TableName() string { return "device" }

// 模型写入、ANY(数组参数)、UPDATE … RETURNING 回填、记录不存在的映射，以及 SELECT 显式列名（PG-38）。
func TestGormModelAndArray(t *testing.T) {
	d := setup(t)
	ctx := db.WithTenant(t.Context(), tenantA)
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	app := open(t, config(d.AppDSN, d.Password, nil), db.WithName("app"), db.WithTracerProvider(tp))
	now := time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC)
	tenant, prod := uuid.MustParse(tenantA), uuid.MustParse(product)
	rows := []device{
		{
			ID: uuid.Must(uuid.NewV7()), TenantID: tenant, ProductID: prod, Name: "m-1", CreatedAt: now, UpdatedAt: now,
			CreatedBy: "system:test", UpdatedBy: "system:test",
		},
		{
			ID: uuid.Must(uuid.NewV7()), TenantID: tenant, ProductID: prod, Name: "m-2", CreatedAt: now, UpdatedAt: now,
			CreatedBy: "system:test", UpdatedBy: "system:test",
		},
	}
	cols := []string{"id", "tenant_id", "product_id", "name", "created_at", "updated_at", "created_by", "updated_by"}

	err := app.InTx(ctx, func(ctx context.Context) error {
		res := app.Conn(ctx).Select(cols).Create(&rows)
		require.NoError(t, res.Error)
		assert.Equal(t, int64(2), res.RowsAffected, "一条多值 INSERT")

		var got []device
		require.NoError(t, app.Conn(ctx).Where("id = ANY(?)", db.Array([]uuid.UUID{rows[0].ID, rows[1].ID})).
			Order("name").Find(&got).Error)
		require.Len(t, got, 2)
		assert.Equal(t, int64(1), got[0].Revision, "未写入的列取数据库默认值")
		assert.True(t, got[0].CreatedAt.Equal(now))

		var none []device
		require.NoError(t, app.Conn(ctx).Where("id = ANY(?)", db.Array[uuid.UUID](nil)).Find(&none).Error)
		assert.Empty(t, none, "空数组参数")
		var card *int
		require.NoError(t, scanOne(ctx, app, &card, "SELECT cardinality(?::uuid[])", db.Array[uuid.UUID](nil)))
		require.NotNil(t, card, "空切片编码为空数组 {} 而不是 NULL")
		assert.Zero(t, *card)

		var updated []device
		res = app.Conn(ctx).Model(&updated).Clauses(clause.Returning{Columns: []clause.Column{{Name: "id"}, {Name: "revision"}}}).
			Where("tenant_id = ? AND name IN ?", tenant, []string{"m-1", "m-2"}).
			Updates(map[string]any{"revision": gorm.Expr("revision + 1"), "updated_at": now, "updated_by": "system:test"})
		require.NoError(t, res.Error)
		require.Len(t, updated, 2)
		assert.Equal(t, int64(2), updated[0].Revision)

		var one device
		err := app.Conn(ctx).Where("name = ?", "missing").Take(&one).Error
		assert.Equal(t, errorx.CodeNotFound, errorx.CodeOf(db.MapError(err)))
		return nil
	})
	require.NoError(t, err)

	var texts []string
	for _, s := range rec.Ended() {
		for _, a := range s.Attributes() {
			if a.Key == "db.query.text" {
				texts = append(texts, a.Value.AsString())
			}
		}
	}
	joined := strings.Join(texts, "\n")
	assert.Contains(t, joined, `SELECT "device"."id","device"."tenant_id"`, "QueryFields 显式列出列名")
	assert.NotContains(t, joined, "SELECT *")
}
