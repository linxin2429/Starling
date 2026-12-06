//go:build integration

package dekstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

const migrationVersion = 20261206010100

var pg *testutil.Postgres

// TestMain 为整个包启动一次 PostgreSQL 容器，每个测试使用独立的 database 与账号（TEST-26）。
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	var err error
	pg, err = testutil.StartPostgres(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	if err := pg.Terminate(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

// env 是一个执行过 tenant_data_key 迁移的独立测试库。
type env struct {
	d        *testutil.Database
	app      *db.DB // <库>_app：DEK 专用的租户连接池
	platform *db.DB // <库>_platform + AllowPlatform
	admin    *pgx.Conn
	clk      *clock.Fake
	store    *dekstore.Store
}

func newMigrator(t *testing.T, d *testutil.Database) *db.Migrator {
	t.Helper()
	mig, err := dekstore.Migration(migrationVersion, dekstore.Roles{Platform: d.PlatformRole()})
	require.NoError(t, err)
	cfg := db.DefaultMigrateConfig("it")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	m, err := db.OpenMigrator(cfg, fstest.MapFS{}, db.WithOutput(&bytes.Buffer{}), db.WithGoMigrations(mig))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func open(t *testing.T, dsn, password string, platform bool) *db.DB {
	t.Helper()
	cfg := db.DefaultConfig("it")
	cfg.DSN, cfg.Password, cfg.MaxConns, cfg.AllowPlatform = dsn, password, 4, platform
	pool, err := db.Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func setup(t *testing.T) *env {
	t.Helper()
	d := pg.NewDatabase(t)
	require.NoError(t, newMigrator(t, d).Run(t.Context(), []string{"up"}))
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	e := &env{
		d: d, app: open(t, d.AppDSN, d.Password, false), platform: open(t, d.PlatformDSN, d.Password, true),
		admin: admin, clk: clock.NewFake(time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)),
	}
	e.store, err = dekstore.New("product", e.app, e.platform, e.clk, idgen.V7{})
	require.NoError(t, err)
	return e
}

func dek(tenant string, version, kek uint32) *crypto.WrappedDEK {
	return &crypto.WrappedDEK{TenantID: tenant, Version: version, Wrapped: []byte{byte(version), byte(kek)}, KEKVersion: kek}
}

func TestMigrationSchema(t *testing.T) {
	e := setup(t)
	ctx := t.Context()

	// 注释完整性（PG-19）。
	var missing int
	require.NoError(t, e.admin.QueryRow(ctx, `SELECT count(*) FROM pg_class c
JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE c.relname = 'tenant_data_key'
  AND (col_description(c.oid, a.attnum) IS NULL OR obj_description(c.oid, 'pg_class') IS NULL)`).Scan(&missing))
	assert.Zero(t, missing)

	// ENABLE + FORCE ROW LEVEL SECURITY 与两条策略，平台策略只对平台账号。
	var rls, force bool
	require.NoError(t, e.admin.QueryRow(ctx,
		"SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = 'tenant_data_key'").Scan(&rls, &force))
	assert.True(t, rls)
	assert.True(t, force)
	rows, err := e.admin.Query(ctx,
		"SELECT policyname, array_to_string(roles, ',') FROM pg_policies WHERE tablename = 'tenant_data_key' ORDER BY policyname")
	require.NoError(t, err)
	policies := map[string]string{}
	for rows.Next() {
		var name, roles string
		require.NoError(t, rows.Scan(&name, &roles))
		policies[name] = roles
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, map[string]string{
		"rls_tenant_data_key_platform": e.d.PlatformRole(),
		"rls_tenant_data_key_tenant":   "public",
	}, policies)

	// 平台账号只有 SELECT（ListStale）：平台策略对全部命令放行，能否跨租户改写 DEK 只取决于这里的授权。
	for priv, want := range map[string]bool{
		"SELECT": true, "INSERT": false, "UPDATE": false, "DELETE": false, "TRUNCATE": false,
	} {
		var granted bool
		require.NoError(t, e.admin.QueryRow(ctx, "SELECT has_table_privilege($1, 'tenant_data_key', $2)",
			e.d.PlatformRole(), priv).Scan(&granted))
		assert.Equal(t, want, granted, priv)
	}

	// Down 删除表（本地与测试环境）。
	require.NoError(t, newMigrator(t, e.d).Run(ctx, []string{"down"}))
	var exists bool
	require.NoError(t, e.admin.QueryRow(ctx, "SELECT to_regclass('tenant_data_key') IS NOT NULL").Scan(&exists))
	assert.False(t, exists)
}

func TestStoreLifecycleAndSentinels(t *testing.T) {
	e := setup(t)
	ctx := t.Context()
	a := idgen.NewString()

	_, err := e.store.Current(ctx, a)
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)
	require.NoError(t, e.store.Create(ctx, dek(a, 1, 1)))
	require.ErrorIs(t, e.store.Create(ctx, dek(a, 1, 1)), crypto.ErrDEKExists)
	require.NoError(t, e.store.Create(ctx, dek(a, 2, 1)))

	cur, err := e.store.Current(ctx, a)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), cur.Version)
	assert.Equal(t, []byte{2, 1}, cur.Wrapped)
	assert.Equal(t, e.clk.Now(), cur.CreatedAt)
	got, err := e.store.Get(ctx, a, 1)
	require.NoError(t, err)
	assert.Equal(t, a, got.TenantID)
	_, err = e.store.Get(ctx, a, 9)
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)

	e.clk.Advance(time.Minute)
	require.NoError(t, e.store.UpdateWrapped(ctx, a, 1, []byte{7}, 2))
	require.ErrorIs(t, e.store.UpdateWrapped(ctx, a, 9, []byte{7}, 2), crypto.ErrDEKNotFound)
	got, err = e.store.Get(ctx, a, 1)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), got.KEKVersion)
	assert.Equal(t, []byte{7}, got.Wrapped)

	var createdBy, updatedBy string
	var updatedAt time.Time
	require.NoError(t, e.admin.QueryRow(ctx,
		"SELECT created_by, updated_by, updated_at FROM tenant_data_key WHERE tenant_id = $1 AND version = 1", a).
		Scan(&createdBy, &updatedBy, &updatedAt))
	assert.Equal(t, "system:product", createdBy)
	assert.Equal(t, "system:product", updatedBy)
	assert.True(t, e.clk.Now().Equal(updatedAt))

	// 违反 CHECK 约束的版本：驱动错误映射后返回，不是哨兵错误。
	err = e.store.Create(ctx, dek(a, 3, 0))
	require.Error(t, err)
	assert.NotErrorIs(t, err, crypto.ErrDEKExists)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestStoreRLS(t *testing.T) {
	e := setup(t)
	ctx := t.Context()
	a, b := idgen.NewString(), idgen.NewString()
	require.NoError(t, e.store.Create(ctx, dek(a, 1, 1)))

	// 租户隔离：B 看不到 A 的 DEK，B 可以有自己的版本 1。
	_, err := e.store.Current(ctx, b)
	require.ErrorIs(t, err, crypto.ErrDEKNotFound)
	require.ErrorIs(t, e.store.UpdateWrapped(ctx, b, 1, []byte{9}, 2), crypto.ErrDEKNotFound)
	require.NoError(t, e.store.Create(ctx, dek(b, 1, 1)))

	count := func(pool *db.DB, ctx context.Context, opts ...db.TxOption) (int, error) {
		var n int
		err := pool.InTx(ctx, func(ctx context.Context) error {
			return pool.Conn(ctx).Raw("SELECT count(*) FROM tenant_data_key").Row().Scan(&n)
		}, opts...)
		return n, err
	}

	// 不带 tenant_id 条件也只能看到本租户的行（RLS 兜底，TEST-49）。
	n, err := count(e.app, db.WithTenant(ctx, a), db.ReadOnly())
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// 应用账号写入其他租户的行被 WITH CHECK 拒绝。
	err = e.app.InTx(db.WithTenant(ctx, b), func(ctx context.Context) error {
		return db.MapError(e.app.Conn(ctx).Exec(`INSERT INTO tenant_data_key
(id, tenant_id, version, wrapped, kek_version, created_by, updated_by) VALUES (?, ?, 5, '\x01', 1, 'x', 'x')`,
			idgen.NewString(), a).Error)
	})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "违反行级安全策略（42501）")

	// 平台策略只对平台账号生效：应用账号即使自行打开 app.bypass_rls 也只能看到本租户的行。
	err = e.app.InTx(db.WithTenant(ctx, a), func(ctx context.Context) error {
		if err := e.app.Conn(ctx).Exec("SELECT set_config('app.bypass_rls', 'on', true)").Error; err != nil {
			return err
		}
		return e.app.Conn(ctx).Raw("SELECT count(*) FROM tenant_data_key").Row().Scan(&n)
	})
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// 平台账号：只有 AsPlatform（app.bypass_rls = on）时才能跨租户读取，租户上下文下只看到本租户。
	n, err = count(e.platform, db.AsPlatform(ctx), db.ReadOnly())
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	n, err = count(e.platform, db.WithTenant(ctx, b), db.ReadOnly())
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// 平台账号没有写权限：AsPlatform 下跨租户改写 DEK 被拒绝（42501）。
	err = e.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return db.MapError(e.platform.Conn(ctx).Exec("UPDATE tenant_data_key SET kek_version = 9").Error)
	})
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))

	// 未设置租户（fail closed，PG-29）：InTx 返回 ErrTenantRequired，连接池直连由 RLS 报错。
	_, err = count(e.app, ctx, db.ReadOnly())
	assert.True(t, db.IsTenantRequired(err), err)
	require.Error(t, e.app.Conn(ctx).Exec("SELECT count(*) FROM tenant_data_key").Error, "未设置租户时语句报错")

	// ListStale 经平台池跨租户列出，按租户与版本排序。
	stale, err := e.store.ListStale(ctx, 2, 10)
	require.NoError(t, err)
	require.Len(t, stale, 2)
	assert.ElementsMatch(t, []string{a, b}, []string{stale[0].TenantID, stale[1].TenantID})
	assert.Less(t, stale[0].TenantID, stale[1].TenantID)
	stale, err = e.store.ListStale(ctx, 1, 10)
	require.NoError(t, err)
	assert.Empty(t, stale)

	noPlatform, err := dekstore.New("product", e.app, nil, e.clk, idgen.V7{})
	require.NoError(t, err)
	_, err = noPlatform.ListStale(ctx, 2, 10)
	require.ErrorIs(t, err, dekstore.ErrNoPlatformPool)
}

func TestStoreWithEnvelope(t *testing.T) {
	e := setup(t)
	ctx := t.Context()
	tenant := idgen.NewString()
	k1 := crypto.GenerateKey()
	ring1, err := crypto.NewKeyring(1, map[uint32][]byte{1: k1})
	require.NoError(t, err)
	env1, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring1), e.store, e.clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	aad := crypto.AAD{TenantID: tenant, Table: "product", Column: "secret", RowID: idgen.NewString()}

	// 业务事务（另一个连接池）回滚后，DEK 仍在：Store 只在自己的连接池上开短事务。
	business := open(t, e.d.AppDSN, e.d.Password, false)
	err = business.InTx(db.WithTenant(ctx, tenant), func(ctx context.Context) error {
		if _, _, err := env1.Encrypt(ctx, aad, []byte("s1")); err != nil {
			return err
		}
		return errors.New("业务失败，回滚")
	})
	require.Error(t, err)
	_, err = e.store.Current(ctx, tenant)
	require.NoError(t, err, "DEK 不随业务事务回滚")

	cipher, _, err := env1.Encrypt(ctx, aad, []byte("s2"))
	require.NoError(t, err)

	// KEK 轮换：新的 Envelope（主版本 2）重新包装全部 DEK，之后仍能解密。
	ring2, err := crypto.NewKeyring(2, map[uint32][]byte{1: k1, 2: crypto.GenerateKey()})
	require.NoError(t, err)
	env2, err := crypto.NewEnvelope(crypto.NewLocalKMS(ring2), e.store, e.clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	n, err := env2.RewrapDEKs(ctx, 10)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	cur, err := e.store.Current(ctx, tenant)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), cur.KEKVersion)
	plain, err := env2.Decrypt(ctx, aad, cipher)
	require.NoError(t, err)
	assert.Equal(t, []byte("s2"), plain)
}
