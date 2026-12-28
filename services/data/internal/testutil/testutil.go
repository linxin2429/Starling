//go:build integration

// Package testutil 是 data 集成测试的辅助（只在 -tags integration 下编译）：在独立测试库上执行全部迁移并打开与生产一致的连接池。
package testutil

import (
	"context"
	"io"
	"net/url"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/data/migrations"
)

// DB 是迁移完成的测试库及其连接池。
type DB struct {
	// Database 为测试库与三类账号。
	Database *pkgtestutil.Database
	// App 为运行时连接（<库>_app，受 RLS 约束）。
	App *db.DB
	// Writer 是独立写入账号，只能访问进度表和授权业务列。
	Writer *db.DB
	// Platform 为平台账号连接（AllowPlatform）。
	Platform *db.DB
	// Migrator 为表 owner 连接（不受 RLS 约束，用于准备与核对数据）。
	Migrator *db.DB
	// Roles 为迁移使用的角色名。
	Roles migrations.Roles
}

// Config 返回指定账号的连接配置。
func Config(dsn, password string, mutate func(*db.Config)) db.Config {
	c := db.DefaultConfig("data-it")
	c.DSN, c.Password, c.MaxConns = dsn, password, 8
	c.StatementTimeout, c.LockTimeout, c.IdleInTxTimeout = 30*time.Second, 10*time.Second, time.Minute
	if mutate != nil {
		mutate(&c)
	}
	return c
}

// Migrate 在测试库上执行全部迁移（含 Go 迁移）。
func Migrate(t *testing.T, d *pkgtestutil.Database) migrations.Roles {
	t.Helper()
	roles := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole(), Writer: d.Name + "_writer"}
	gm, err := migrations.GoMigrations(roles)
	if err != nil {
		t.Fatal(err)
	}
	m, err := db.OpenMigrator(Config(d.MigratorDSN, d.Password, nil), migrations.FS, db.WithGoMigrations(gm...),
		db.WithOutput(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			t.Errorf("关闭迁移器: %v", err)
		}
	}()
	if err := m.Run(context.Background(), []string{db.MigrateUp}); err != nil {
		t.Fatalf("迁移失败: %v", err)
	}
	return roles
}

// NewDB 创建独立测试库，执行全部迁移，返回连接池（测试结束时关闭）。
func NewDB(t *testing.T, pg *pkgtestutil.Postgres, clk clock.Clock) *DB {
	t.Helper()
	d := pg.NewDatabase(t)
	writerDSN := createWriter(t, pg, d)
	out := &DB{Database: d, Roles: Migrate(t, d)}
	open := func(name string, cfg db.Config) *db.DB {
		pool, err := db.Open(context.Background(), cfg, db.WithName(name), db.WithClock(clk))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	out.Writer = open("writer", Config(writerDSN, d.Password, nil))
	out.App = open("app", Config(d.AppDSN, d.Password, nil))
	out.Platform = open("platform", Config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true }))
	out.Migrator = open("migrator", Config(d.MigratorDSN, d.Password, nil))
	return out
}

// createWriter 模拟生产的独立登录，口令为测试库已生成的随机十六进制值。
func createWriter(t *testing.T, pg *pkgtestutil.Postgres, d *pkgtestutil.Database) string {
	t.Helper()
	dsn := pg.AdminDSNFor(t, d.Name)
	admin, err := pgx.Connect(t.Context(), dsn)
	require.NoError(t, err)
	defer func() { require.NoError(t, admin.Close(t.Context())) }()
	name := d.Name + "_writer"
	role := pgx.Identifier{name}.Sanitize()
	_, err = admin.Exec(t.Context(), "CREATE ROLE "+role+" LOGIN NOBYPASSRLS PASSWORD '"+d.Password+"'")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// 恢复演练可能终止测试库的全部连接。清理时从管理地址重新建连。
		cleanup, err := pgx.Connect(ctx, dsn)
		require.NoError(t, err)
		defer func() { require.NoError(t, cleanup.Close(ctx)) }()
		if _, err := cleanup.Exec(ctx, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Errorf("清理独立写账号: %v", err)
		}
	})
	_, err = admin.Exec(t.Context(), "GRANT USAGE ON SCHEMA public TO "+role)
	require.NoError(t, err)
	u, err := url.Parse(d.AppDSN)
	require.NoError(t, err)
	u.User = url.User(name)
	return u.String()
}
