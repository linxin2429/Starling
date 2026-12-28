//go:build integration

// Package testkit 为规则各组件提供按测试隔离的真实 PG 库及最小权限的运行角色。
package testkit

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/rule/internal/data/migrations"
)

// DB 的各连接池都使用非超级用户。Database 可用于测试服务独立连接的构造。
type DB struct {
	App, Platform, DEK, Migrate *db.DB
	Database                    *testutil.Database
	Roles                       migrations.Roles
}

// Open 创建一次真实容器、数据库和全部表。单测包包含多个分组时可自行复用容器并调用 NewDB。
func Open(t *testing.T) *DB {
	t.Helper()
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	return NewDB(t, pg.NewDatabase(t), "", clock.Real())
}

// NewDB 在测试库内加载正式迁移和分区策略。若提供受限角色，须预先在实例创建它。
func NewDB(t *testing.T, d *testutil.Database, sink string, clk clock.Clock) *DB {
	t.Helper()
	roles := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole(), Sink: sink}
	extra, err := migrations.GoMigrations(roles)
	require.NoError(t, err)
	cfg := db.DefaultMigrateConfig("rule")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	m, err := db.OpenMigrator(cfg, migrations.FS, db.WithGoMigrations(extra...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateUp}))
	pool := func(name, dsn string, platform bool) *db.DB {
		cfg := db.DefaultConfig(name)
		cfg.DSN, cfg.Password, cfg.AllowPlatform = dsn, d.Password, platform
		result, err := db.Open(t.Context(), cfg, db.WithClock(clk))
		require.NoError(t, err)
		t.Cleanup(result.Close)
		return result
	}
	out := &DB{
		App:      pool("rule", d.AppDSN, false),
		Platform: pool("rule-platform", d.PlatformDSN, true),
		DEK: pool(
			"rule-dek",
			d.AppDSN,
			false,
		),
		Migrate:  pool("rule-migrator", d.MigratorDSN, false),
		Database: d,
		Roles:    roles,
	}
	pm, err := db.NewPartman(out.Migrate, migrations.PartitionSpecs(roles, out.Migrate, clk), db.WithPartmanClock(clk))
	require.NoError(t, err)
	reports, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	for _, r := range reports {
		require.GreaterOrEqual(t, r.FuturePartitions, 3)
	}
	return out
}
