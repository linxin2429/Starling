//go:build integration

// Package testutil 是 iam 集成测试的辅助（只在 -tags integration 下编译）：在独立测试库上执行全部迁移与分区维护，
// 打开与生产一致的四类连接池，并提供建租户等数据准备函数。
package testutil

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/db"
	pkgtestutil "github.com/dengxinlin/iot-platform/pkg/testutil"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/migrations"
)

// DB 是迁移完成的测试库及其连接池。
type DB struct {
	// Database 为测试库与三类账号。
	Database *pkgtestutil.Database
	// App 为运行时连接（<库>_app，受 RLS 约束）。
	App *db.DB
	// DEK 为 DEKStore 专用连接池（同一账号）。
	DEK *db.DB
	// Platform 为平台账号连接（AllowPlatform）。
	Platform *db.DB
	// Migrator 为表 owner 连接（partman）。
	Migrator *db.DB
	// Roles 为迁移使用的角色名。
	Roles migrations.Roles
}

// Config 返回指定账号的连接配置。
func Config(dsn, password string, mutate func(*db.Config)) db.Config {
	c := db.DefaultConfig("iam-it")
	c.DSN, c.Password, c.MaxConns = dsn, password, 8
	c.StatementTimeout, c.LockTimeout, c.IdleInTxTimeout = 30*time.Second, 10*time.Second, time.Minute
	if mutate != nil {
		mutate(&c)
	}
	return c
}

// NewDB 创建独立测试库，执行全部迁移（含 Go 迁移）与一次分区维护，返回连接池（测试结束时关闭）。
func NewDB(t *testing.T, pg *pkgtestutil.Postgres, clk clock.Clock) *DB {
	t.Helper()
	ctx := context.Background()
	d := pg.NewDatabase(t)
	roles := migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()}
	gm, err := migrations.GoMigrations(roles)
	if err != nil {
		t.Fatal(err)
	}
	m, err := db.OpenMigrator(Config(d.MigratorDSN, d.Password, nil), migrations.FS, db.WithGoMigrations(gm...),
		db.WithOutput(io.Discard))
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Run(ctx, []string{db.MigrateUp}); err != nil {
		t.Fatalf("迁移失败: %v", err)
	}
	_ = m.Close()
	out := &DB{Database: d, Roles: roles}
	open := func(name string, cfg db.Config) *db.DB {
		pool, err := db.Open(ctx, cfg, db.WithName(name), db.WithClock(clk))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		return pool
	}
	out.App = open("app", Config(d.AppDSN, d.Password, nil))
	out.DEK = open("dek", Config(d.AppDSN, d.Password, func(c *db.Config) { c.MaxConns = 4 }))
	out.Platform = open("platform", Config(d.PlatformDSN, d.Password, func(c *db.Config) { c.AllowPlatform = true }))
	out.Migrator = open("migrator", Config(d.MigratorDSN, d.Password, nil))
	pm, err := db.NewPartman(out.Migrator, data.PartitionSpecs(roles.App, 365*24*time.Hour, 180*24*time.Hour),
		db.WithPartmanClock(clk))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pm.Maintain(ctx); err != nil {
		t.Fatalf("分区维护失败: %v", err)
	}
	return out
}

// TenantSpec 是测试租户。
type TenantSpec struct {
	ID             uuid.UUID
	Code           string
	Plan           string
	Platform       bool
	CatalogVersion int
	State          string
}

// CreateTenant 直接写入租户行与租户设置（绕过业务用例，用于数据层测试的准备）。
func (d *DB) CreateTenant(t *testing.T, s TenantSpec) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	if s.ID == uuid.Nil {
		s.ID = uuid.Must(uuid.NewV7())
	}
	if s.Code == "" {
		s.Code = "t" + s.ID.String()[24:]
	}
	if s.Plan == "" {
		s.Plan = "basic"
	}
	if s.State == "" {
		s.State = "active"
	}
	err := d.App.Conn(ctx).Exec(`INSERT INTO tenant (id, code, display_name, state, plan_code, storage_tier,
is_platform, created_by, updated_by) VALUES (?, ?, ?, ?, ?, 'd30', ?, 'system:test', 'system:test')`,
		s.ID, s.Code, s.Code, s.State, s.Plan, s.Platform).Error
	if err != nil {
		t.Fatalf("写入租户: %v", err)
	}
	err = d.App.InTx(db.WithTenant(ctx, s.ID.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec(`INSERT INTO tenant_setting (id, tenant_id, catalog_version, created_by, updated_by)
VALUES (?, ?, ?, 'system:test', 'system:test')`, uuid.Must(uuid.NewV7()), s.ID, s.CatalogVersion).Error
	})
	if err != nil {
		t.Fatalf("写入租户设置: %v", err)
	}
	return s.ID
}
