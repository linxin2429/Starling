package server

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/services/product/internal/data/migrations"
	"github.com/linxin2429/Starling/services/product/internal/data/purge"
)

// Migrate 执行数据库迁移（cli.Spec.Migrate）：goose（SQL 迁移 + 角色名参数化的 Go 迁移）。
func Migrate(ctx context.Context, configFile string, args []string) error {
	cfg, err := conf.LoadMigration(configFile)
	if err != nil {
		return err
	}
	return runMigrate(ctx, &cfg, args, os.Stdout)
}

// RunMigrate 按已加载的配置执行迁移，输出写到 out。
func RunMigrate(ctx context.Context, cfg *conf.Config, args []string, out io.Writer) error {
	m := cfg.Migration()
	return runMigrate(ctx, &m, args, out)
}

func runMigrate(ctx context.Context, cfg *conf.Migration, args []string, out io.Writer) error {
	roles := migrations.Roles{App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole}
	goMigrations, err := migrations.GoMigrations(roles)
	if err != nil {
		return err
	}
	m, err := db.OpenMigrator(cfg.Migrate.Config, migrations.FS, db.WithGoMigrations(goMigrations...),
		db.WithOutput(out), db.WithProduction(cfg.IsProd()))
	if err != nil {
		return fmt.Errorf("product: 创建迁移器: %w", err)
	}
	defer func() { _ = m.Close() }() // 关闭失败不影响迁移结果
	if err := m.Run(ctx, args); err != nil {
		return fmt.Errorf("product: 迁移: %w", err)
	}
	if err := purge.SyncGrants(ctx, args, cfg.Migrate.Config, cfg.Migrate.AppRole); err != nil {
		return err
	}
	return nil
}
