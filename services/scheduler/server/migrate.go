package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/data/migrations"
)

// Migrate 执行数据库迁移（cli.Spec.Migrate）：goose（SQL 迁移 + 角色名参数化的 Go 迁移）。
func Migrate(ctx context.Context, configFile string, args []string) error {
	cfg, err := conf.LoadMigration(configFile)
	if err != nil {
		return err
	}
	return RunMigrate(ctx, &cfg, args, os.Stdout)
}

// RunMigrate 按已加载的配置执行迁移，输出写到 out。
func RunMigrate(ctx context.Context, cfg *conf.Migration, args []string, out io.Writer) error {
	roles := migrations.Roles{
		App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole,
	}
	goMigrations, err := migrations.GoMigrations(roles)
	if err != nil {
		return err
	}
	m, err := db.OpenMigrator(cfg.Migrate.Config, migrations.FS, db.WithGoMigrations(goMigrations...),
		db.WithOutput(out), db.WithProduction(cfg.IsProd()))
	if err != nil {
		return fmt.Errorf("scheduler: 创建迁移器: %w", err)
	}
	if err := errors.Join(m.Run(ctx, args), m.Close()); err != nil {
		return fmt.Errorf("scheduler: 迁移: %w", err)
	}
	return nil
}
