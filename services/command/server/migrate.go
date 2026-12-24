package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/command/conf"
	"github.com/linxin2429/Starling/services/command/internal/data/migrations"
)

// Migrate 执行数据库迁移（cli.Spec.Migrate）：goose（SQL 迁移 + 角色名参数化的 Go 迁移），up 类子命令成功后
// 再执行一次分区维护（预建当前月与未来 3 个月的分区，设计第 8.2 节）。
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

func runMigrate(ctx context.Context, cfg *conf.Migration, args []string, out io.Writer) (result error) {
	roles := migrations.Roles{App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole}
	goMigrations, err := migrations.GoMigrations(roles)
	if err != nil {
		return err
	}
	m, err := db.OpenMigrator(cfg.Migrate.Config, migrations.FS, db.WithGoMigrations(goMigrations...),
		db.WithOutput(out), db.WithProduction(cfg.IsProd()))
	if err != nil {
		return fmt.Errorf("command: 创建迁移器: %w", err)
	}
	defer func() {
		if err := m.Close(); err != nil {
			result = errors.Join(result, fmt.Errorf("command: 关闭迁移器: %w", err))
		}
	}()
	if err := m.Run(ctx, args); err != nil {
		return fmt.Errorf("command: 迁移: %w", err)
	}
	if len(args) != 0 && !slices.Contains([]string{db.MigrateUp, db.MigrateUpTo, db.MigrateRedo}, args[0]) {
		return nil
	}
	pool, err := db.Open(ctx, cfg.Migrate.Config, db.WithName("postgres-migrate"))
	if err != nil {
		return fmt.Errorf("command: 连接数据库执行分区维护: %w", err)
	}
	defer pool.Close()
	specs := migrations.PartitionSpecs(cfg.Migrate.AppRole, cfg.Retention)
	pm, err := db.NewPartman(pool, specs)
	if err != nil {
		return err
	}
	reports, err := pm.Maintain(ctx)
	if err != nil {
		return fmt.Errorf("command: 分区维护: %w", err)
	}
	for _, r := range reports {
		if _, err = fmt.Fprintf(out, "partman %s: created=%v dropped=%v future=%d\n", r.Table, r.Created, r.Dropped,
			r.FuturePartitions); err != nil {
			return fmt.Errorf("command: 输出分区维护结果: %w", err)
		}
	}
	return nil
}
