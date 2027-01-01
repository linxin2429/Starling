package server

import (
	"context"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
	"github.com/linxin2429/Starling/services/iam/internal/data/purge"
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

func runMigrate(ctx context.Context, cfg *conf.Migration, args []string, out io.Writer) error {
	roles := migrations.Roles{App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole}
	goMigrations, err := migrations.GoMigrations(roles)
	if err != nil {
		return err
	}
	m, err := db.OpenMigrator(cfg.Migrate.Config, migrations.FS, db.WithGoMigrations(goMigrations...),
		db.WithOutput(out), db.WithProduction(cfg.IsProd()))
	if err != nil {
		return fmt.Errorf("iam: 创建迁移器: %w", err)
	}
	defer func() { _ = m.Close() }() // 关闭失败不影响迁移结果
	if err := m.Run(ctx, args); err != nil {
		return fmt.Errorf("iam: 迁移: %w", err)
	}
	if err := purge.SyncGrants(ctx, args, cfg.Migrate.Config, cfg.Migrate.AppRole); err != nil {
		return err
	}
	if len(args) == 0 || !slices.Contains([]string{db.MigrateUp, db.MigrateUpTo, db.MigrateRedo}, args[0]) {
		return nil
	}
	pool, err := db.Open(ctx, cfg.Migrate.Config, db.WithName("postgres-migrate"))
	if err != nil {
		return fmt.Errorf("iam: 连接数据库执行分区维护: %w", err)
	}
	defer pool.Close()
	// 迁移账号没有归档能力，迁移命令只预建分区，不分离或清除过期数据。
	specs := data.PartitionSpecs(roles, 0, 0)
	if args[0] == db.MigrateUpTo || args[0] == db.MigrateRedo {
		// 指定或重做较早版本时只维护已创建的分区表。
		var tables []string
		if err := pool.Conn(ctx).Raw(`SELECT relname FROM pg_catalog.pg_class
 WHERE relnamespace='public'::regnamespace AND relkind='p'`).Scan(&tables).Error; err != nil {
			return fmt.Errorf("iam: 读取分区父表: %w", err)
		}
		specs = slices.DeleteFunc(specs, func(s db.PartitionSpec) bool { return !slices.Contains(tables, s.Table) })
		if len(specs) == 0 {
			return nil
		}
	}
	pm, err := db.NewPartman(pool, specs)
	if err != nil {
		return err
	}
	reports, err := pm.Maintain(ctx)
	if err != nil {
		return fmt.Errorf("iam: 分区维护: %w", err)
	}
	for _, r := range reports {
		_, _ = fmt.Fprintf(out, "partman %s: created=%v dropped=%v future=%d\n", r.Table, r.Created, r.Dropped,
			r.FuturePartitions)
	}
	return nil
}
