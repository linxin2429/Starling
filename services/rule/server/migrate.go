package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/rule/conf"
	"github.com/linxin2429/Starling/services/rule/internal/data/migrations"
	"github.com/linxin2429/Starling/services/rule/internal/data/purge"
)

// Migrate 仅加载独立作业所需的 PG 直连配置。
func Migrate(ctx context.Context, configFile string, args []string) error {
	cfg, err := conf.LoadMigration(configFile)
	if err != nil {
		return err
	}
	return runMigrate(ctx, &cfg, args, os.Stdout)
}

// RunMigrate 供独立测试及 allinone 使用。迁移完成后在同一调度锁内预建月分区。
func RunMigrate(ctx context.Context, cfg *conf.Config, args []string, out io.Writer) error {
	m := cfg.Migration()
	return runMigrate(ctx, &m, args, out)
}

func runMigrate(ctx context.Context, cfg *conf.Migration, args []string, out io.Writer) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	r := migrations.Roles{App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole, Sink: cfg.Migrate.SinkRole}
	dbConfig := cfg.Migrate.Config
	dbConfig.MaxConns = max(2, dbConfig.MaxConns)
	dbConfig.TxMaxRetries = 0
	pool, err := db.Open(ctx, dbConfig, db.WithName("postgres-migrate"))
	if err != nil {
		return fmt.Errorf("rule: 打开迁移连接: %w", err)
	}
	defer pool.Close()
	// 外层事务只持有调度锁。Goose 使用独立连接，DETACH CONCURRENTLY 也必须在事务外执行。
	return pool.InTx(ctx, func(txCtx context.Context) error {
		lock := pool.Conn(txCtx)
		if err := lock.Exec("SET LOCAL idle_in_transaction_session_timeout='30min'").Error; err != nil {
			return db.MapError(err)
		}
		if err := lock.Exec("SELECT pg_advisory_xact_lock(hashtextextended('iot:rule:migrate',0))").Error; err != nil {
			return db.MapError(err)
		}
		if !slices.Equal(args, []string{"partitions"}) {
			if err := apply(ctx, cfg, r, args, out); err != nil {
				return err
			}
			if len(args) > 0 && args[0] != db.MigrateUp && args[0] != db.MigrateRedo {
				return nil
			}
		}
		return maintain(ctx, r, pool, out)
	}, db.TenantOptional())
}

func apply(ctx context.Context, cfg *conf.Migration, r migrations.Roles, args []string, out io.Writer) (result error) {
	goMigrations, err := migrations.GoMigrations(r)
	if err != nil {
		return err
	}
	m, err := db.OpenMigrator(cfg.Migrate.Config, migrations.FS, db.WithGoMigrations(goMigrations...),
		db.WithOutput(out), db.WithProduction(cfg.IsProd()))
	if err != nil {
		return fmt.Errorf("rule: 打开迁移器: %w", err)
	}
	defer func() { result = errors.Join(result, m.Close()) }()
	if err := m.Run(ctx, args); err != nil {
		return fmt.Errorf("rule: 迁移: %w", err)
	}
	if err := purge.SyncGrants(ctx, args, cfg.Migrate.Config, cfg.Migrate.AppRole); err != nil {
		return err
	}
	return nil
}

func maintain(ctx context.Context, r migrations.Roles, pool *db.DB, out io.Writer) error {
	pm, err := db.NewPartman(pool, migrations.PartitionSpecs(r, pool, clock.Real()))
	if err != nil {
		return fmt.Errorf("rule: 分区配置: %w", err)
	}
	reports, err := pm.Maintain(ctx)
	if err != nil {
		return fmt.Errorf("rule: 分区维护: %w", err)
	}
	for _, row := range reports {
		if _, err = fmt.Fprintf(
			out,
			"partman %s: created=%v dropped=%v future=%d\n",
			row.Table,
			row.Created,
			row.Dropped,
			row.FuturePartitions,
		); err != nil {
			return fmt.Errorf("rule: 输出分区维护结果: %w", err)
		}
	}
	return nil
}
