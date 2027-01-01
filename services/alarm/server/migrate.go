package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/alarm/conf"
	"github.com/linxin2429/Starling/services/alarm/internal/data/migrations"
	"github.com/linxin2429/Starling/services/alarm/internal/data/purge"
)

// Migrate 执行 goose 迁移或单独维护告警处置流水的月分区。
func Migrate(ctx context.Context, configFile string, args []string) error {
	cfg, err := conf.LoadMigration(configFile)
	if err != nil {
		return err
	}
	return RunMigrate(ctx, &cfg, args, os.Stdout)
}

// RunMigrate 按已加载的配置执行迁移，输出写到 out。
func RunMigrate(ctx context.Context, cfg *conf.Migration, args []string, out io.Writer) error {
	roles := migrations.Roles{App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole}
	goMigrations, err := migrations.GoMigrations(roles)
	if err != nil {
		return err
	}
	// 迁移直连主库。部署互斥锁独占一个连接，DETACH CONCURRENTLY 使用另一个非事务连接。
	poolConfig := cfg.Migrate.Config
	poolConfig.MaxConns = max(2, poolConfig.MaxConns)
	pool, err := db.Open(ctx, poolConfig, db.WithName("postgres-migrate"))
	if err != nil {
		return fmt.Errorf("alarm: 连接迁移库: %w", err)
	}
	defer pool.Close()
	return withDeploymentLock(ctx, pool, func() error {
		if !slices.Equal(args, []string{"partitions"}) {
			m, err := db.OpenMigrator(cfg.Migrate.Config, migrations.FS, db.WithGoMigrations(goMigrations...),
				db.WithOutput(out), db.WithProduction(cfg.IsProd()))
			if err != nil {
				return fmt.Errorf("alarm: 创建迁移器: %w", err)
			}
			if err := errors.Join(m.Run(ctx, args), m.Close()); err != nil {
				return fmt.Errorf("alarm: 迁移: %w", err)
			}
			if err := purge.SyncGrants(ctx, args, cfg.Migrate.Config, cfg.Migrate.AppRole); err != nil {
				return err
			}
			enabled, err := needsMaintenance(ctx, pool, args)
			if err != nil || !enabled {
				return err
			}
		}
		return maintainPartitions(ctx, pool, roles, out, time.Duration(cfg.Retention.Records)*24*time.Hour)
	})
}

func maintainPartitions(ctx context.Context, pool *db.DB, roles migrations.Roles,
	out io.Writer, retention time.Duration,
) error {
	pm, err := db.NewPartman(pool, migrations.PartitionSpecs(roles, retention, pool))
	if err != nil {
		return err
	}
	reports, err := pm.Maintain(ctx)
	if err != nil {
		return fmt.Errorf("alarm: 维护分区: %w", err)
	}
	for _, r := range reports {
		if _, err := fmt.Fprintf(out, "partman %s: created=%v dropped=%v future=%d\n", r.Table,
			r.Created, r.Dropped, r.FuturePartitions); err != nil {
			return fmt.Errorf("alarm: 输出分区维护结果: %w", err)
		}
	}
	return nil
}

func needsMaintenance(ctx context.Context, pool *db.DB, args []string) (bool, error) {
	// 本地只重做共享组件时，流水父表可能尚未创建。
	if slices.Equal(args, []string{db.MigrateRedo}) {
		var ready bool
		err := pool.Gorm().WithContext(ctx).Raw("SELECT to_regclass('alarm_record') IS NOT NULL").Scan(&ready).Error
		return ready, db.MapError(err)
	}
	if len(args) == 2 {
		pair := [2]string(args)
		if pair[0] != db.MigrateUpTo {
			return false, nil
		}
		version, err := strconv.ParseInt(pair[1], 10, 64)
		return version >= 20261227131500, err
	}
	return slices.Equal(args, []string{db.MigrateUp}), nil
}

// goose 的会话锁只覆盖其自身命令，额外的直连会话锁覆盖随后的维护和独立 partitions 作业。
func withDeploymentLock(ctx context.Context, pool *db.DB, run func() error) error {
	return pool.Gorm().WithContext(ctx).Connection(func(conn *gorm.DB) error {
		var acquired bool
		if err := conn.Raw("SELECT pg_try_advisory_lock(20261227131700)").Scan(&acquired).Error; err != nil {
			return fmt.Errorf("alarm: 申请部署锁: %w", err)
		}
		if !acquired {
			return errors.New("alarm: 已有迁移或分区维护在执行")
		}
		result := run()
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		err := conn.WithContext(release).Exec("SELECT pg_advisory_unlock(20261227131700)").Error
		return errors.Join(result, err)
	})
}
