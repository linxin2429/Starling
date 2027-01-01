// Package server 装配 OTA 的 gRPC、健康检查和事务消息发布。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/ota/conf"
	"github.com/linxin2429/Starling/services/ota/internal/data/migrations"
	"github.com/linxin2429/Starling/services/ota/internal/data/purge"
	"github.com/linxin2429/Starling/services/ota/internal/service"
)

// Migrate 以专用角色执行 OTA 迁移。
func Migrate(ctx context.Context, path string, args []string) (err error) {
	cfg, err := conf.LoadMigration(path)
	if err != nil {
		return err
	}
	roles := migrations.Roles{App: cfg.Migrate.AppRole, Platform: cfg.Migrate.PlatformRole}
	grants, err := migrations.GoMigrations(roles)
	if err != nil {
		return err
	}
	m, err := db.OpenMigrator(cfg.Migrate.Config, migrations.FS,
		db.WithGoMigrations(grants...), db.WithProduction(cfg.App.IsProd()))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, m.Close()) }()
	if err := m.Run(ctx, args); err != nil {
		return err
	}
	return purge.SyncGrants(ctx, args, cfg.Migrate.Config, cfg.Migrate.AppRole)
}

// Serve 校验配置与基础设施后启动服务。
func Serve(ctx context.Context, path string) error {
	cfg, err := conf.LoadConfig(path)
	if err != nil {
		return err
	}
	a, err := app.New(ctx, cfg.App)
	if err != nil {
		return err
	}
	if _, err = register(ctx, a, &cfg); err != nil {
		return errors.Join(err, a.Close(context.WithoutCancel(ctx)))
	}
	return a.Run(ctx)
}

func openPool(ctx context.Context, a *app.App, cfg db.Config, name string) (*db.DB, error) {
	pool, err := db.Open(ctx, cfg, db.WithName(name), db.WithRegisterer(a.Metrics()), db.WithClock(a.Clock()))
	if err != nil {
		return nil, fmt.Errorf("ota: 连接 %s: %w", name, err)
	}
	a.OnStop(name, func(context.Context) error { pool.Close(); return nil })
	a.Health().Register(pool.Checker())
	return pool, nil
}

func register(ctx context.Context, a *app.App, cfg *conf.Config) (net.Addr, error) {
	pool, err := openPool(ctx, a, cfg.DB, "postgres")
	if err != nil {
		return nil, err
	}
	if _, err = openPool(ctx, a, cfg.DBPlatform, "postgres-platform"); err != nil {
		return nil, err
	}
	conn, err := mq.Connect(ctx, cfg.NATS,
		mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()), mq.WithClock(a.Clock()))
	if err != nil {
		return nil, fmt.Errorf("ota: 连接 NATS: %w", err)
	}
	a.OnStop("nats", conn.Close)
	a.Health().Register(conn.Checker())
	if err = mq.VerifyStreams(ctx, conn.JetStream(), mq.AuditStream(mq.StreamOptions{})); err != nil {
		return nil, fmt.Errorf("ota: 核对 AUDIT 流: %w", err)
	}
	relay, err := newRelay(ctx, a, cfg, pool, conn)
	if err != nil {
		return nil, err
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	gs, err := grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(), Catalog: messages, Domain: conf.Name + ".iot",
	})
	if err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("ota: 监听 gRPC: %w", err)
	}
	a.OnStop("grpc-listener", func(context.Context) error {
		if err := ln.Close(); !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	})
	a.Add(app.ComponentFunc("grpc", func(ctx context.Context) error { return gs.Serve(ctx, ln) }), relay)
	return ln.Addr(), nil
}
