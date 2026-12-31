package server

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
)

// partmanInterval 是分区维护周期。
const partmanInterval = time.Hour

// components 汇总 T1 自有的后台组件：outbox relay（leader outbox.iam）、权限变更广播订阅、partman（leader partman.iam）、
// 平台目录同步（leader catalog.iam）。各子领域的组件由钩子返回，在 Register 中一并加入。
func components(w *wireCtx) ([]app.Component, error) {
	ctx, a, cfg, in := w.ctx, w.app, w.cfg, w.infra
	outboxElector, err := in.elector(ctx, a, cfg.Leader, "outbox."+data.ServiceName)
	if err != nil {
		return nil, err
	}
	pub := mq.NewPublisher(in.nats, mq.PublisherOptions{Service: data.ServiceName})
	relay, err := outbox.NewRelay(in.db.Gorm(), pub, outboxElector, data.ServiceName, cfg.Outbox,
		outbox.WithClock(a.Clock()), outbox.WithLogger(a.Logger()), outbox.WithMetrics(in.nats.Metrics()))
	if err != nil {
		return nil, err
	}

	broadcast, err := iamclient.NewBroadcast(in.nats, a.Logger(), []iamclient.Handler{
		iamclient.NewPermissionHandler(w.authorizer, nil, cfg.Broadcast.MaxVersionJump),
	}, iamclient.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, err
	}

	partman, err := newPartman(w)
	if err != nil {
		return nil, err
	}
	partmanElector, err := in.elector(ctx, a, cfg.Leader, "partman."+data.ServiceName)
	if err != nil {
		return nil, err
	}
	maintainer, err := db.NewMaintainer(partman, partmanInterval, a.Logger())
	if err != nil {
		return nil, err
	}

	catalogElector, err := in.elector(ctx, a, cfg.Leader, "catalog."+data.ServiceName)
	if err != nil {
		return nil, err
	}
	sampleElector, err := in.elector(ctx, a, cfg.Leader, "security-sample."+data.ServiceName)
	if err != nil {
		return nil, err
	}
	sampleComponent, err := securitySampleComponent(w, sampleElector)
	if err != nil {
		return nil, err
	}
	return []app.Component{
		sampleComponent,
		relay,
		broadcast,
		leaderScoped("partman", partmanElector, maintainer.Run),
		catalogSyncComponent(w, catalogElector),
	}, nil
}

// newPartman 创建分区维护器（迁移账号连接，PartitionSpec 撤销应用账号对新分区的 UPDATE / DELETE / TRUNCATE）。
func newPartman(w *wireCtx) (*db.Partman, error) {
	roles := migrations.Roles{App: w.cfg.Migrate.AppRole, Platform: w.cfg.Migrate.PlatformRole}
	pm, err := db.NewPartman(w.infra.dbMigrate, data.PartitionSpecs(roles, w.cfg.Audit.Retention,
		w.cfg.LoginLog.Retention))
	if err != nil {
		return nil, err
	}
	if err := pm.Register(w.app.Metrics()); err != nil {
		return nil, err
	}
	return pm, nil
}

// leaderScoped 返回只在当选期间运行 run 的组件：当选后立即执行（例如 partman 当选即维护一次，不等下个周期），
// 失去 leadership 时 run 的 ctx 取消，之后重新竞选。
func leaderScoped(name string, e *leader.Elector, run func(ctx context.Context) error) app.Component {
	return app.ComponentFunc(name, func(ctx context.Context) error {
		return e.Run(ctx, run)
	})
}

// catalogSyncComponent 返回平台目录同步组件：当选 leader 后立即同步一次，之后每 catalog.sync_interval 同步一次；
// 每轮一个 span iam.CatalogSync。
func catalogSyncComponent(w *wireCtx, e *leader.Elector) app.Component {
	syncer, clk, logger, interval := w.catalogSync, w.app.Clock(), w.app.Logger(), w.cfg.Catalog.SyncInterval
	tr := w.tracing
	return app.ComponentFunc("catalog-sync", func(ctx context.Context) error {
		return e.Run(ctx, func(ctx context.Context) error {
			for {
				jobCtx, end := tr.startJob(ctx, "CatalogSync")
				failed, err := syncer.SyncAll(jobCtx)
				end(err)
				if err != nil && ctx.Err() == nil {
					logger.WarnContext(ctx, "平台目录同步部分失败", "failed_tenants", failed, log.Err(err))
				}
				select {
				case <-ctx.Done():
					return nil
				case <-clk.After(interval):
				}
			}
		})
	})
}

// 确保 biz.CatalogSyncer 的签名与组件用法一致（编译期检查）。
var _ = (*biz.CatalogSyncer).SyncAll
