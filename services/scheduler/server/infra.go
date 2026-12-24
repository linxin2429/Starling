package server

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/internal/data"
)

type infra struct {
	db, platform *db.DB
	conn         *mq.Conn
	bucket       jetstream.KeyValue
	cache        *cache.Client
	metrics      *data.Metrics
}

func openInfra(ctx context.Context, a *app.App, cfg *conf.Config) (*infra, error) {
	in := &infra{}
	var err error
	in.metrics, err = data.NewMetrics(a.Metrics(), a.Clock())
	if err != nil {
		return nil, err
	}
	pools := []struct {
		name   string
		config db.Config
		dst    **db.DB
	}{{"postgres", cfg.DB, &in.db}, {"postgres-platform", cfg.DBPlatform, &in.platform}}
	for i := range pools {
		p := &pools[i]
		pool, err := db.Open(ctx, p.config, db.WithName(p.name), db.WithRegisterer(a.Metrics()),
			db.WithClock(a.Clock()))
		if err != nil {
			return nil, fmt.Errorf("scheduler: 连接 %s: %w", p.name, err)
		}
		a.OnStop(p.name, func(context.Context) error { pool.Close(); return nil })
		*p.dst = pool
	}
	// 就绪反映登记能力。投递依赖出错时通过分片名单让出工作，不能将所有登记端点摘除。
	a.Health().Register(in.db.Checker())
	in.cache, err = cache.Open(cfg.Cache, cache.WithRegisterer(a.Metrics()), cache.WithContextTimeout())
	if err != nil {
		return nil, fmt.Errorf("scheduler: 配置近端索引: %w", err)
	}
	a.OnStop("valkey", func(context.Context) error { return in.cache.Close() })
	in.conn, err = mq.Connect(ctx, cfg.NATS, mq.WithLogger(a.Logger()), mq.WithRegisterer(a.Metrics()),
		mq.WithClock(a.Clock()))
	if err != nil {
		return nil, fmt.Errorf("scheduler: 连接 NATS: %w", err)
	}
	a.OnStop("nats", in.conn.Close)
	js := in.conn.JetStream()
	if err := mq.VerifyStreams(ctx, js, mq.TimerStream(mq.StreamOptions{}),
		mq.AuditStream(mq.StreamOptions{})); err != nil {
		return nil, fmt.Errorf("scheduler: 请预先部署 TIMERS、AUDIT 流: %w", err)
	}
	in.bucket, err = leader.VerifyBucket(ctx, js, cfg.Leader)
	if err != nil {
		return nil, fmt.Errorf("scheduler: 请预先部署租约存储: %w", err)
	}
	return in, nil
}
