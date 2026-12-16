package server

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
	"github.com/linxin2429/Starling/services/pki/internal/data"
)

// components 逐副本接收权限变更，选主后分别发布 outbox 和执行到期统计。
func (w *wireCtx) components(ctx context.Context) ([]app.Component, error) {
	a, cfg, in := w.app, w.cfg, w.infra
	outboxElector, err := in.elector(ctx, a, cfg.Leader, "outbox."+biz.ServiceName)
	if err != nil {
		return nil, err
	}
	pub := mq.NewPublisher(in.nats, mq.PublisherOptions{Service: biz.ServiceName})
	relay, err := outbox.NewRelay(in.db.Gorm(), pub, outboxElector, biz.ServiceName, cfg.Outbox,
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
	e, err := in.elector(ctx, a, cfg.Leader, "expiry."+biz.ServiceName)
	if err != nil {
		return nil, err
	}
	expiry := app.ComponentFunc("expiry", func(ctx context.Context) error {
		return e.Run(ctx, func(ctx context.Context) error { return expiryLoop(ctx, a, w.store, cfg.ExpiryInterval) })
	})
	return []app.Component{relay, broadcast, expiry}, nil
}

// expiryLoop 领导权转移后立即刷新一次。一次巡检失败不影响在线核验，过旧结果由独立告警提示。
func expiryLoop(ctx context.Context, a *app.App, store *data.Store, period time.Duration) error {
	ticker := a.Clock().NewTicker(period)
	defer ticker.Stop()
	for {
		check, cancel := context.WithTimeout(ctx, 30*time.Second)
		err := store.CheckExpiry(check)
		cancel()
		if err != nil && ctx.Err() == nil {
			a.Logger().ErrorContext(ctx, "PKI 到期巡检失败", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
		}
	}
}
