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

const (
	signerCheckInterval = 30 * time.Second
	signerCheckTimeout  = 5 * time.Second
)

// components 逐副本接收权限变更、检查签发材料，选主后分别发布 outbox 和执行到期统计。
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
	signer := app.ComponentFunc("signer-check", func(ctx context.Context) error {
		return signerLoop(ctx, a, w.store.SignerReady, in.metrics)
	})
	return []app.Component{relay, broadcast, expiry, signer}, nil
}

// signerLoop 立即检查并按固定周期复核。签发材料只影响本副本的签发与 CRL 出具，状态变化才记录日志。
func signerLoop(ctx context.Context, a *app.App, check func(context.Context) error, m *data.Metrics) error {
	ticker := a.Clock().NewTicker(signerCheckInterval)
	defer ticker.Stop()
	var known, previous bool
	for {
		probe, cancel := context.WithTimeout(ctx, signerCheckTimeout)
		err := check(probe)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		ready := err == nil
		m.SetSignerReady(ready)
		if !known || previous != ready {
			if ready {
				a.Logger().InfoContext(ctx, "PKI 签发材料可用")
			} else {
				// 不传出 KMS 返回内容，避免底层错误夹带密钥或证书材料。
				a.Logger().ErrorContext(ctx, "PKI 签发材料不可用", "reason", "签发链校验或私钥解封检查失败")
			}
			known, previous = true, ready
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
		}
	}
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
