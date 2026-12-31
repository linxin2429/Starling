package server

import (
	"context"
	"fmt"
	"slices"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/rule/conf"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	data "github.com/linxin2429/Starling/services/rule/internal/data/subscription"
	rpc "github.com/linxin2429/Starling/services/rule/internal/service/subscription"
)

func wireSubscription(_ context.Context, w *wiring) error {
	cfg := w.cfg.Subscription
	trusted, err := httpx.ParseTrustedProxies(cfg.TrustedProxies)
	if err != nil {
		return fmt.Errorf("rule: 订阅代理清单: %w", err)
	}
	clk := w.app.Clock()
	recorder, err := audit.NewRecorder("rule", w.outbox, audit.WithClock(clk))
	if err != nil {
		return fmt.Errorf("rule: 订阅审计: %w", err)
	}
	authority := data.Authority{Leases: w.leases}
	gate := biz.Gate{Internal: w.internal, External: w.external}
	store := &data.Store{
		Gate: gate,
		DB:   w.db, Clock: clk, Audit: recorder, Catalog: w.catalog, Discovery: &w.tenantSources.Subscription,
		Actions: w.workflow, Authority: authority, TenantLimit: w.access.TenantLimit,
		Envelope: w.env, Bus: w.nats, Publisher: w.publisher,
		Epoch: cfg.StreamEpoch, Quotas: subQuotas(cfg), Metrics: w.metrics,
	}
	w.workflow.SetSubscription(store)
	w.subscriptionTargets = store
	locator := data.Locator{Client: w.cache, Clock: clk}
	domain := biz.New(store, authority, locator, store, clk, w.metrics, gate)
	api := &rpc.Service{Domain: domain, Pager: w.pager, Clock: clk}
	rulev1.RegisterSubscriptionServiceServer(w.grpc.GRPC(), api)
	listener := rpc.NewListener(api, cfg.WSAddr, trusted, w.metrics, w.app.Logger())
	consumer, err := store.Consumer()
	if err != nil {
		return fmt.Errorf("rule: 托管订阅索引: %w", err)
	}
	worker := &data.Worker{Store: store, Ready: consumer.Ready(), Logger: w.app.Logger()}
	w.app.Add(listener, consumer, worker)
	w.app.Health().Register(listener, worker)
	return nil
}

func subQuotas(cfg conf.Subscription) map[string]data.Quota {
	quotas := map[string]data.Quota{}
	// 各副本即使配置顺序不同，也必须对不可整分的余量作相同分配。
	tenants := slices.Clone(cfg.Tenants)
	slices.Sort(tenants)
	n := int64(len(tenants))
	for i, t := range tenants {
		q := data.Quota{Entries: cfg.MaxEntries / n, BytesPerSecond: cfg.BytesPerSecond / n}
		if int64(i) < cfg.MaxEntries%n {
			q.Entries++
		}
		if int64(i) < cfg.BytesPerSecond%n {
			q.BytesPerSecond++
		}
		quotas[t] = q
	}
	return quotas
}
