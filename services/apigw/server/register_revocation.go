package server

import (
	"context"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// 两个 durable 消费者（设计第 9 节；死信主题 dlq.apigw.<durable>）。
const (
	durableRevocations  = "apigw-dom-token"
	durableTenantStates = "apigw-dom-tenant"
)

// revocationStage 是 T2 的装配结果，经 wireCtx.revocation 供之后的钩子使用：
//   - T3 的 AK 路径调用 guard.PrecheckTenant（回源前的租户段预过滤）与 guard.CheckApp（nonce 之后的封禁与纪元判定）；
//   - T3 的 app.changed 广播以 nats.Component("iam-broadcast", func(conn) { iamclient.NewBroadcast(conn, …) }) 创建，
//     与本任务的消费者共用同一个 NATS 连接。
type revocationStage struct {
	guard *biz.Guard
	nats  *natsLink
}

// revocationDomain 是吊销与租户状态的用例集合。
type revocationDomain struct {
	store   *data.StateStore
	tenants *biz.TenantStates
	epochs  *biz.Epochs
	guard   *biz.Guard
	applier *biz.RevocationApplier
}

// registerRevocation 是吊销、uv、纪元、租户封禁与代租户的装配钩子（设计第 5.1、5.4、5.6、5.7 节）：填充 userGuard 与
// delegationAudit，返回 NATS 连接、两个 durable 消费者、重建工作器、启动重建、周期对账与两个 DLQ 处置组件。
// 全部组件都在后台退避重试，不阻塞就绪；就绪闸门仍只含路由表与 JWKS（设计第 14 节）。
func registerRevocation(w *wireCtx) ([]app.Component, error) {
	d, err := newRevocationDomain(w)
	if err != nil {
		return nil, err
	}
	link := newNATSLink(w.app, w.cfg.NATS)
	audit, err := newDelegationAudit(w, link)
	if err != nil {
		return nil, err
	}
	w.stages.userGuard = d.guard
	w.stages.delegationAudit = audit.Middleware
	w.revocation = &revocationStage{guard: d.guard, nats: link}
	return revocationComponents(w, d, link), nil
}

// newRevocationDomain 创建 Valkey 状态表（请求路径与等待落盘的写入各用一个客户端）、iam 租户状态列表与各用例。
func newRevocationDomain(w *wireCtx) (*revocationDomain, error) {
	a, cfg, in := w.app, w.cfg, w.infra
	writer, err := openStateWriter(a, cfg)
	if err != nil {
		return nil, err
	}
	rdb, wrdb := in.cache.UniversalClient, writer.UniversalClient
	store, err := data.NewStateStore(rdb, wrdb, in.metrics, stateStoreConfig(cfg))
	if err != nil {
		return nil, err
	}
	source, err := data.NewTenantSource(in.iamInternal)
	if err != nil {
		return nil, err
	}
	ts := cfg.TenantState
	tsc := biz.TenantStateConfig{
		PageSize: ts.PageSize, MinInterval: ts.RebuildMinInterval, MaxVersionJump: ts.MaxVersionJump,
		RetryBackoff: biz.DefaultRecoveryBackoff,
	}
	d := &revocationDomain{store: store}
	if d.tenants, err = biz.NewTenantStates(store, source, store, in.metrics, a.Clock(), a.Logger(), tsc); err != nil {
		return nil, err
	}
	if d.epochs, err = biz.NewEpochs(store, in.metrics); err != nil {
		return nil, err
	}
	if d.guard, err = biz.NewGuard(store, d.epochs, d.tenants, a.Clock(), biz.GuardConfig{
		EntryTTL: cfg.Revocation.EntryTTL, EpochSkew: cfg.Revocation.EpochSkew, SignatureWindow: cfg.AKSK.Window,
		UnknownWait: ts.UnknownWait,
	}); err != nil {
		return nil, err
	}
	if d.applier, err = biz.NewRevocationApplier(store, in.metrics, a.Clock(), cfg.Revocation.EntryTTL); err != nil {
		return nil, err
	}
	return d, nil
}

// revocationComponents 返回 T2 的后台组件。两个 durable 以 DeliverNew 创建：apigw-dom-token 将新建或有缺口时覆盖纪元
// （consumer_gap），消息转入 DLQ 后在后台覆盖纪元（dlq）；apigw-dom-tenant 将新建或有缺口时删除 _synced 与 _gen，
// 消息转入 DLQ 后在已同步的表上全量重建（dlq）。
func revocationComponents(w *wireCtx, d *revocationDomain, link *natsLink) []app.Component {
	cfg, clk, logger := w.cfg, w.app.Clock(), w.app.Logger()
	epochDLQ := biz.NewRecovery(durableRevocations, func(ctx context.Context) error {
		_, err := d.epochs.Reset(ctx, biz.EpochResetDLQ)
		if err != nil {
			logger.WarnContext(ctx, "DLQ 后台处置失败，稍后重试", "recovery", durableRevocations, log.Err(err))
		}
		return err
	}, clk, logger, biz.DefaultRecoveryBackoff)
	tenantDLQ := biz.NewRecovery(durableTenantStates, func(ctx context.Context) error {
		// 失败原因由重建工作器记录一次（trigger=dlq），这里不再记录
		return d.tenants.RebuildNow(ctx, biz.RebuildDLQ)
	}, clk, logger, biz.DefaultRecoveryBackoff)
	revocations := link.Component("mq-consumer-"+durableRevocations, func(conn *mq.Conn) (app.Component, error) {
		return mq.NewConsumer(conn, consumerSpec(cfg.Revocation.Consumer, durableRevocations,
			service.RevocationSubjects(), service.RevocationHandler(d.applier),
			func(ctx context.Context) error {
				_, err := d.epochs.Reset(ctx, biz.EpochResetConsumerGap)
				return err
			},
			tokenCoveredUntil(clk, cfg.Revocation.EntryTTL),
			func(context.Context, string) { epochDLQ.Trigger() }))
	})
	tenantStates := link.Component("mq-consumer-"+durableTenantStates, func(conn *mq.Conn) (app.Component, error) {
		return mq.NewConsumer(conn, consumerSpec(cfg.TenantState.Consumer, durableTenantStates,
			service.TenantStateSubjects(), service.TenantStateHandler(d.tenants), d.tenants.Invalidate,
			tenantCoveredUntil(d.store.TenantSyncedAt),
			func(context.Context, string) { tenantDLQ.Trigger() }))
	})
	return []app.Component{
		link, revocations, tenantStates,
		app.ComponentFunc("tenant-state-rebuilder", d.tenants.RunRebuilder),
		// 首次全量重建：失败按 1s 起、上限 30s 退避直到成功，不阻塞就绪（设计第 5.7 节）
		app.ComponentFunc("tenant-state-startup", func(ctx context.Context) error {
			biz.RetryUntil(ctx, clk, biz.DefaultRecoveryBackoff, func(ctx context.Context) error {
				return d.tenants.RebuildNow(ctx, biz.RebuildStartup)
			})
			return nil
		}),
		app.ComponentFunc("tenant-state-resync", func(ctx context.Context) error {
			return d.tenants.RunResync(ctx, cfg.TenantState.ResyncInterval)
		}),
		app.ComponentFunc("revocation-epoch-dlq", epochDLQ.Run),
		app.ComponentFunc("tenant-state-dlq", tenantDLQ.Run),
	}
}

// openStateWriter 打开等待 WAITAOF 的写入使用的 Valkey 客户端：读超时 = cache.read_timeout + state_store.waitaof_timeout。
// 请求路径的客户端读超时只有 200ms，WAITAOF 在 everysec 下可能阻塞约 1 秒，同一 pipeline 的应答会被读超时截断。
func openStateWriter(a *app.App, cfg *conf.Config) (*cache.Client, error) {
	c, err := cache.Open(stateWriterConfig(cfg), cache.WithName("valkey-state-writer"),
		cache.WithRegisterer(a.Metrics()))
	if err != nil {
		return nil, fmt.Errorf("apigw: 创建状态写入的 Valkey 客户端: %w", err)
	}
	a.OnStop("valkey-state-writer", func(context.Context) error { return c.Close() })
	return c, nil
}

// stateWriterConfig 返回状态写入客户端的配置（serve 与 reset-epoch 共用）。
func stateWriterConfig(cfg *conf.Config) cache.Config {
	cc := cfg.Cache
	cc.ReadTimeout += cfg.StateStore.WAITAOFTimeout
	return cc
}

// stateStoreConfig 返回状态表写入的持久性参数（serve 与 reset-epoch 共用）。
func stateStoreConfig(cfg *conf.Config) data.StateStoreConfig {
	return data.StateStoreConfig{
		DurableReplicas: cfg.StateStore.DurableReplicas, WAITAOFTimeout: cfg.StateStore.WAITAOFTimeout,
	}
}

// newDelegationAudit 装配代租户审计中间件（发布经共享的 NATS 连接，未连接时 503）。
func newDelegationAudit(w *wireCtx, link *natsLink) (*service.DelegationAudit, error) {
	publisher, err := data.NewAuditPublisher(link)
	if err != nil {
		return nil, err
	}
	auditor, err := biz.NewDelegationAuditor(publisher, w.infra.metrics, w.app.Clock())
	if err != nil {
		return nil, err
	}
	return service.NewDelegationAudit(auditor, w.errors, w.cfg.NATS.PublishTimeout, w.app.Logger())
}

// tokenCoveredUntil 早于吊销条目有效期的事件不再影响仍可用的访问令牌。另留 1 分钟时钟偏差。
func tokenCoveredUntil(clk clock.Clock, ttl time.Duration) func(context.Context) (time.Time, error) {
	return func(context.Context) (time.Time, error) {
		return clk.Now().Add(-ttl - time.Minute), nil
	}
}

// tenantCoveredUntil 在上次同步时间之前留出 1 小时，覆盖一次全量重建的耗时和时钟偏差。
func tenantCoveredUntil(read func(context.Context) (time.Time, error)) func(context.Context) (time.Time, error) {
	return func(ctx context.Context) (time.Time, error) {
		at, err := read(ctx)
		if err != nil || at.IsZero() {
			return time.Time{}, err
		}
		return at.Add(-time.Hour), nil
	}
}

// consumerSpec 返回 DOMAIN 上的 durable 消费者配置：DeliverNew（ADR-0031 约定 3）、缺口回调与 DLQ 回调。
func consumerSpec(cc conf.ConsumerConfig, durable string, subjects []string, handler mq.Handler,
	onGap func(ctx context.Context) error, coveredUntil func(context.Context) (time.Time, error),
	onDeadLetter func(ctx context.Context, class string),
) mq.ConsumerSpec {
	return mq.ConsumerSpec{
		Service: conf.Name, Durable: durable, Streams: []string{mq.StreamDomain}, FilterSubjects: subjects,
		AckWait: cc.AckWait, HandlerTimeout: cc.HandleTimeout, MaxDeliver: cc.MaxDeliver,
		MaxAckPending: cc.MaxAckPending, BatchSize: cc.BatchSize, Concurrency: cc.Concurrency,
		Retry: mq.Backoff{Base: cc.RetryBase, Max: cc.RetryMax}, DeliverPolicy: jetstream.DeliverNewPolicy,
		Handler: handler, OnGap: onGap, CoveredUntil: coveredUntil, OnDeadLetter: onDeadLetter,
	}
}
