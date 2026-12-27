package server

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/service"
)

// 装配（设计第 16、19 节）：newWireCtx 完成不依赖 gRPC 的公共装配（data、共享端口、信封加密、编码注册表、限流器）；
// wire 在其上创建 gRPC 服务端并依次调用各子领域的 register_<domain>.go 钩子。T2～T5 只替换自己的钩子文件。

// 物模型限流器的名称（iot_ratelimit_requests_total 的 limiter 标签，设计第 15 节）与按租户的桶数上限。
const (
	limiterScriptDraft   = "product_script_draft"
	limiterScriptPublish = "product_script_publish"
	limiterTSLCompute    = "product_tsl_compute"
	limiterTSLPublish    = "product_tsl_publish"
	limiterCapacity      = 10000
)

// wireCtx 是公共装配的结果，供各子领域的 register_<domain>.go 钩子使用。
type wireCtx struct {
	ctx   context.Context
	app   *app.App
	cfg   *conf.Config
	infra *infra
	grpc  *grpcx.Server

	// 公共依赖。
	clock clock.Clock
	ids   biz.IDGenerator
	pager *pagination.Pager

	// data 与共享端口。
	data    *data.Data
	tx      biz.Transactor
	events  biz.EventPublisher
	auditor biz.Auditor
	// auditCodec 与 eventCodec 为审计前后值与事件载荷的编码注册表，由各钩子注册自己的类型。
	auditCodec *aip.Codec
	eventCodec *aip.Codec
	// envelope 为 productSecret 的信封加密（DEK 存于 tenant_data_key，独立连接池）。
	envelope *crypto.Envelope
	dekStore *dekstore.Store
	// metrics 为 product 业务指标。
	metrics *data.Metrics

	// tslCompute 与 tslPublish 为物模型计算类操作与发布的按租户限流（每副本，D14，T3 使用）。
	tslCompute biz.RateLimiter
	tslPublish biz.RateLimiter
	// 脚本发布同时消耗草稿与发布两个桶的额度。
	scriptDraft   biz.RateLimiter
	scriptPublish biz.RateLimiter

	// authorizer 为 USER / APP 主体的鉴权器（iam 权限广播据此失效缓存）。
	authorizer *authz.Authorizer

	// tracing 为 RPC 用例（gRPC 拦截器）建立业务 span。
	tracing *tracing
}

// registers 是各子领域的装配钩子：注册 gRPC 服务，并可返回需要由 app 管理的后台组件。
var registers = []func(w *wireCtx) ([]app.Component, error){
	registerCategory,
	registerProduct,
	registerThingModel,
	registerScript,
	registerTopicClass,
	registerInternal,
}

// wire 在公共装配之上创建 gRPC 服务端并调用各子领域钩子，返回钩子提供的组件。
func wire(ctx context.Context, a *app.App, cfg *conf.Config, in *infra) (*wireCtx, []app.Component, error) {
	w, err := newWireCtx(ctx, a, cfg, in)
	if err != nil {
		return nil, nil, err
	}
	if err := w.newGRPC(); err != nil {
		return nil, nil, err
	}
	var comps []app.Component
	for _, register := range registers {
		c, err := register(w)
		if err != nil {
			return nil, nil, err
		}
		comps = append(comps, c...)
	}
	return w, comps, nil
}

// newWireCtx 按 data → biz → service 的顺序完成不依赖 gRPC 的公共装配。
func newWireCtx(ctx context.Context, a *app.App, cfg *conf.Config, in *infra) (*wireCtx, error) {
	w := &wireCtx{
		ctx: ctx, app: a, cfg: cfg, infra: in, clock: a.Clock(), ids: idgen.V7{}, metrics: in.metrics,
		tracing: newTracing(nil),
	}
	var err error
	if w.pager, err = pagination.NewPager(cfg.Pagination.Key, cfg.Pagination.PreviousKey); err != nil {
		return nil, fmt.Errorf("product: %w", err)
	}
	w.data = data.New(in.db, a.Clock(), w.ids)
	w.tx = data.NewTransactor(w.data)
	w.auditCodec = aip.NewCodec("审计值")
	w.eventCodec = aip.NewCodec("事件载荷")
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: a.Clock(), IDs: idgen.V7{}})
	w.events = data.NewEventPublisher(w.data, writer, w.eventCodec)
	recorder, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	w.auditor = data.NewAuditor(w.data, recorder, w.auditCodec)
	if w.dekStore, err = data.NewDEKStore(in.dbDEK, a.Clock(), w.ids); err != nil {
		return nil, err
	}
	if w.envelope, err = crypto.NewEnvelope(in.kms, w.dekStore, a.Clock(), cfg.Envelope); err != nil {
		return nil, fmt.Errorf("product: 创建信封加密: %w", err)
	}
	rlMetrics, err := ratelimit.NewMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	w.scriptDraft = newTenantLimiter(rlMetrics, limiterScriptDraft, cfg.RateLimit.ScriptDraft, a.Clock())
	w.scriptPublish = newTenantLimiter(rlMetrics, limiterScriptPublish, cfg.RateLimit.ScriptPublish, a.Clock())
	w.tslCompute = newTenantLimiter(rlMetrics, limiterTSLCompute, cfg.RateLimit.TSLCompute, a.Clock())
	w.tslPublish = newTenantLimiter(rlMetrics, limiterTSLPublish, cfg.RateLimit.TSLPublish, a.Clock())
	return w, nil
}

// newGRPC 创建 gRPC 服务端：内部令牌按 kid 策略校验（受众 iot-internal），鉴权器为调用方白名单包装器；
// 业务 span 拦截器追加在 grpcx 拦截器链之后（最内层）。
func (w *wireCtx) newGRPC() error {
	cfg := w.cfg
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, w.infra.verifierKeys,
		w.app.Clock(), authn.WithKeyPolicies(w.infra.keyPolicies))
	if err != nil {
		return fmt.Errorf("product: 创建内部令牌校验器: %w", err)
	}
	authzMetrics, err := authz.NewMetrics(w.app.Metrics())
	if err != nil {
		return err
	}
	w.authorizer = authz.New(w.infra.iam, authz.WithStrictServiceScopes(), authz.WithMetrics(authzMetrics),
		authz.WithClock(w.app.Clock()))
	az, err := newCallerAuthorizer(w.authorizer, cfg.Internal.Callers, w.metrics)
	if err != nil {
		return err
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	authn.RegisterMessages(messages)
	w.grpc, err = grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: w.app.Logger(), Registry: w.app.Metrics(), Health: w.app.Health(), Verifier: verifier,
		Authorizer: az, Catalog: messages, Domain: conf.Name + ".iot",
		TrustedClientInfoIssuers: cfg.PrincipalToken.TrustedClientInfoIssuers,
	}, grpc.ChainUnaryInterceptor(w.tracing.unary))
	if err != nil {
		return fmt.Errorf("product: 创建 gRPC 服务端: %w", err)
	}
	return nil
}

// tenantLimiter 把进程内令牌桶适配为 biz.RateLimiter：按租户计数（每副本），超出返回 RATE_LIMITED（metadata retry_after_ms）。
type tenantLimiter struct {
	limiter ratelimit.Limiter
	limit   ratelimit.Limit
}

var _ biz.RateLimiter = (*tenantLimiter)(nil)

// newTenantLimiter 创建带指标的按租户限流器（iot_ratelimit_requests_total{limiter=name}）。
func newTenantLimiter(m *ratelimit.Metrics, name string, limit ratelimit.Limit, clk clock.Clock) *tenantLimiter {
	local := ratelimit.NewLocal(limiterCapacity, ratelimit.WithClock(clk))
	return &tenantLimiter{limiter: ratelimit.Instrument(local, m, name), limit: limit}
}

// Allow 实现 biz.RateLimiter。
func (l *tenantLimiter) Allow(ctx context.Context, tenantID uuid.UUID) error {
	res, err := ratelimit.Allow(ctx, l.limiter, tenantID.String(), l.limit)
	if err != nil {
		return fmt.Errorf("product: 限流判定: %w", err)
	}
	return res.Err()
}
