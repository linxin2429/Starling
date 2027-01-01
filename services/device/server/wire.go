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
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// 装配（设计第 16、19 节）：newWireCtx 完成不依赖 gRPC 的公共装配，一次给全 T2～T6 需要的依赖；wire 在其上创建 gRPC
// 服务端并依次调用各子领域的 register_*.go 钩子。T2～T6 只替换自己的钩子文件，不修改本文件与 infra.go。

// 按租户限流器的名称（iot_ratelimit_requests_total 的 limiter 标签，设计第 15 节）与每副本的桶数上限。
const (
	limiterBatch    = "device_batch"
	limiterSecret   = "device_secret"
	limiterDebug    = "device_debug"
	limiterCapacity = 10000
)

// wireCtx 是公共装配的结果，供各子领域的 register_*.go 钩子使用。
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

	// data 与各个池上的 Transactor：仓储须与所用的 Transactor 绑定同一个池（data.New 的连接池）。
	// data / tx 为业务池（消费者、北向点查询与写操作）；queryData / queryTx 为查询池（DSL 列表与计数、设备集合解析，
	// queryTx 的每个事务把语句超时设为 query.statement_timeout）；internalData / internalTx 为内部池（计数、认证上下文、
	// 设备身份）。
	data         *data.Data
	queryData    *data.Data
	internalData *data.Data
	requestData  *data.Data
	requestTx    biz.Transactor
	tx           biz.Transactor
	queryTx      biz.Transactor
	internalTx   biz.Transactor
	// platform 为平台池（device_platform，db.AsPlatform 的只读列出；T5 的 lro.NewPlatformLister）。
	platform *db.DB

	// outbox 与审计。writer 为 outbox 写入器（T5 的 lro.NewStore 与 events、auditor 共用）。
	journal biz.ScopeJournal
	writer  *outbox.Writer
	events  biz.EventPublisher
	auditor biz.Auditor
	// auditCodec 与 eventCodec 为审计前后值与事件载荷的编码注册表，由各钩子注册自己的类型。
	auditCodec *aip.Codec
	eventCodec *aip.Codec

	// envelope 为 deviceSecret 的信封加密（DEK 存于 tenant_data_key，独立连接池）。
	envelope *crypto.Envelope
	dekStore *dekstore.Store
	// objects 为 iot-exports 的 bucket 句柄（pkg/oss）。
	objects *oss.Bucket
	// mq 为 NATS 连接（T3、T5 据此构造 mq.Consumer 与 lro.Runner）。
	mq *mq.Conn
	// publisher 为 outbox relay、调试注入与任务推送共用的发布器。
	publisher *mq.Publisher

	// scope 为数据范围展开器（经 orgExpander）；orgExpander 为带缓存的 iam 部门展开器（部门存在性确认）。
	scope       biz.ScopeResolver
	orgExpander *iamclient.OrgExpander
	quotas      *iamclient.QuotaCache
	// products 为产品目录（productclient 缓存与回源客户端）。
	products *data.ProductCatalog

	// batch、secret 与 debug 为批量操作、密钥操作与调试的按租户限流（每副本，D16）；queryLimiter 为按租户的范围查询并发。
	requestLimit ratelimit.Limiter
	batch        biz.RateLimiter
	secret       biz.RateLimiter
	debug        biz.RateLimiter
	queryLimiter biz.QueryLimiter
	// metrics 为 T1 定义的业务指标（配额拒绝、查询超时、查询并发拒绝、内部接口调用）。
	metrics *data.Metrics

	// authorizer 为 USER / APP 主体的鉴权器（iam 权限广播据此失效缓存；任务方法另校验设备权限码，D18）。
	authorizer *authz.Authorizer

	// tracing 为 RPC 用例（gRPC 拦截器）建立业务 span。
	tracing *tracing
}

// registers 是各子领域的装配钩子：注册 gRPC 服务，并可返回需要由 app 管理的后台组件（T3 的消费者、T5 的任务执行者与
// 任务清理组件）。
var registers = []func(w *wireCtx) ([]app.Component, error){
	registerDevice,
	registerGroup,
	registerTask,
	registerInternal,
	registerConsumers,
	registerRequests,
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
		platform: in.dbPlatform, objects: in.objects, mq: in.nats, orgExpander: in.expander,
		tracing: newTracing(nil),
	}
	var err error
	if w.pager, err = pagination.NewPager(cfg.Pagination.Key, cfg.Pagination.PreviousKey); err != nil {
		return nil, fmt.Errorf("device: %w", err)
	}
	w.data = data.New(in.db, a.Clock(), w.ids)
	w.quotas, err = iamclient.NewQuotaCache(in.iam, iamclient.QuotaCacheOptions{
		TTL: cfg.QuotaCache.TTL, Capacity: cfg.QuotaCache.Capacity,
		Keys: []string{quota.SubDevicesPerGateway}, Clock: a.Clock(), Registerer: a.Metrics(),
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建租户限额缓存: %w", err)
	}
	w.queryData = data.New(in.dbQuery, a.Clock(), w.ids)
	w.internalData = data.New(in.dbInternal, a.Clock(), w.ids)
	w.requestData = data.New(in.dbRequest, a.Clock(), w.ids)
	w.requestTx = data.NewTransactor(w.requestData)
	w.tx, w.internalTx = data.NewTransactor(w.data), data.NewTransactor(w.internalData)
	w.queryTx = data.NewQueryTransactor(w.queryData, cfg.Query.StatementTimeout)
	w.auditCodec = aip.NewCodec("审计值")
	w.eventCodec = aip.NewCodec("事件载荷")
	w.writer = outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: a.Clock(), IDs: idgen.V7{}})
	w.journal = data.NewScopeJournal(w.data, w.writer)
	w.events = data.NewEventPublisher(w.data, w.writer, w.eventCodec)
	recorder, err := audit.NewRecorder(data.ServiceName, w.writer, audit.WithClock(a.Clock()))
	if err != nil {
		return nil, err
	}
	w.auditor = data.NewAuditor(w.data, recorder, w.auditCodec)
	if w.dekStore, err = data.NewDEKStore(in.dbDEK, a.Clock(), w.ids); err != nil {
		return nil, err
	}
	if w.envelope, err = crypto.NewEnvelope(in.kms, w.dekStore, a.Clock(), cfg.Envelope); err != nil {
		return nil, fmt.Errorf("device: 创建信封加密: %w", err)
	}
	w.scope = data.NewScopeResolver(in.expander)
	w.publisher = mq.NewPublisher(in.nats, mq.PublisherOptions{Service: data.ServiceName})
	w.products = data.NewProductCatalog(in.products, in.product)
	rlMetrics, err := ratelimit.NewMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	w.batch = newTenantLimiter(rlMetrics, limiterBatch, cfg.RateLimit.Batch, a.Clock())
	shared := ratelimit.NewValkey(in.cache, ratelimit.WithKeyPrefix("iot:rl:device:"))
	local := ratelimit.NewLocal(100000, ratelimit.WithClock(w.clock))
	w.requestLimit = ratelimit.Fallback(
		ratelimit.Instrument(shared, rlMetrics, "device_requests"),
		ratelimit.Instrument(local, rlMetrics, "device_requests_local"), nil,
	)
	w.secret = newTenantLimiter(rlMetrics, limiterSecret, cfg.RateLimit.SecretDevices, a.Clock())
	w.debug = newTenantLimiter(rlMetrics, limiterDebug, cfg.RateLimit.Debug, a.Clock())
	w.queryLimiter = data.NewQueryLimiter(cfg.Query.ConcurrencyPerTenant, cfg.Query.StatementTimeout, in.metrics)
	return w, nil
}

// elector 创建选举参与者（如 T5 的 task-cleanup.device），使用 leader 配置与本实例标识。
func (w *wireCtx) elector(key string) (*leader.Elector, error) {
	return w.infra.elector(w.ctx, w.app, w.cfg.Leader, key)
}

// newGRPC 创建 gRPC 服务端：内部令牌按 kid 策略校验（受众 iot-internal），鉴权器为调用方白名单包装器；
// 业务 span 拦截器追加在 grpcx 拦截器链之后（最内层）。
func (w *wireCtx) newGRPC() error {
	cfg := w.cfg
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, w.infra.verifierKeys,
		w.app.Clock(), authn.WithKeyPolicies(w.infra.keyPolicies))
	if err != nil {
		return fmt.Errorf("device: 创建内部令牌校验器: %w", err)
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
		return fmt.Errorf("device: 创建 gRPC 服务端: %w", err)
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

// AllowN 实现 biz.RateLimiter：n 超过突发上限时返回 INVALID_ARGUMENT（单次请求永远无法放行）。
func (l *tenantLimiter) AllowN(ctx context.Context, tenantID uuid.UUID, n int) error {
	res, err := l.limiter.AllowN(ctx, tenantID.String(), l.limit, n)
	if err != nil {
		return fmt.Errorf("device: 限流判定: %w", err)
	}
	return res.Err()
}
