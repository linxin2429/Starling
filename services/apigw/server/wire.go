package server

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// 装配（设计第 15、18 节）：wire 先构建路由表与错误目录，再依次调用各阶段的 register_<阶段>.go 钩子填充 stages
// （T2 吊销与代租户、T3 AK/SK、T4 限流与幂等、T5 文档；T1 的钩子是 fail closed 或空操作的桩），最后按 stages 装配
// grpc-gateway、后端连接与北向 HTTP 处理链。各任务只替换自己的钩子文件。

// stages 是由钩子填充的可替换阶段；nil 的中间件不挂载，nil 的 docs 不注册。
type stages struct {
	// userGuard 为用户令牌签名校验之后的状态判定与代租户（T2，register_revocation.go）。
	userGuard biz.UserGuard
	// delegationAudit 为代租户审计中间件（T2，register_revocation.go），认证与幂等之后。
	delegationAudit runtime.Middleware
	// accessKeys 为 AK/SK 认证（T3，register_aksk.go）。
	accessKeys service.AccessKeyAuthenticator
	// ipLimit 为 HTTP 链中认证之前的 IP 层限流（T4，register_limits.go）。
	ipLimit httpx.Middleware
	// limiter 为认证中间件内的匿名、租户、用户与应用层限流（T4，register_limits.go）。
	limiter service.RequestLimiter
	// idempotency 为幂等中间件（T4，register_limits.go），认证之后。
	idempotency runtime.Middleware
	// docs 在北向 ServeMux 上注册 /docs/ 下的处理器（T5，register_docs.go）。
	docs func(mux *http.ServeMux) error
}

// wireCtx 是装配的公共依赖，供各阶段钩子使用。
type wireCtx struct {
	ctx    context.Context
	app    *app.App
	cfg    *conf.Config
	infra  *infra
	routes *biz.RouteTable
	errors httpx.ErrorWriter
	stages stages
	// revocation 为 T2 钩子（registerRevocation，最先执行）的装配结果，供之后的钩子使用（T3：AK 路径的状态判定与 NATS 连接）。
	revocation *revocationStage
	// rlMetrics 为进程内共享的 iot_ratelimit_requests_total（同一注册表只能注册一次），由 rateLimitMetrics 首次调用时创建，
	// T3 的 AK 回源限额与 T4 的各限流层共用。
	rlMetrics *ratelimit.Metrics
	// gateway 为装配完成的 grpc-gateway（北向 /api/）。
	gateway *runtime.ServeMux
}

// registerOptions 是模块内装配集成测试使用的替换项：后端连接的额外拨号选项（bufconn）、钩子执行之后对 stages 的替换
// （以测试替身替换 fail closed 的桩），以及取得后端连接（验证绕过认证中间件时 fail closed）。生产装配不使用。
type registerOptions struct {
	dialOptions   []grpc.DialOption
	stages        func(*stages)
	onBackendConn func(name string, conn *grpc.ClientConn)
}

// registers 返回各阶段的装配钩子：填充 stages，并可返回需要由 app 管理的后台组件。
func registers() []func(w *wireCtx) ([]app.Component, error) {
	return []func(w *wireCtx) ([]app.Component, error){registerRevocation, registerAKSK, registerLimits, registerDocs}
}

// wire 构建路由表、调用阶段钩子，并装配 grpc-gateway 与各后端连接；返回钩子提供的组件。
func wire(ctx context.Context, a *app.App, cfg *conf.Config, in *infra, opts registerOptions,
) (*wireCtx, []app.Component, error) {
	specs := backends()
	routes, err := service.BuildRoutes(specs)
	if err != nil {
		return nil, nil, err
	}
	if err := checkBackendConfig(specs, cfg.Backends); err != nil {
		return nil, nil, err
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	w := &wireCtx{
		ctx: ctx, app: a, cfg: cfg, infra: in, routes: routes,
		errors: httpx.ErrorWriter{Catalog: messages, Domain: conf.Name + ".iot"},
	}
	var comps []app.Component
	for _, register := range registers() {
		c, err := register(w)
		if err != nil {
			return nil, nil, err
		}
		comps = append(comps, c...)
	}
	if opts.stages != nil {
		opts.stages(&w.stages)
	}
	if err := w.newGateway(specs, opts); err != nil {
		return nil, nil, err
	}
	return w, comps, nil
}

// checkBackendConfig 校验配置 backends 的键集合与后端登记表一致（设计第 10 节）。
func checkBackendConfig(specs []service.BackendSpec, cfgs map[string]conf.BackendConfig) error {
	want := make([]string, 0, len(specs))
	for _, s := range specs {
		want = append(want, s.Name)
	}
	slices.Sort(want)
	got := slices.Sorted(maps.Keys(cfgs))
	if !slices.Equal(want, got) {
		return fmt.Errorf("apigw: 配置 backends 的键 %v 与后端登记表 %v 不一致", got, want)
	}
	return nil
}

func backendTimeouts(cfg conf.Config) map[string]time.Duration {
	timeouts := make(map[string]time.Duration, len(cfg.Backends))
	for name := range cfg.Backends {
		backend, _ := cfg.Backend(name)
		timeouts[name] = backend.RequestTimeout
	}
	return timeouts
}

// newGateway 创建 grpc-gateway：认证中间件之后依次挂幂等（T4）与代租户审计（T2）；每个后端一个连接（max_attempts = 1），
// 挂按受众签发的 TokenSource、出站 metadata 白名单（grpcx 拦截器之后）与 stats 探针，再注册该后端的全部服务。
func (w *wireCtx) newGateway(specs []service.BackendSpec, opts registerOptions) error {
	a, in := w.app, w.infra
	tokens, err := data.NewUserTokens(w.cfg.UserToken, in.jwks, a.Clock())
	if err != nil {
		return err
	}
	users, err := biz.NewAuthenticator(tokens, w.stages.userGuard)
	if err != nil {
		return err
	}
	var after []runtime.Middleware
	for _, mw := range []runtime.Middleware{w.stages.idempotency, w.stages.delegationAudit} {
		if mw != nil {
			after = append(after, mw)
		}
	}
	if w.gateway, err = service.NewGatewayMux(service.GatewayConfig{
		BackendTimeouts: backendTimeouts(*w.cfg),
		Routes:          w.routes, Users: users, AccessKeys: w.stages.accessKeys,
		Limiter: w.stages.limiter, After: after,
		ErrorWriter: w.errors, Metrics: in.metrics, Clock: a.Clock(),
	}); err != nil {
		return err
	}
	for _, spec := range specs {
		conn, err := w.dialBackend(spec, opts.dialOptions)
		if err != nil {
			return err
		}
		if opts.onBackendConn != nil {
			opts.onBackendConn(spec.Name, conn)
		}
		for _, s := range spec.Services {
			if err := s.Register(w.ctx, w.gateway, conn); err != nil {
				return fmt.Errorf("apigw: 注册 %s 的 grpc-gateway: %w", s.FullName, err)
			}
		}
	}
	return nil
}

// dialBackend 创建一个后端的 gRPC 连接（非阻塞）并登记关闭。
func (w *wireCtx) dialBackend(spec service.BackendSpec, dialOptions []grpc.DialOption) (*grpc.ClientConn, error) {
	in := w.infra
	issuer, ok := in.issuers[spec.Audience]
	if !ok {
		return nil, fmt.Errorf("apigw: 后端 %s 的受众 %s 没有签发器", spec.Name, spec.Audience)
	}
	tokens, err := service.NewBackendTokens(audienceLabel(spec.Audience), issuer, in.serviceTokens[spec.Audience],
		in.metrics, w.app.Logger())
	if err != nil {
		return nil, err
	}
	opts := append([]grpc.DialOption{
		grpc.WithChainUnaryInterceptor(service.OutboundMetadata),
		grpc.WithStatsHandler(service.ProbeHandler{}),
	}, dialOptions...)
	cc, _ := w.cfg.Backend(spec.Name) // 键集合已由 checkBackendConfig 校验
	conn, err := grpcx.Dial(cc.ClientConfig, tokens, opts...)
	if err != nil {
		return nil, fmt.Errorf("apigw: 连接后端 %s: %w", spec.Name, err)
	}
	w.app.OnStop("backend-"+spec.Name, func(context.Context) error { return conn.Close() })
	return conn, nil
}
