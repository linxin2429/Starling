// Package server 装配脚本运行服务，供独立进程与 allinone 共用。
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"

	"google.golang.org/grpc"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/script/conf"
	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data"
	"github.com/linxin2429/Starling/services/script/internal/data/executor"
	"github.com/linxin2429/Starling/services/script/internal/service"
)

// Handle 是已装配完成、等待启动的脚本服务。
type Handle struct {
	app  *app.App
	addr string
}

// Run 启动 gRPC 和管理端口，退出时先摘流再关闭子进程与客户端。
func (h *Handle) Run(ctx context.Context) error { return h.app.Run(ctx) }

// GRPCAddr 返回实际的监听地址。
func (h *Handle) GRPCAddr() string { return h.addr }

// AdminAddr 返回运行时的管理地址。
func (h *Handle) AdminAddr() string { return h.app.AdminAddr() }

// Serve 加载配置、装配并运行独立服务。
func Serve(ctx context.Context, configFile string) error {
	cfg, err := conf.LoadConfig(configFile)
	if err != nil {
		return err
	}
	h, err := New(ctx, &cfg)
	if err != nil {
		return err
	}
	return h.Run(ctx)
}

// New 创建独立应用。若装配失败，释放已启动的执行子进程及其余依赖。
func New(ctx context.Context, cfg *conf.Config, opts ...app.Option) (*Handle, error) {
	a, err := app.New(ctx, cfg.App, opts...)
	if err != nil {
		return nil, err
	}
	h, err := Register(ctx, a, cfg)
	if err != nil {
		return nil, errors.Join(err, a.Close(context.WithoutCancel(ctx)))
	}
	return h, nil
}

// Register 把脚本服务及子进程登记到已有应用；宿主必须同时注册 WorkerCommand。
func Register(ctx context.Context, a *app.App, cfg *conf.Config) (*Handle, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("script: 获取执行程序: %w", err)
	}
	var lc net.ListenConfig
	return register(ctx, a, cfg, host{executable: exe, listen: lc.Listen})
}

type host struct {
	executable  string
	listen      func(context.Context, string, string) (net.Listener, error)
	productOpts []grpc.DialOption
}

func register(ctx context.Context, a *app.App, cfg *conf.Config, h host) (*Handle, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("script: 配置无效: %w", err)
	}
	if cfg.StrictSecrets() {
		if err := pkgconf.CheckSecrets(cfg, pkgconf.SecretPolicy{}); err != nil {
			return nil, err
		}
	}
	m, err := data.NewMetrics(a.Metrics(), a.Clock(), a.Logger(), cfg.Pool.Name, cfg.Exec.Slots)
	if err != nil {
		return nil, err
	}
	sources, err := sourceProvider(a, cfg, m, h.productOpts...)
	if err != nil {
		return nil, err
	}
	srv, err := grpcServer(a, cfg, m)
	if err != nil {
		return nil, err
	}
	pool, err := executor.Open(ctx, executor.Options{
		Clock: a.Clock(), Executable: h.executable,
		Slots: cfg.Exec.Slots, MemoryLimit: cfg.Worker.MemoryLimitBytes, Observer: m,
	})
	if err != nil {
		return nil, fmt.Errorf("script: 启动执行池: %w", err)
	}
	a.OnStop("script-workers", pool.Close)
	a.Health().Register(health.Func("script-workers", pool.Ready))
	usecase := biz.New(a.Clock(), sources, pool, m, limits(cfg), breaker(cfg))
	scriptv1.RegisterInternalServiceServer(srv.GRPC(), service.New(a.Clock(), usecase))
	ln, err := h.listen(ctx, "tcp", cfg.GRPC.Addr)
	if err != nil {
		return nil, fmt.Errorf("script: 监听 gRPC %s: %w", cfg.GRPC.Addr, err)
	}
	// 管理端口启动失败、组合应用在 Run 前退出时，监听器还没有交给 gRPC。
	a.OnStop("script-listener", func(context.Context) error {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			return err
		}
		return nil
	})
	a.Add(app.ComponentFunc("script-grpc", func(ctx context.Context) error { return srv.Serve(ctx, ln) }))
	return &Handle{app: a, addr: ln.Addr().String()}, nil
}

func limits(c *conf.Config) biz.Limits {
	return biz.Limits{
		Slots: c.Exec.Slots, PendingBatches: c.Exec.MaxPendingBatches, PendingBytes: c.Exec.MaxPendingBytes,
		TenantConcurrency: c.Tenant.MaxConcurrency, TenantQueued: c.Tenant.MaxQueued,
		TenantBytes: c.Tenant.MaxPendingBytes,
	}
}

func breaker(c *conf.Config) biz.BreakerOptions {
	b := c.Breaker
	return biz.BreakerOptions{
		ResourceConsecutive: b.ResourceConsecutive, ResourceRatio: b.ResourceRatio,
		ResourceMinSamples: b.ResourceMinSamples,
		FailureConsecutive: b.FailureConsecutive, Window: b.Window, OpenTimeout: b.OpenTimeout,
	}
}

func sourceProvider(a *app.App, cfg *conf.Config, m *data.Metrics, opts ...grpc.DialOption) (*data.Sources, error) {
	keys, err := cfg.SigningKeys()
	if err != nil {
		return nil, err
	}
	pt := cfg.PrincipalToken.PrincipalTokenConfig
	issuer, err := authn.NewPrincipalTokenIssuer(pt, keys, a.Clock(), idgen.V7{})
	if err != nil {
		return nil, fmt.Errorf("script: 创建内部令牌签发器: %w", err)
	}
	tokens, err := authn.NewServiceTokenSource(issuer, conf.Name, min(authn.DefaultServiceTokenRefreshBefore, pt.TTL/2))
	if err != nil {
		return nil, fmt.Errorf("script: 创建服务令牌源: %w", err)
	}
	if cfg.IsRulePool() {
		conn, err := grpcx.Dial(cfg.Rule, tokens, append(opts, grpc.WithDisableRetry())...)
		if err != nil {
			return nil, fmt.Errorf("script: 连接 rule: %w", err)
		}
		a.OnStop("rule", func(context.Context) error { return conn.Close() })
		client := rulev1.NewInternalServiceClient(conn)
		return data.NewRuleSources(a.Clock(), client, m, cfg.Cache.MaxEntries, cfg.Cache.MaxBytes), nil
	}
	pc, err := productclient.Dial(cfg.Product, tokens, opts...)
	if err != nil {
		return nil, fmt.Errorf("script: 连接 product: %w", err)
	}
	a.OnStop("product", pc.Close)
	return data.NewSources(a.Clock(), pc, m, cfg.Cache.MaxEntries, cfg.Cache.MaxBytes), nil
}

func grpcServer(a *app.App, cfg *conf.Config, m *data.Metrics) (*grpcx.Server, error) {
	pt := cfg.PrincipalToken
	keys, policies, err := authn.NewVerifierKeys(pt.Keys)
	if err != nil {
		return nil, err
	}
	v, err := authn.NewPrincipalTokenVerifier(pt.PrincipalTokenConfig, keys, a.Clock(), authn.WithKeyPolicies(policies))
	if err != nil {
		return nil, fmt.Errorf("script: 创建内部令牌校验器: %w", err)
	}
	return transport(a, cfg, m, v)
}

func transport(a *app.App, cfg *conf.Config, m *data.Metrics, v grpcx.TokenVerifier) (*grpcx.Server, error) {
	desc := scriptv1.InternalService_ServiceDesc
	methods := make([]string, 0, len(desc.Methods))
	for _, md := range desc.Methods {
		methods = append(methods, "/"+desc.ServiceName+"/"+md.MethodName)
	}
	users := authz.New(nil, authz.WithStrictServiceScopes(), authz.WithoutPlatformAdminBypass(),
		authz.WithClock(a.Clock()))
	az, err := authz.NewCallerAuthorizer(users, cfg.Internal.Callers, methods, m.InternalCall)
	if err != nil {
		return nil, fmt.Errorf("script: 创建内部调用白名单: %w", err)
	}
	for caller, method := range az.Series() {
		m.InitInternalCall(caller, method)
	}
	messages := errorx.NewCatalog()
	service.RegisterMessages(messages)
	authn.RegisterMessages(messages)
	return grpcx.NewServer(cfg.GRPC, grpcx.ServerDeps{
		Logger: a.Logger(), Registry: a.Metrics(), Health: a.Health(),
		Verifier: v, Authorizer: az, Catalog: messages, Domain: conf.Name + ".iot",
		TrustedClientInfoIssuers: []string{},
	})
}
