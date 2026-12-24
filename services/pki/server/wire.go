package server

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/pki/conf"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
	"github.com/linxin2429/Starling/services/pki/internal/data"
	"github.com/linxin2429/Starling/services/pki/internal/service"
)

const limiterCapacity = 10000

type wireCtx struct {
	app        *app.App
	cfg        *conf.Config
	infra      *infra
	grpc       *grpcx.Server
	store      *data.Store
	authorizer *authz.Authorizer
}

func wire(a *app.App, cfg *conf.Config, in *infra) (*wireCtx, error) {
	w := &wireCtx{app: a, cfg: cfg, infra: in}
	pager, err := pagination.NewPager(cfg.Pagination.Key, cfg.Pagination.PreviousKey)
	if err != nil {
		return nil, fmt.Errorf("pki: 分页: %w", err)
	}
	metrics, err := ratelimit.NewMetrics(a.Metrics())
	if err != nil {
		return nil, err
	}
	w.store, err = data.New(in.db, in.platform, in.kms, a.Clock(), in.metrics, caGuard(cfg.App))
	if err != nil {
		return nil, err
	}
	a.Health().Register(health.Func("pki-issuer", w.store.ChainReady))
	uc := biz.New(biz.Dependencies{
		Tx: w.store, Repo: w.store, Journal: w.store, CA: w.store, Clock: a.Clock(), IDs: idgen.V7{},
		Pager: pager.Codec(), DefaultValidity: cfg.DefaultValidity,
		Devices: data.NewDevices(in.device, cfg.Device.Timeout),
		Limiter: newTenantLimiter(metrics, "pki_sign", cfg.RateLimit, a.Clock()),
	})
	if err := w.newGRPC(); err != nil {
		return nil, err
	}
	svc := service.New(uc, a.Clock())
	pkiv1.RegisterDeviceCertificateServiceServer(w.grpc.GRPC(), svc)
	pkiv1.RegisterInternalServiceServer(w.grpc.GRPC(), svc)
	return w, nil
}

// newGRPC 创建 gRPC 服务端：内部令牌按 kid 策略校验（受众 iot-internal），鉴权器为调用方白名单包装器；
// 业务 span 拦截器追加在 grpcx 拦截器链之后（最内层）。
func (w *wireCtx) newGRPC() error {
	cfg := w.cfg
	verifier, err := authn.NewPrincipalTokenVerifier(cfg.PrincipalToken.PrincipalTokenConfig, w.infra.verifierKeys,
		w.app.Clock(), authn.WithKeyPolicies(w.infra.keyPolicies))
	if err != nil {
		return fmt.Errorf("pki: 创建内部令牌校验器: %w", err)
	}
	authzMetrics, err := authz.NewMetrics(w.app.Metrics())
	if err != nil {
		return err
	}
	w.authorizer = authz.New(w.infra.iam, authz.WithStrictServiceScopes(), authz.WithMetrics(authzMetrics),
		authz.WithClock(w.app.Clock()))
	az, err := newCallerAuthorizer(w.authorizer, cfg.Internal.Callers, w.infra.metrics)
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
	}, grpc.ChainUnaryInterceptor(newTracing(nil, w.infra.metrics).unary))
	if err != nil {
		return fmt.Errorf("pki: 创建 gRPC 服务端: %w", err)
	}
	return nil
}

// tenantLimiter 把进程内令牌桶适配为 biz.Limiter：按租户计数（每副本），超出返回 RATE_LIMITED（metadata retry_after_ms）。
type tenantLimiter struct {
	limiter ratelimit.Limiter
	limit   ratelimit.Limit
}

var _ biz.Limiter = (*tenantLimiter)(nil)

// newTenantLimiter 创建带指标的按租户限流器（iot_ratelimit_requests_total{limiter=name}）。
func newTenantLimiter(m *ratelimit.Metrics, name string, limit ratelimit.Limit, clk clock.Clock) *tenantLimiter {
	local := ratelimit.NewLocal(limiterCapacity, ratelimit.WithClock(clk))
	return &tenantLimiter{limiter: ratelimit.Instrument(local, m, name), limit: limit}
}

// Allow 实现 biz.Limiter。
func (l *tenantLimiter) Allow(ctx context.Context, tenantID uuid.UUID) error {
	res, err := ratelimit.Allow(ctx, l.limiter, tenantID.String(), l.limit)
	if err != nil {
		return fmt.Errorf("pki: 限流判定: %w", err)
	}
	return res.Err()
}
