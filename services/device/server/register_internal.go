package server

import (
	"fmt"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// registerInternal 装配内部接口 InternalService（设计第 6.5、6.7、6.11、6.12 节）：计数、认证上下文与设备身份是点查询，
// 使用内部池（internalTx，与北向查询、消费者隔离）；设备集合解析使用查询池（queryTx，语句超时 query.statement_timeout）
// 与按租户的 targets 并发，分页令牌用同一签名密钥另建 1000 / 1000 的 Codec。调用方白名单由 authorizer.go 的鉴权器按
// internal.callers 判定并计数。
func registerInternal(w *wireCtx) ([]app.Component, error) {
	count := biz.NewInternalCountUsecase(biz.InternalCountDeps{
		Tx: w.internalTx, Counter: data.NewProductDeviceCounter(w.internalData),
	})
	secrets, err := data.NewDeviceSecrets(w.envelope)
	if err != nil {
		return nil, err
	}
	internalMetrics, err := data.NewInternalMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	deviceMetrics, err := data.NewDeviceMetrics(w.app.Metrics(), w.metrics)
	if err != nil {
		return nil, err
	}
	authRepo := data.NewAuthContextRepo(w.internalData)
	auth := biz.NewInternalAuthUsecase(biz.InternalAuthDeps{
		Tx: w.internalTx, Products: w.products, Repo: authRepo, Secrets: secrets,
		Metrics:  internalMetrics,
		Topology: authRepo,
	})
	identity := biz.NewInternalIdentityUsecase(biz.InternalIdentityDeps{
		Tx: w.internalTx, Products: w.products, Scope: w.scope, Repo: data.NewIdentityRepo(w.internalData),
	})
	targets := biz.NewInternalTargetsUsecase(biz.InternalTargetsDeps{
		Current: w.infra.iam, QueryTx: w.queryTx, Scope: w.scope,
		QueryLimiter: w.queryLimiter, Targets: data.NewTargetRepo(w.queryData),
		Groups: data.NewGroupRepo(w.queryData, w.metrics), FilterRefs: data.NewFilterRefRepo(w.queryData),
		Metrics: deviceMetrics,
	})
	targetPager, err := pagination.NewPager(w.cfg.Pagination.Key, w.cfg.Pagination.PreviousKey,
		pagination.WithPageSizeLimits(biz.MaxTargetsPageSize, biz.MaxTargetsPageSize))
	if err != nil {
		return nil, fmt.Errorf("device: %w", err)
	}
	security, worker, err := newSecurityWorker(w)
	if err != nil {
		return nil, err
	}
	limits := w.cfg.Registration
	guard, err := data.NewRegistrationGuard(w.infra.cache, limits.PerIP, limits.PerProduct)
	if err != nil {
		return nil, err
	}
	registration := biz.NewRegistrationUsecase(w.clock, guard, data.NewRegistrationVerifier(w.infra.product))
	devicev1.RegisterInternalServiceServer(w.grpc.GRPC(),
		service.NewInternalService(count, auth, targets, identity, targetPager.Codec(), service.RuleDeps{
			Clock: w.clock, Security: security,
			Scope: biz.NewRuleScopeUsecase(w.queryTx, data.NewScopeReader(w.queryData), w.queryLimiter),
		}, registration))
	return []app.Component{worker}, nil
}
