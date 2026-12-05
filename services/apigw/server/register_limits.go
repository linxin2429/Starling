package server

import (
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// registerLimits 是分层限流与幂等的装配钩子（设计第 5.5、8.6 节，D9、D10）：
//
//   - 限流：IP、匿名（登录类 / 刷新类）、租户、用户、应用各一层（Valkey GCRA + 进程内降级 + 指标，共用 T3 注册的
//     iot_ratelimit_requests_total）；IP 层挂在 HTTP 链（认证之前），其余由认证中间件调用；
//   - 幂等：幂等记录（Valkey 单键 Lua）与两级字节预算，中间件挂在认证之后、代租户审计之前。
//
// 不返回后台组件：两者都只在请求路径上访问 Valkey，不可用时限流降级、幂等返回 503。
func registerLimits(w *wireCtx) ([]app.Component, error) {
	a, cfg, in := w.app, w.cfg, w.infra
	rlm, err := w.rateLimitMetrics()
	if err != nil {
		return nil, err
	}
	layers, err := data.NewRateLimits(in.cache.UniversalClient, rlm, in.metrics, a.Clock(), layerConfig(w))
	if err != nil {
		return nil, err
	}
	rl := cfg.RateLimit
	limits, err := biz.NewRateLimits(layers, biz.RateLimitConfig{
		IP: bizLimit(rl.IP), AnonymousIP: bizLimit(rl.AnonymousIP), AnonymousRefreshIP: bizLimit(rl.AnonymousRefreshIP),
		Tenant: bizLimit(rl.Tenant), User: bizLimit(rl.User), AppDefault: bizLimit(rl.AppDefault),
	})
	if err != nil {
		return nil, err
	}
	store, err := data.NewIdempotencyStore(in.cache.UniversalClient, in.metrics)
	if err != nil {
		return nil, err
	}
	ic := cfg.Idempotency
	budget, err := data.NewIdempotencyBudget(in.cache.UniversalClient, in.metrics, data.IdempotencyBudgetConfig{
		TenantBytes: ic.TenantBudget, GlobalBytes: ic.GlobalBudget, TTL: ic.TTL,
	})
	if err != nil {
		return nil, err
	}
	uc, err := biz.NewIdempotency(store, budget, in.metrics, a.Clock(), biz.IdempotencyConfig{
		TTL: ic.TTL, MaxResponseBytes: ic.MaxResponseBytes,
	})
	if err != nil {
		return nil, err
	}
	idem, err := service.NewIdempotency(uc, w.errors, a.Logger())
	if err != nil {
		return nil, err
	}
	w.stages.ipLimit = service.IPRateLimit(limits, w.errors)
	w.stages.limiter = limits
	w.stages.idempotency = idem.Middleware
	return nil, nil
}

// bizLimit 把配置中的限流规则转换为 biz 的值类型。
func bizLimit(l ratelimit.Limit) biz.Limit {
	return biz.Limit{Rate: l.Rate, Burst: l.Burst, Period: l.Period}
}
