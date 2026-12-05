package server

import (
	"context"
	"net/netip"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// registerLimits 是分层限流与幂等的装配钩子（T4 替换，设计第 5.5、8.6 节）。T1 的桩为空操作：不限流，
// 不挂 IP 层限流与幂等中间件。
func registerLimits(w *wireCtx) ([]app.Component, error) {
	w.stages.limiter = noLimits{}
	return nil, nil
}

// noLimits 是 service.RequestLimiter 的空操作桩。
type noLimits struct{}

// AllowAnonymous 实现 service.RequestLimiter：一律放行。
func (noLimits) AllowAnonymous(context.Context, biz.AnonymousClass, netip.Addr) error { return nil }

// AllowPrincipal 实现 service.RequestLimiter：一律放行。
func (noLimits) AllowPrincipal(context.Context, *principal.Principal, *biz.AppRateLimit) error {
	return nil
}
