package server

import (
	"context"
	"net/netip"

	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// noLimits 是一律放行的 service.RequestLimiter 测试替身（路由与网关的单测不依赖 Valkey）。
type noLimits struct{}

func (noLimits) AllowAnonymous(context.Context, biz.AnonymousClass, netip.Addr) error { return nil }

func (noLimits) AllowPrincipal(context.Context, *principal.Principal, *biz.AppRateLimit) error {
	return nil
}
