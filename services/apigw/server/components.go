package server

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
)

// components 返回 T1 自有的后台组件并登记就绪闸门（设计第 14 节「健康检查」）：/readyz 只包含「路由表已构建、JWKS 首次
// 拉取成功」。JWKS 由后台组件 RemoteJWKS.Run 立即拉取一次，之后按 refresh_interval 周期刷新。Valkey、NATS 与各后台组件
// （T2～T4 的消费者、广播、重建）都不计入就绪：失败只延迟对应组件，丢失与缺口在请求路径上 fail closed。
func components(w *wireCtx) []app.Component {
	in, routes := w.infra, w.routes
	var jwksReady atomic.Bool
	w.app.Health().Register(
		health.Func("routes", func(context.Context) error {
			if routes.Len() == 0 {
				return errors.New("路由表为空")
			}
			return nil
		}),
		// 首次拉取成功后保持就绪：之后的拉取失败由 RemoteJWKS 在 max_stale 内沿用旧数据，并由 IotApigwJWKSStale 告警。
		health.Func("jwks", func(ctx context.Context) error {
			if jwksReady.Load() {
				return nil
			}
			if _, err := in.jwks.JWKS(ctx); err != nil {
				return err
			}
			jwksReady.Store(true)
			return nil
		}),
	)
	return []app.Component{app.ComponentFunc("jwks", in.jwks.Run)}
}
