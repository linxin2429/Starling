package service

import (
	"context"
	"net/http"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"

	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// clientControlledHeaders 是客户端试图控制网关行为的请求头：截止时间由后端配置决定（不采用 Grpc-Timeout），
// 请求方法不可改写（方法覆盖已由 httpx.GatewayOptions 禁用，这里一并删除，设计第 8.3 节）。
var clientControlledHeaders = []string{"Grpc-Timeout", "X-Http-Method-Override"}

// Deadline 删除客户端的 Grpc-Timeout 与方法覆盖头，并为请求设置 timeout 截止时间；截止时间经 gRPC 全链路传递，
// 后端未在截止时间内返回时响应 504 TIMEOUT。
func Deadline(timeout time.Duration) httpx.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			r2 := r.WithContext(ctx)
			r2.Header = r.Header.Clone()
			for _, h := range clientControlledHeaders {
				r2.Header.Del(h)
			}
			next.ServeHTTP(w, r2)
		})
	}
}

type matchedRouteKey struct{}

// BackendDeadline 在匹配路由之后、认证之前按后端缩短截止时间。认证、限流、幂等与转码共享该预算。
func BackendDeadline(routes *biz.RouteTable, timeouts map[string]time.Duration,
	ew httpx.ErrorWriter,
) runtime.Middleware {
	return func(next runtime.HandlerFunc) runtime.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request, params map[string]string) {
			route, ok := routes.Lookup(r.Method, httpx.GatewayRoute(r.Context()))
			timeout := timeouts[route.Backend]
			if !ok || timeout <= 0 {
				ew.Write(w, r, biz.ErrRouteMissing)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			ctx = context.WithValue(ctx, matchedRouteKey{}, route)
			next(w, r.WithContext(ctx), params)
		}
	}
}
