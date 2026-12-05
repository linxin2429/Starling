package service

import (
	"context"
	"net/http"
	"time"

	"github.com/linxin2429/Starling/pkg/httpx"
)

// clientControlledHeaders 是客户端试图控制网关行为的请求头：截止时间由 gateway.request_timeout 决定（不采用 Grpc-Timeout），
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
