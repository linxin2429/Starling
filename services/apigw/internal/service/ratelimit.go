package service

import (
	"context"
	"net/http"
	"net/netip"

	"github.com/linxin2429/Starling/pkg/httpx"
)

// IPLimiter 是认证之前按客户端 IP 的限流（biz.RateLimits 实现）：超限返回 RATE_LIMITED（带 retry_after_ms）。
type IPLimiter interface {
	AllowIP(ctx context.Context, client netip.Addr) error
}

// IPRateLimit 是 HTTP 链中的 IP 层限流（设计第 4 节管线第 7 步、第 8.6 节）：对全部北向请求（含 JWKS、文档与 404）按
// ClientIP 还原的客户端 IP 限流，超限以统一错误体返回 429 与 Retry-After，不进入后续处理。须挂在 ClientIP 之后。
func IPRateLimit(l IPLimiter, ew httpx.ErrorWriter) httpx.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := l.AllowIP(r.Context(), httpx.ClientAddrFrom(r.Context())); err != nil {
				ew.Write(w, r, err)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
