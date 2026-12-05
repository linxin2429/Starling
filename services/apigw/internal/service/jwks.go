package service

import (
	"net/http"
	"time"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// JWKSPath 是北向发布的用户令牌公钥集路径（与 iam 相同，设计第 8.1 节）。
const JWKSPath = "/.well-known/jwks.json"

// JWKSHandler 返回北向 /.well-known/jwks.json 的处理器：内容取自 RemoteJWKS 的缓存（不反向代理 iam），
// 响应带 Cache-Control: public, max-age；非 GET / HEAD 为 METHOD_NOT_ALLOWED，JWKS 不可用为 UNAVAILABLE 并带
// Retry-After: 1（设计第 8.4 节）。回填路由模板，指标与追踪的 route 为 JWKSPath。
func JWKSHandler(rj *authn.RemoteJWKS, maxAge time.Duration, ew httpx.ErrorWriter) http.Handler {
	onError := func(w http.ResponseWriter, r *http.Request, err error) {
		if errorx.CodeOf(err) == errorx.CodeUnavailable {
			err = errorx.From(err).WithMetadata(biz.MetadataRetryAfterSeconds, "1")
		}
		ew.Write(w, r, err)
	}
	h := authn.RemoteJWKSHandler(rj, maxAge, onError)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		httpx.SetRoute(r.Context(), JWKSPath)
		h.ServeHTTP(w, r)
	})
}
