package server

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/iam/conf"
)

// JWKSPath 是用户令牌公钥集的路径（apigw 用 authn.RemoteJWKS 拉取，并在北向同路径公开）。
const JWKSPath = "/.well-known/jwks.json"

// jwksMaxAge 是 JWKS 响应的缓存时长（设计第 9.3 节）。
const jwksMaxAge = 5 * time.Minute

// newHTTPServer 创建 iam 的 HTTP 服务端：只提供 JWKS，外层为平台标准中间件链。
func newHTTPServer(cfg *conf.Config, a *app.App, keys *authn.KeySet) (*httpx.Server, error) {
	mux := http.NewServeMux()
	mux.Handle("GET "+JWKSPath, httpx.ServeMuxRoute(authn.JWKSHandler(keys, jwksMaxAge)))
	ew := httpx.ErrorWriter{Domain: conf.Name + ".iot"}
	metricsMW, err := httpx.Metrics(a.Metrics(), "http")
	if err != nil {
		return nil, err
	}
	handler := httpx.Chain(mux,
		httpx.RequestID(),
		httpx.Tracing(conf.Name),
		metricsMW,
		httpx.AccessLog(a.Logger(), slog.LevelDebug),
		httpx.Recover(a.Logger(), ew),
		httpx.SecurityHeaders(),
		httpx.BodyLimit(1<<10),
	)
	return httpx.NewServer("http", cfg.HTTP, handler, a.Logger()), nil
}
