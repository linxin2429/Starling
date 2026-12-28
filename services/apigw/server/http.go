package server

import (
	"log/slog"
	"net/http"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/propagation"

	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/service"
)

// northboundBuckets 是北向 HTTP 耗时 histogram 的桶（秒，设计第 11 节）。
// 保留 1 秒桶供延迟 SLO 使用。每个 method 13 条序列（OBS-12）。
var northboundBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}

// syncWaitRoutes 的耗时由设备应答主导，跳过耗时直方图，仍按路由与状态码统计请求。
func syncWaitRoutes() []string {
	return []string{"/api/v1/{device=devices/*}:fetchProperties", "/api/v1/{device=devices/*}:invokeService"}
}

// 新增的 214 条路由使独立计数超过 OBS-12。只对已登记的分组归并标签，保留 HTTP 状态码及原有 SLO。
func requestRouteGroups(routes *biz.RouteTable) map[string]string {
	groups := make(map[string]string)
	for _, r := range routes.Routes() {
		if r.RequestGroup != "" {
			groups[r.Template] = r.RequestGroup
		}
	}
	return groups
}

// newHTTPServer 创建北向 HTTP 服务端（设计第 4 节请求处理管线，httpx.Chain 第一个为最外层）：
// RequestID → Tracing（只续接 traceparent，不续接客户端的 baggage）→ Metrics → AccessLog（不采样，INFO）→ Recover →
// SecurityHeaders → CORS → ClientIP → IP 层限流（T4）→ BodyLimit → Deadline → ServeMux。
func newHTTPServer(w *wireCtx) (*httpx.Server, error) {
	a, cfg, ew := w.app, w.cfg, w.errors
	trusted, err := httpx.ParseTrustedProxies(cfg.Gateway.TrustedProxies)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle(service.JWKSPath, service.JWKSHandler(w.infra.jwks, cfg.JWKSMaxAge, ew))
	mux.Handle("/api/", w.gateway)
	if w.stages.docs != nil {
		if err := w.stages.docs(mux); err != nil {
			return nil, err
		}
	}
	mux.Handle("/", service.NotFound(ew))

	// 耗时 histogram 的 route 固定为 "*"（附录 A G-N-6 方案 b）：网关承载全部后端的北向路由，按路由区分会随接入的服务
	// 增长并超过 OBS-12。按 RPC 的延迟由各后端的 grpc_server_handling_seconds 提供。
	metricsMW, err := httpx.Metrics(a.Metrics(), "api", httpx.WithDurationBuckets(northboundBuckets),
		httpx.WithRequestRouteGroups(requestRouteGroups(w.routes)),
		httpx.WithDurationRouteWildcard(), httpx.WithDurationSkipRoutes(syncWaitRoutes()...))
	if err != nil {
		return nil, err
	}
	mws := []httpx.Middleware{
		httpx.RequestID(),
		httpx.Tracing(conf.Name, otelhttp.WithPropagators(propagation.TraceContext{})),
		metricsMW,
		httpx.AccessLog(a.AccessLogger(), slog.LevelInfo),
		httpx.Recover(a.Logger(), ew),
		httpx.SecurityHeaders(),
		httpx.CORS(cfg.Gateway.CORS),
		httpx.ClientIP(trusted),
	}
	if w.stages.ipLimit != nil {
		mws = append(mws, w.stages.ipLimit)
	}
	mws = append(mws, httpx.BodyLimit(cfg.Gateway.MaxBodyBytes), service.Deadline(cfg.MaxRequestTimeout()))
	return httpx.NewServer("api", cfg.HTTP, httpx.Chain(mux, mws...), a.Logger()), nil
}
