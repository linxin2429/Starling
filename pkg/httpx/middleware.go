package httpx

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/log"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
)

// HeaderRequestID 是请求 ID 的 HTTP 头。
const HeaderRequestID = "X-Request-Id"

// Middleware 是 HTTP 中间件。
type Middleware func(http.Handler) http.Handler

// Chain 依次包装中间件，第一个为最外层。
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

type requestIDKey struct{}

// RequestIDFrom 返回 context 中的请求 ID。
func RequestIDFrom(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// RequestID 读取或生成请求 ID，写回响应头并加入日志字段。
// 外部传入的 ID 仅接受不超过 64 字节的可打印 ASCII，防止日志注入。
func RequestID() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id := r.Header.Get(HeaderRequestID)
			if !validRequestID(id) {
				id = idgen.NewString()
			}
			w.Header().Set(HeaderRequestID, id)
			ctx := context.WithValue(r.Context(), requestIDKey{}, id)
			ctx = log.WithFields(ctx, slog.String(log.KeyRequestID, id))
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func validRequestID(id string) bool {
	if id == "" || len(id) > 64 {
		return false
	}
	for _, c := range id {
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

// Recover 捕获 panic，记录现场并返回 500；http.ErrAbortHandler 按标准库约定继续向上抛出。
func Recover(logger *slog.Logger, ew ErrorWriter) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer recoverPanic(logger, ew, w, r)
			next.ServeHTTP(w, r)
		})
	}
}

func recoverPanic(logger *slog.Logger, ew ErrorWriter, w http.ResponseWriter, r *http.Request) {
	p := recover()
	if p == nil {
		return
	}
	if err, ok := p.(error); ok && errors.Is(err, http.ErrAbortHandler) {
		panic(p)
	}
	logger.ErrorContext(r.Context(), "HTTP 处理发生 panic", "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
	ew.Write(w, r, errorx.Internal(errorx.ReasonInternal, "服务内部错误"))
}

// statusRecorder 记录响应状态码与字节数。
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	n, err := s.ResponseWriter.Write(b)
	s.bytes += int64(n)
	return n, err
}

// Unwrap 支持 http.ResponseController 访问底层 ResponseWriter（Flush、Hijack 等）。
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

func (s *statusRecorder) code() int {
	if s.status == 0 {
		return http.StatusOK
	}
	return s.status
}

// AccessLog 记录访问日志：5xx 为 Error，4xx 为 Warn，其余为 successLevel。
// 对外网关（apigw）应传 slog.LevelInfo 保留完整访问日志；内部高频接口可传 slog.LevelDebug。
func AccessLog(logger *slog.Logger, successLevel slog.Level) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			rec := &statusRecorder{ResponseWriter: w}
			next.ServeHTTP(rec, r)
			attrs := []any{
				"method", r.Method, "path", r.URL.Path, "route", routeOf(r), "status", rec.code(),
				"bytes", rec.bytes, "duration_ms", time.Since(start).Milliseconds(),
				"remote", r.RemoteAddr, "user_agent", r.UserAgent(),
			}
			switch {
			case rec.code() >= http.StatusInternalServerError:
				logger.ErrorContext(r.Context(), "HTTP 请求失败", attrs...)
			case rec.code() >= http.StatusBadRequest:
				logger.WarnContext(r.Context(), "HTTP 请求被拒绝", attrs...)
			default:
				logger.Log(r.Context(), successLevel, "HTTP 请求", attrs...)
			}
		})
	}
}

// routeHolder 允许内层处理器（如 grpc-gateway）回填路由模板，供日志与指标使用。
type routeHolder struct{ v atomic.Value }

type routeKey struct{}

// routeUnmatched 是未匹配到路由模板时的 route 取值。
const routeUnmatched = "unmatched"

// SetRoute 记录当前请求匹配到的路由模板（如 /api/v1/devices/{id}）。
func SetRoute(ctx context.Context, route string) {
	if h, ok := ctx.Value(routeKey{}).(*routeHolder); ok {
		h.v.Store(route)
	}
}

// withRouteHolder 确保请求 context 中有路由模板容器：Tracing 与 Metrics 共用同一个，先执行者创建。
func withRouteHolder(ctx context.Context) context.Context {
	if _, ok := ctx.Value(routeKey{}).(*routeHolder); ok {
		return ctx
	}
	return context.WithValue(ctx, routeKey{}, &routeHolder{})
}

func routeOf(r *http.Request) string {
	if r.Pattern != "" {
		return r.Pattern
	}
	if h, ok := r.Context().Value(routeKey{}).(*routeHolder); ok {
		if v, ok := h.v.Load().(string); ok && v != "" {
			return v
		}
	}
	return routeUnmatched
}

// Metrics 记录 RED 指标：iot_http_requests_total 与 iot_http_request_duration_seconds。
// route 标签取路由模板（低基数），不使用原始路径。
func Metrics(reg prometheus.Registerer, server string) (Middleware, error) {
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "http", Name: "requests_total",
		Help: "HTTP 请求总数。", ConstLabels: prometheus.Labels{"server": server},
	}, []string{"method", "route", "code"})
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: "http", Name: "request_duration_seconds",
		Help: "HTTP 请求耗时（秒）。", ConstLabels: prometheus.Labels{"server": server},
		Buckets: metrics.DurationBuckets,
	}, []string{"method", "route"})
	if err := reg.Register(requests); err != nil {
		return nil, fmt.Errorf("httpx: 注册指标: %w", err)
	}
	if err := reg.Register(duration); err != nil {
		return nil, fmt.Errorf("httpx: 注册指标: %w", err)
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ctx := withRouteHolder(r.Context())
			r = r.WithContext(ctx)
			rec := &statusRecorder{ResponseWriter: w}
			next.ServeHTTP(rec, r)
			route := routeOf(r)
			metrics.AddCtx(ctx, requests.WithLabelValues(r.Method, route, strconv.Itoa(rec.code())), 1)
			metrics.ObserveCtx(ctx, duration.WithLabelValues(r.Method, route), time.Since(start).Seconds())
		})
	}, nil
}

// Tracing 为请求创建服务端 span（W3C TraceContext 透传），span 名为「方法 + 路由模板」（OBS-40）。
//
// 路由模板由内层处理器匹配后经 SetRoute 回填，span 开始时尚未确定，因此在内层返回后更新
// span 名称并设置 http.route 属性。目前只有 grpc-gateway（GatewayOptions）会自动回填；
// 标准库 http.ServeMux 只把 r.Pattern 写到传给最内层处理器的请求副本上，外层中间件看不到，
// 此时需由路由处理器自行调用 SetRoute(r.Context(), r.Pattern)，否则 span 名为「方法 unmatched」、
// route 指标标签为 unmatched。Tracing 应位于 Metrics、AccessLog 之外，
// 推荐顺序为 RequestID → Tracing → Metrics → AccessLog → Recover：这样 HTTP 指标能附带 trace_id exemplar，
// 访问日志也带有 trace_id。
//
// opts 透传给 otelhttp（例如测试中用 otelhttp.WithTracerProvider 注入 TracerProvider）。
func Tracing(operation string, opts ...otelhttp.Option) Middleware {
	return func(next http.Handler) http.Handler {
		named := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r)
			route := routeOf(r)
			span := trace.SpanFromContext(r.Context())
			span.SetName(r.Method + " " + route)
			if route != routeUnmatched {
				span.SetAttributes(semconv.HTTPRoute(route))
			}
		})
		h := otelhttp.NewHandler(named, operation, append([]otelhttp.Option{otelhttp.WithSpanNameFormatter(
			func(_ string, r *http.Request) string { return r.Method + " " + routeOf(r) })}, opts...)...)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.ServeHTTP(w, r.WithContext(withRouteHolder(r.Context())))
		})
	}
}

// BodyLimit 限制请求体大小（字节）。
func BodyLimit(n int64) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, n)
			next.ServeHTTP(w, r)
		})
	}
}

// SecurityHeaders 设置 API 响应的安全头。
func SecurityHeaders() Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h := w.Header()
			h.Set("X-Content-Type-Options", "nosniff")
			h.Set("X-Frame-Options", "DENY")
			h.Set("Referrer-Policy", "no-referrer")
			h.Set("Cache-Control", "no-store")
			next.ServeHTTP(w, r)
		})
	}
}

// CORSConfig 是跨域配置。
type CORSConfig struct {
	// AllowedOrigins 为允许的来源；"*" 表示任意（此时不允许携带凭据）。
	AllowedOrigins []string `koanf:"allowed_origins"`
	// AllowedHeaders 为允许的请求头。
	AllowedHeaders []string `koanf:"allowed_headers"`
	// AllowCredentials 为 true 时允许携带 Cookie / Authorization。
	AllowCredentials bool `koanf:"allow_credentials"`
	// MaxAge 为预检结果缓存时间。
	MaxAge time.Duration `koanf:"max_age"`
}

// corsPolicy 是解析后的跨域策略。
type corsPolicy struct {
	cfg      CORSConfig
	allowAll bool
	allowed  map[string]bool
	headers  string
}

func newCORSPolicy(cfg CORSConfig) corsPolicy {
	p := corsPolicy{cfg: cfg, allowed: map[string]bool{}, headers: strings.Join(cfg.AllowedHeaders, ", ")}
	for _, o := range cfg.AllowedOrigins {
		p.allowAll = p.allowAll || o == "*"
		p.allowed[strings.ToLower(o)] = true
	}
	if p.headers == "" {
		p.headers = "Authorization, Content-Type, Accept-Language, Idempotency-Key, X-Request-Id"
	}
	return p
}

func (p corsPolicy) permits(origin string) bool {
	return origin != "" && (p.allowAll || p.allowed[strings.ToLower(origin)])
}

// writeHeaders 写入跨域响应头；预检请求返回 true 表示已处理完毕。
func (p corsPolicy) writeHeaders(w http.ResponseWriter, r *http.Request, origin string) bool {
	h := w.Header()
	h.Add("Vary", "Origin")
	if p.allowAll && !p.cfg.AllowCredentials {
		h.Set("Access-Control-Allow-Origin", "*")
	} else {
		h.Set("Access-Control-Allow-Origin", origin)
	}
	if p.cfg.AllowCredentials {
		h.Set("Access-Control-Allow-Credentials", "true")
	}
	h.Set("Access-Control-Expose-Headers", HeaderRequestID)
	if r.Method != http.MethodOptions || r.Header.Get("Access-Control-Request-Method") == "" {
		return false
	}
	h.Set("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
	h.Set("Access-Control-Allow-Headers", p.headers)
	if p.cfg.MaxAge > 0 {
		h.Set("Access-Control-Max-Age", strconv.Itoa(int(p.cfg.MaxAge.Seconds())))
	}
	w.WriteHeader(http.StatusNoContent)
	return true
}

// CORS 处理跨域请求与预检。
func CORS(cfg CORSConfig) Middleware {
	policy := newCORSPolicy(cfg)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			origin := r.Header.Get("Origin")
			if policy.permits(origin) && policy.writeHeaders(w, r, origin) {
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
