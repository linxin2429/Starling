package httpx

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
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

// logAttrsKey 是访问日志字段容器在 context 中的键。
type logAttrsKey struct{}

// logAttrs 收集内层处理器追加的访问日志字段（并发安全）。
type logAttrs struct {
	mu    sync.Mutex
	attrs []slog.Attr
}

// AddLogAttrs 向当前请求的访问日志追加字段（如 apigw 的 client_ip、principal_type、auth）。
// ctx 须来自 AccessLog 之内的请求；没有 AccessLog 时忽略。
func AddLogAttrs(ctx context.Context, attrs ...slog.Attr) {
	h, ok := ctx.Value(logAttrsKey{}).(*logAttrs)
	if !ok || len(attrs) == 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.attrs = append(h.attrs, attrs...)
}

func (h *logAttrs) snapshot() []slog.Attr {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.attrs)
}

// AccessLog 记录访问日志：5xx 为 Error「HTTP 请求失败」；401、403 为 Warn、其余 4xx 为 Info「HTTP 请求被拒绝」；
// 其余为 successLevel「HTTP 请求」。除固定字段外，还输出内层经 AddLogAttrs 追加的字段（ErrorWriter 追加 error_reason）。
// 对外网关（apigw）应传 slog.LevelInfo 与不采样的日志器（app.AccessLogger）保留完整访问日志（LOG-71）；
// 内部高频接口可传 slog.LevelDebug。
func AccessLog(logger *slog.Logger, successLevel slog.Level) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			holder := &logAttrs{}
			ctx := context.WithValue(withRouteHolder(r.Context()), logAttrsKey{}, holder)
			req := r.WithContext(ctx)
			rec := &statusRecorder{ResponseWriter: w}
			next.ServeHTTP(rec, req)
			code := rec.code()
			attrs := append([]slog.Attr{
				slog.String("method", req.Method), slog.String("path", req.URL.Path),
				slog.String("route", routeOf(req)), slog.Int("status", code), slog.Int64("bytes", rec.bytes),
				slog.Int64("duration_ms", time.Since(start).Milliseconds()),
				slog.String("remote", req.RemoteAddr), slog.String("user_agent", req.UserAgent()),
			}, holder.snapshot()...)
			level, msg := successLevel, "HTTP 请求"
			switch {
			case code >= http.StatusInternalServerError:
				level, msg = slog.LevelError, "HTTP 请求失败"
			case code == http.StatusUnauthorized || code == http.StatusForbidden:
				level, msg = slog.LevelWarn, "HTTP 请求被拒绝"
			case code >= http.StatusBadRequest:
				level, msg = slog.LevelInfo, "HTTP 请求被拒绝"
			}
			logger.LogAttrs(ctx, level, msg, attrs...)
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

// ServeMuxRoute 包装注册到 [http.ServeMux] 的处理器，向外层追踪、指标和访问日志回填路由模板。
// 匹配后只取登记模式中的路径，去掉可选的方法与主机，保留请求原有的 Pattern 与路径参数。
//
//	mux.Handle("GET /items/{id}", httpx.ServeMuxRoute(handler))
func ServeMuxRoute(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if i := strings.IndexByte(r.Pattern, '/'); i >= 0 {
			SetRoute(r.Context(), r.Pattern[i:])
		}
		next.ServeHTTP(w, r)
	})
}

// withRouteHolder 确保追踪、指标与访问日志共用一个路由模板容器，先执行者创建。
func withRouteHolder(ctx context.Context) context.Context {
	if _, ok := ctx.Value(routeKey{}).(*routeHolder); ok {
		return ctx
	}
	return context.WithValue(ctx, routeKey{}, &routeHolder{})
}

func routeOf(r *http.Request) string {
	// 未复制请求时仍能读到完整的 Pattern，优先使用处理器回填的路径，避免方法重复。
	if h, ok := r.Context().Value(routeKey{}).(*routeHolder); ok {
		if v, ok := h.v.Load().(string); ok && v != "" {
			return v
		}
	}
	if r.Pattern != "" {
		return r.Pattern
	}
	return routeUnmatched
}

// MetricsOption 定制 Metrics。
type MetricsOption func(*metricsOptions)

type metricsOptions struct {
	buckets []float64
	custom  bool // 调用方显式指定了桶（含 nil / 空），需校验
	// durationRoute 非空时为耗时 histogram 的 route 固定取值（WithDurationRouteWildcard）
	durationRoute string
	skipDuration  []string
	requestGroups map[string]string
}

// WithRequestRouteGroups 仅将 iot_http_requests_total 的指定路由模板归入固定标签（OBS-12）。
// 键和值须来自启动时的路由登记。未指定的模板、耗时采样、日志与追踪均维持原行为。
func WithRequestRouteGroups(groups map[string]string) MetricsOption {
	return func(o *metricsOptions) { o.requestGroups = maps.Clone(groups) }
}

// RouteWildcard 是 WithDurationRouteWildcard 时耗时 histogram 的 route 取值。
const RouteWildcard = "*"

// WithDurationRouteWildcard 使 iot_http_request_duration_seconds 不按路由区分：route 标签保留、取值固定为
// RouteWildcard（"*"），序列数只随 method 增长。用于承载大量路由的入口（apigw，G-N-6 方案 b），按 RPC 的延迟由
// 后端的 grpc_server_handling_seconds 提供。标签名集合与帮助文本不变，因此与按路由取值的入口共用一个 Registry
// （allinone）时仍能同时注册。请求计数的分组由 WithRequestRouteGroups 独立控制。
func WithDurationRouteWildcard() MetricsOption {
	return func(o *metricsOptions) { o.durationRoute = RouteWildcard }
}

// WithDurationSkipRoutes 跳过指定路由模板的耗时直方图采样。用于耗时由外部设备决定的路由，
// iot_http_requests_total 仍计数。先按完整模板匹配，再应用 WithDurationRouteWildcard。
func WithDurationSkipRoutes(routes ...string) MetricsOption {
	return func(o *metricsOptions) { o.skipDuration = slices.Clone(routes) }
}

// durationHelp 是 iot_http_request_duration_seconds 的帮助文本。它不含具体桶值：client_golang 要求同一
// Registry 内同名指标的帮助文本一致，默认桶与自定义桶的入口（allinone 中共用一个 Registry）才能共存。
const durationHelp = "HTTP 请求耗时（秒）。桶默认为标准 metrics.DurationBuckets；截止时间较短、路由较多的入口（如 apigw）" +
	"可经 WithDurationBuckets 改用自定义桶控制序列数（OBS-12），具体桶见各 server 的 le 标签。"

// WithDurationBuckets 指定 iot_http_request_duration_seconds 的桶（须严格递增，nil 或空切片返回错误），
// 替代标准的 metrics.DurationBuckets。用于截止时间较短、路由较多的入口（如 apigw）控制序列数（OBS-12）；
// 帮助文本固定说明入口可使用自定义桶（OBS-14），不含具体桶值，同一 Registry 内不同入口才能共存。
func WithDurationBuckets(buckets []float64) MetricsOption {
	return func(o *metricsOptions) { o.buckets = slices.Clone(buckets); o.custom = true }
}

func strictlyIncreasing(b []float64) bool {
	if len(b) == 0 {
		return false
	}
	for i := 1; i < len(b); i++ {
		if b[i] <= b[i-1] {
			return false
		}
	}
	return true
}

// methodLabel 把请求方法归一到已知方法集合，集合外记为 OTHER，保证 method 标签有界（OBS-10）。
func methodLabel(method string) string {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodConnect, http.MethodOptions, http.MethodTrace:
		return method
	default:
		return "OTHER"
	}
}

// Metrics 记录 RED 指标：iot_http_requests_total 与 iot_http_request_duration_seconds。
// route 标签取路由模板（低基数），不使用原始路径（耗时 histogram 可经 WithDurationRouteWildcard 固定为 "*"）；
// method 标签归一到已知方法集合（集合外为 OTHER）。
func Metrics(reg prometheus.Registerer, server string, opts ...MetricsOption) (Middleware, error) {
	var o metricsOptions
	for _, opt := range opts {
		opt(&o)
	}
	if !o.custom {
		o.buckets = metrics.DurationBuckets
	} else if !strictlyIncreasing(o.buckets) {
		return nil, errors.New("httpx: 耗时指标的桶不能为空且必须严格递增")
	}
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "http", Name: "requests_total",
		Help: "HTTP 请求总数。", ConstLabels: prometheus.Labels{"server": server},
	}, []string{"method", "route", "code"})
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metrics.Namespace, Subsystem: "http", Name: "request_duration_seconds",
		Help: durationHelp, ConstLabels: prometheus.Labels{"server": server},
		Buckets: o.buckets,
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
			route, method := routeOf(r), methodLabel(r.Method)
			group := cmp.Or(o.requestGroups[route], route)
			metrics.AddCtx(ctx, requests.WithLabelValues(method, group, strconv.Itoa(rec.code())), 1)
			if slices.Contains(o.skipDuration, route) {
				return
			}
			durationRoute := route
			if o.durationRoute != "" {
				durationRoute = o.durationRoute
			}
			metrics.ObserveCtx(ctx, duration.WithLabelValues(method, durationRoute), time.Since(start).Seconds())
		})
	}, nil
}

// Tracing 为请求创建服务端 span（W3C TraceContext 透传），span 名为「方法 + 路由模板」（OBS-40）。
//
// 路由模板由内层处理器匹配后经 SetRoute 回填，span 开始时尚未确定，因此在内层返回后更新
// span 名称并设置 http.route 属性。grpc-gateway 由 GatewayOptions 自动回填。标准库 http.ServeMux
// 在内层请求副本上写入 r.Pattern，注册时用 ServeMuxRoute 包装处理器即可回填。
// Tracing 应位于 Metrics、AccessLog 之外，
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

// bodyLimitKey 是请求体上限状态在 context 中的键。
type bodyLimitKey struct{}

// bodyLimitState 记录本请求的请求体上限与是否已超限。
type bodyLimitState struct {
	limit    int64
	exceeded atomic.Bool
}

// limitedBody 在 http.MaxBytesReader 之上记录超限，读取方把超限错误包装成其他错误后仍能识别。
type limitedBody struct {
	io.ReadCloser
	state *bodyLimitState
}

func (b *limitedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			b.state.exceeded.Store(true)
		}
	}
	return n, err
}

// BodyLimit 限制请求体大小（字节）。读取超过上限时读取方得到 *http.MaxBytesError，并记录超限：
// 之后 ErrorWriter 写出的错误一律为 REQUEST_BODY_TOO_LARGE（413），无论读取方如何包装该错误。
func BodyLimit(n int64) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			state := &bodyLimitState{limit: n}
			r = r.WithContext(context.WithValue(r.Context(), bodyLimitKey{}, state))
			r.Body = &limitedBody{ReadCloser: http.MaxBytesReader(w, r.Body, n), state: state}
			next.ServeHTTP(w, r)
		})
	}
}

// BodyTooLarge 返回本请求的请求体上限，以及读取请求体时是否已超过该上限（ctx 须来自 BodyLimit 之内的请求）。
func BodyTooLarge(ctx context.Context) (limit int64, exceeded bool) {
	s, ok := ctx.Value(bodyLimitKey{}).(*bodyLimitState)
	if !ok {
		return 0, false
	}
	return s.limit, s.exceeded.Load()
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
	// ExposedHeaders 为允许浏览器脚本读取的响应头（如 Retry-After、Idempotent-Replayed）；为空时只暴露 X-Request-Id。
	ExposedHeaders []string `koanf:"exposed_headers"`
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
	exposed  string
}

func newCORSPolicy(cfg CORSConfig) corsPolicy {
	p := corsPolicy{
		cfg: cfg, allowed: map[string]bool{}, headers: strings.Join(cfg.AllowedHeaders, ", "),
		exposed: strings.Join(cfg.ExposedHeaders, ", "),
	}
	if p.exposed == "" {
		p.exposed = HeaderRequestID
	}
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
	h.Set("Access-Control-Expose-Headers", p.exposed)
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
