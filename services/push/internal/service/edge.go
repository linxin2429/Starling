package service

import (
	"encoding/base64"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/push/conf"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

const (
	// WebSocketPath 是 WebSocket 升级端点。
	WebSocketPath = "/api/v1/realtime/ws"
	// SSEPath 是打开事件流的端点。
	SSEPath = "/api/v1/realtime/sse"
)

// Edge 是两个实时端点共享的认证前检查及传输依赖。
type Edge struct {
	Hub        *biz.Hub
	Limits     conf.LimitConfig
	Origins    []string
	Clock      clock.Clock
	Handshakes ratelimit.Limiter
	Metrics    biz.Metrics
	Errors     httpx.ErrorWriter
	Logger     *slog.Logger
	Tracer     trace.Tracer
}

// Handler 在 ServeMux 内部回填路由，保留 101 与长连接结束时的实际响应码。
func (e *Edge) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle(WebSocketPath, httpx.ServeMuxRoute(http.HandlerFunc(e.connect)))
	mux.Handle(SSEPath, httpx.ServeMuxRoute(http.HandlerFunc(e.stream)))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		e.Errors.Write(w, r, errorx.NotFound(errorx.ReasonRouteNotFound, "接口不存在"))
	})
	return mux
}

func (e *Edge) open(w http.ResponseWriter, r *http.Request, sse bool) *biz.Session {
	transport, method := "websocket", http.MethodGet
	if sse {
		transport, method = "sse", http.MethodPost
	}
	if r.Method != method {
		w.Header().Set("Allow", method)
		e.Errors.Write(w, r, errorx.Unimplemented(errorx.ReasonMethodNotAllowed, "请求方法不允许"))
		return nil
	}
	ip := httpx.ClientAddrFrom(r.Context()).String()
	err := e.check(r, ip, sse)
	if err == nil {
		var s *biz.Session
		s, err = e.Hub.Open(biz.Connection{
			IP: ip, SSE: sse, Encode: codecFor(r, e.Errors.Catalog).encode,
			Handshake: trace.SpanContextFromContext(r.Context()),
		})
		if err == nil {
			httpx.AddLogAttrs(r.Context(), slog.String("connection_id", s.ID()))
			return s
		}
	}
	e.Metrics.Handshake(transport, biz.HandshakeResult(err), 0, trace.SpanContextFromContext(r.Context()))
	e.Errors.Write(w, r, err)
	return nil
}

func (e *Edge) check(r *http.Request, ip string, sse bool) error {
	result, err := ratelimit.Allow(r.Context(), e.Handshakes, ip, e.Limits.HandshakesPerIP)
	switch {
	case err != nil:
		return biz.ErrUnavailable.WithCause(err)
	case !result.Allowed:
		return result.Err()
	case len(r.Header.Values("X-Tenant-Id")) > 0:
		return errorx.PermissionDenied(errorx.ReasonTenantMismatch, "实时连接不支持指定租户")
	case !originAllowed(r, e.Origins):
		return biz.ErrDenied
	case !sse && !validUpgrade(r):
		return errorx.InvalidField("upgrade", "WebSocket 升级请求头不合法")
	default:
		return nil
	}
}

func originAllowed(r *http.Request, allowed []string) bool {
	values := r.Header.Values("Origin")
	if len(values) == 0 {
		return true
	}
	if len(values) != 1 {
		return false
	}
	origin := values[0]
	u, err := url.Parse(origin)
	if err != nil || !validOriginURL(u) {
		return false
	}
	if strings.EqualFold(u.Host, r.Host) {
		return true
	}
	for _, v := range allowed {
		if v == "*" || strings.EqualFold(v, origin) {
			return true
		}
	}
	return false
}

func validUpgrade(r *http.Request) bool {
	if r.ProtoMajor != 1 || r.ProtoMinor != 1 || !hasToken(r.Header, "Connection", "Upgrade") ||
		!hasToken(r.Header, "Upgrade", "websocket") || r.Header.Get("Sec-WebSocket-Version") != "13" ||
		len(r.Header.Values("Sec-WebSocket-Version")) != 1 {
		return false
	}
	keys := r.Header.Values("Sec-WebSocket-Key")
	if len(keys) != 1 {
		return false
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimSpace(keys[0]))
	return err == nil && len(key) == 16
}

func hasToken(h http.Header, key, token string) bool {
	for _, value := range h.Values(key) {
		for v := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(v), token) {
				return true
			}
		}
	}
	return false
}

func validOriginURL(u *url.URL) bool {
	return u.Hostname() != "" && u.User == nil && u.Fragment == "" &&
		u.Path == "" && u.RawQuery == "" && !u.ForceQuery && (u.Scheme == "http" || u.Scheme == "https")
}
