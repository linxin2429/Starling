// Package service 是 apigw 的传输层：HTTP 中间件（截止时间、认证）、grpc-gateway 装配、由 proto 描述符构建
// 路由表、出站令牌与 metadata 白名单、JWKS 与错误消息目录。只依赖 biz 的用例与端口，不访问数据层（LAY-20、LAY-23）。
package service

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// 请求头（设计第 8.3 节）。
const (
	// HeaderTenantID 为代租户的目标租户（只对平台管理员用户有效，T2 校验并改写主体，不转发）。
	HeaderTenantID = "X-Tenant-Id"
	// HeaderIdempotencyKey 为幂等键（T4 处理，不转发）。
	HeaderIdempotencyKey = "Idempotency-Key"
	headerAuthorization  = "Authorization"
)

// accessKeyHeaders 是 AK/SK 签名头：任一出现即视为 AK/SK 凭据。
var accessKeyHeaders = []string{
	authn.HeaderAccessKey, authn.HeaderTimestamp, authn.HeaderNonce, authn.HeaderSignature,
	authn.HeaderSignatureVersion,
}

// 访问日志字段（设计第 14 节「日志与追踪」）。
const (
	logKeyAuth          = "auth"
	logKeyRPC           = "rpc"
	logKeyTenantID      = "tenant_id"
	logKeyUserID        = "user_id"
	logKeyPrincipalType = "principal_type"
	logKeyHomeTenantID  = "home_tenant_id"
)

// AuthResult 是认证中间件写入 apigw 私有 context 键的认证结果（D3）：已认证主体（用户或应用，可能已按代租户改写），
// 或匿名路由的显式匿名标记（Principal 为 nil）。出站 TokenSource 只按它签发令牌。
type AuthResult struct {
	// Auth 为认证方式：jwt / aksk / anonymous。
	Auth string
	// Principal 为已认证主体；匿名路由为 nil。
	Principal *principal.Principal
	// Route 为匹配到的路由（幂等、代租户审计等后续中间件使用）。
	Route biz.Route
}

// Anonymous 表示匿名路由的认证结果。
func (r AuthResult) Anonymous() bool { return r.Principal == nil }

type authResultKey struct{}

// WithAuthResult 返回携带认证结果的 context。
func WithAuthResult(ctx context.Context, r AuthResult) context.Context {
	return context.WithValue(ctx, authResultKey{}, r)
}

// AuthResultFrom 返回 context 中的认证结果；没有经过认证中间件时 ok 为 false。
func AuthResultFrom(ctx context.Context) (AuthResult, bool) {
	r, ok := ctx.Value(authResultKey{}).(AuthResult)
	return r, ok
}

// AccessKeyAuthenticator 是 AK/SK 认证阶段（T3 实现，设计第 5.2 节）：在签名头尚未删除的请求上校验签名、来源 IP、nonce、
// 租户状态与纪元，返回应用主体与应用的限流参数（App.rate_limit；nil 表示使用 ratelimit.app_default）。
type AccessKeyAuthenticator interface {
	Authenticate(r *http.Request, route biz.Route) (*principal.Principal, *biz.AppRateLimit, error)
}

// RequestLimiter 是认证中间件内的限流阶段（T4 实现，设计第 8.6 节）：匿名路由按客户端 IP 与限流类别，已认证请求按租户与
// 用户或应用。app 为应用主体的限流参数（用户主体与未设置限流的应用为 nil）。超限返回 RATE_LIMITED（带 retry_after_ms）。
type RequestLimiter interface {
	AllowAnonymous(ctx context.Context, class biz.AnonymousClass, client netip.Addr) error
	AllowPrincipal(ctx context.Context, p *principal.Principal, app *biz.AppRateLimit) error
}

// AuthMetrics 记录认证结果与耗时（data.Metrics 实现）。
type AuthMetrics interface {
	AuthRequest(ctx context.Context, auth, result string, seconds float64)
}

// GatewayConfig 是北向 grpc-gateway 的装配参数。
type GatewayConfig struct {
	// Routes 为路由表。
	Routes *biz.RouteTable
	// BackendTimeouts 为各后端补齐默认值后的北向请求截止时间。
	BackendTimeouts map[string]time.Duration
	// Users 为用户访问令牌认证用例。
	Users *biz.Authenticator
	// AccessKeys 为 AK/SK 认证阶段。
	AccessKeys AccessKeyAuthenticator
	// Limiter 为认证中间件内的限流阶段。
	Limiter RequestLimiter
	// After 为认证之后、生成的 handler 之前的中间件，第一个为最外层（幂等 T4 → 代租户审计 T2）。
	After []runtime.Middleware
	// ErrorWriter 写出统一错误体。
	ErrorWriter httpx.ErrorWriter
	// Metrics 记录认证结果。
	Metrics AuthMetrics
	// Clock 用于认证耗时。
	Clock clock.Clock
}

// NewGatewayMux 创建北向 grpc-gateway ServeMux：平台统一选项（httpx.GatewayOptions：请求方法不可改写、请求头白名单、
// 后端 metadata 不回传、路由回填）之后依次挂后端截止时间、认证与 cfg.After。生成的 handler 由调用方按后端登记表注册。
func NewGatewayMux(cfg GatewayConfig) (*runtime.ServeMux, error) {
	if cfg.Routes == nil || cfg.Users == nil || cfg.AccessKeys == nil || cfg.Limiter == nil || cfg.Metrics == nil ||
		cfg.Clock == nil || len(cfg.BackendTimeouts) == 0 {
		return nil, errors.New("apigw: grpc-gateway 装配缺少路由表、截止时间、认证、限流、指标或时钟")
	}
	a := &authenticator{cfg: cfg}
	opts := httpx.GatewayOptions(cfg.ErrorWriter)
	chain := make([]runtime.Middleware, 0, 2+len(cfg.After))
	chain = append(chain, BackendDeadline(cfg.Routes, cfg.BackendTimeouts, cfg.ErrorWriter), a.middleware)
	opts = append(opts, runtime.WithMiddlewares(append(chain, cfg.After...)...))
	return runtime.NewServeMux(opts...), nil
}

// authenticator 是认证中间件（设计第 4 节管线第 12 步）。
type authenticator struct {
	cfg GatewayConfig
}

// middleware 复用 BackendDeadline 查出的路由；匿名路由删除凭据头并写入匿名标记；
// 其余按凭据种类认证，经限流后把认证结果放入 context，删除凭据类请求头，再交给后续处理。
func (a *authenticator) middleware(next runtime.HandlerFunc) runtime.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request, params map[string]string) {
		route, ok := r.Context().Value(matchedRouteKey{}).(biz.Route)
		if !ok {
			a.cfg.ErrorWriter.Write(w, r, biz.ErrRouteMissing)
			return
		}
		ctx := r.Context()
		if !route.Replayable {
			w.Header().Set("Cache-Control", "no-store")
		}
		httpx.AddLogAttrs(ctx, slog.String(logKeyRPC, route.RPC))
		res, err := a.authenticate(r, route)
		if err != nil {
			annotate(ctx, nil, errorx.ReasonOf(err))
			a.cfg.ErrorWriter.Write(w, r, err)
			return
		}
		annotate(ctx, res.Principal, "")
		if route.RequiredType == principal.TypeApp {
			if err := checkSignedBody(r, route.RPC, params["name"]); err != nil {
				annotate(ctx, nil, errorx.ReasonOf(err))
				a.cfg.ErrorWriter.Write(w, r, err)
				return
			}
		}
		r2 := r.WithContext(WithAuthResult(ctx, res))
		r2.Header = r.Header.Clone()
		stripCredentials(r2.Header, res.Anonymous())
		next(w, r2, params)
	}
}

// authenticate 执行认证与限流，记录认证结果指标（限流结果不计入认证结果）。
func (a *authenticator) authenticate(r *http.Request, route biz.Route) (AuthResult, error) {
	ctx, start := r.Context(), a.cfg.Clock.Now()
	if route.Anonymous {
		httpx.AddLogAttrs(ctx, slog.String(logKeyAuth, biz.AuthAnonymous))
		a.cfg.Metrics.AuthRequest(ctx, biz.AuthAnonymous, biz.ResultOK, a.cfg.Clock.Since(start).Seconds())
		if err := a.cfg.Limiter.AllowAnonymous(ctx, route.AnonymousClass, httpx.ClientAddrFrom(ctx)); err != nil {
			return AuthResult{}, err
		}
		return AuthResult{Auth: biz.AuthAnonymous, Route: route}, nil
	}
	cred, err := biz.SelectCredential(r.Header.Get(headerAuthorization) != "", hasAccessKey(r.Header))
	var (
		p   *principal.Principal
		app *biz.AppRateLimit
	)
	if err == nil {
		switch cred {
		case biz.CredentialAccessKey:
			p, app, err = a.cfg.AccessKeys.Authenticate(r, route)
		default:
			p, err = a.cfg.Users.AuthenticateUser(ctx, biz.UserRequest{
				Token: bearerToken(r.Header.Get(headerAuthorization)), TargetTenant: r.Header.Get(HeaderTenantID),
				Method: r.Method, Route: route,
			})
		}
	}
	auth := cred.Auth()
	httpx.AddLogAttrs(ctx, slog.String(logKeyAuth, auth))
	// AK 回源的 akres 层超限属于限流结果，不计入认证结果（与 AllowPrincipal 一致）
	if !errorx.IsReason(err, errorx.ReasonRateLimited) {
		a.cfg.Metrics.AuthRequest(ctx, auth, biz.AuthResultOf(err), a.cfg.Clock.Since(start).Seconds())
	}
	if err != nil {
		return AuthResult{}, err
	}
	if err := a.cfg.Limiter.AllowPrincipal(ctx, p, app); err != nil {
		return AuthResult{}, err
	}
	// 必须先校验主体类型再进入幂等层，避免不允许的调用方通过回放绕开后端的主体检查。
	if route.RequiredType != principal.TypeUnspecified && route.RequiredType != p.Type {
		return AuthResult{}, biz.ErrPrincipalType
	}
	return AuthResult{Auth: auth, Principal: p, Route: route}, nil
}

// bearerToken 返回 Authorization: Bearer <令牌> 中的令牌；不是 Bearer 形式时返回空字符串（由 biz 判为 TOKEN_INVALID）。
func bearerToken(v string) string {
	scheme, token, ok := strings.Cut(strings.TrimSpace(v), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(token)
}

func hasAccessKey(h http.Header) bool {
	for _, k := range accessKeyHeaders {
		if h.Get(k) != "" {
			return true
		}
	}
	return false
}

// stripCredentials 删除凭据类与网关自身处理的请求头：认证完成后后续处理（含 grpc-gateway 的 metadata 转换）都看不到它们。
// 匿名路由另外忽略 X-Tenant-Id 与 Idempotency-Key（设计第 5.3 节）。
func stripCredentials(h http.Header, anonymous bool) {
	h.Del(headerAuthorization)
	for _, k := range accessKeyHeaders {
		h.Del(k)
	}
	h.Del(HeaderTenantID)
	if anonymous {
		h.Del(HeaderIdempotencyKey)
	}
}

// annotate 把调用主体写入访问日志字段，并在 HTTP span 上写 iot.tenant_id、iot.principal_type、iot.reason
// （预期内的 4xx 不标记 span 错误，OBS-42）。
func annotate(ctx context.Context, p *principal.Principal, reason string) {
	span := trace.SpanFromContext(ctx)
	if reason != "" {
		span.SetAttributes(attribute.String("iot.reason", reason))
	}
	if p == nil {
		return
	}
	attrs := []slog.Attr{
		slog.String(logKeyTenantID, p.TenantID), slog.String(logKeyUserID, p.ID),
		slog.String(logKeyPrincipalType, p.Type.String()),
	}
	if p.HomeTenantID != "" {
		attrs = append(attrs, slog.String(logKeyHomeTenantID, p.HomeTenantID))
	}
	httpx.AddLogAttrs(ctx, attrs...)
	span.SetAttributes(attribute.String("iot.tenant_id", p.TenantID),
		attribute.String("iot.principal_type", p.Type.String()))
}

// NotFound 返回 ROUTE_NOT_FOUND 的处理器（北向 ServeMux 中未登记的路径）。
func NotFound(ew httpx.ErrorWriter) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ew.Write(w, r, errorx.NotFound(errorx.ReasonRouteNotFound, "接口不存在"))
	})
}
