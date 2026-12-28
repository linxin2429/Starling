package service

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// AppGuard 是 AK 路径在 nonce 占用之后的状态判定（Guard.CheckApp 实现，设计第 5.2、6.1 节）：应用租户的封禁、纪元与
// nonce 恢复窗口。
type AppGuard interface {
	CheckApp(ctx context.Context, tenant uuid.UUID, signedAt time.Time) error
}

// AccessKeyAuthConfig 是 AK/SK 认证的参数。
type AccessKeyAuthConfig struct {
	// Window 为签名时间窗（aksk.window）；nonce 保留 2 × Window。
	Window time.Duration
	// MaxBodyBytes 为校验签名时读取请求体的上限（gateway.max_body_bytes）。
	MaxBodyBytes int64
}

// errNoGrant 表示签名校验过程中请求内容器没有解析结果（实现缺陷，fail closed）。
var errNoGrant = errorx.Internal(errorx.ReasonInternal, "AK/SK 认证缺少解析结果")

// AccessKeyAuth 实现 AccessKeyAuthenticator（设计第 5.2 节，D7）。校验顺序：头部格式 → 时间窗 → 解析 AK（缓存，经
// SecretLookup 适配，结果放进本请求的内容器）→ HMAC → 来源 IP 白名单（签名后钩子，读内容器）→ nonce →
// Guard.CheckApp（封禁、纪元与 nonce 恢复窗口）→ X-Tenant-Id 一律 TENANT_MISMATCH → 应用主体。签名后钩子与主体都从
// 内容器读取，不再查缓存，避免两次读取之间被 app.changed 失效造成不一致。可并发使用。
type AccessKeyAuth struct {
	verifier       *authn.AKSKVerifier
	strictVerifier *authn.AKSKVerifier
	guard          AppGuard
	clock          clock.Clock
}

var _ AccessKeyAuthenticator = (*AccessKeyAuth)(nil)

// NewAccessKeyAuth 创建 AK/SK 认证；nonces 为带调用上限的 nonce 存储（data.NonceStore）。
func NewAccessKeyAuth(cfg AccessKeyAuthConfig, keys *biz.AccessKeys, nonces authn.NonceStore, guard AppGuard,
	clk clock.Clock,
) (*AccessKeyAuth, error) {
	if keys == nil || guard == nil {
		return nil, errors.New("apigw: AK/SK 认证需要解析用例与状态判定")
	}
	verifier := func(window time.Duration) (*authn.AKSKVerifier, error) {
		return authn.NewAKSKVerifier(authn.AKSKConfig{Window: window, MaxBodyBytes: cfg.MaxBodyBytes},
			secretLookup{keys: keys}, nonces, clk, authn.WithPostSignatureCheck(checkSource))
	}
	v, err := verifier(cfg.Window)
	if err != nil {
		return nil, err
	}
	strict := v
	if cfg.Window > authn.DefaultSignatureWindow {
		strict, err = verifier(authn.DefaultSignatureWindow)
		if err != nil {
			return nil, err
		}
	}
	return &AccessKeyAuth{verifier: v, strictVerifier: strict, guard: guard, clock: clk}, nil
}

// Authenticate 实现 AccessKeyAuthenticator：返回应用主体与应用的限流参数（nil 表示使用 ratelimit.app_default）。
// 请求体被替换为可重复读取的副本，后续的 grpc-gateway handler 照常读取。
func (a *AccessKeyAuth) Authenticate(r *http.Request, route biz.Route,
) (*principal.Principal, *biz.AppRateLimit, error) {
	verifier := a.verifier
	if route.RequireAppIdentity {
		if !httpx.ClientHTTPSFrom(r.Context()) || !httpx.ClientAddrFrom(r.Context()).IsValid() ||
			!signedHeadersOK(r.Header) {
			return nil, nil, biz.ErrSignatureInvalid
		}
		verifier = a.strictVerifier
	}
	h := &grantHolder{}
	ctx := context.WithValue(r.Context(), grantKey{}, h)
	if _, err := verifier.Verify(ctx, r); err != nil {
		return nil, nil, err
	}
	if !h.ok {
		return nil, nil, errNoGrant
	}
	// X-Iot-Timestamp 已被签名并由 Verify 校验为整数且在时间窗内
	sec, err := strconv.ParseInt(r.Header.Get(authn.HeaderTimestamp), 10, 64)
	if err != nil {
		return nil, nil, biz.ErrSignatureInvalid
	}
	if err := a.guard.CheckApp(ctx, h.grant.TenantID, time.Unix(sec, 0)); err != nil {
		return nil, nil, err
	}
	if len(r.Header.Values(HeaderTenantID)) != 0 {
		return nil, nil, biz.ErrTenantMismatch
	}
	if route.RequireAppIdentity && (h.grant.AccessKeyRef == "" || h.grant.AppRevision <= 0 ||
		!h.grant.ExpireTime.IsZero() && !h.grant.ExpireTime.After(a.clock.Now())) {
		return nil, nil, biz.ErrSignatureInvalid
	}
	return biz.AppPrincipal(h.grant), h.grant.RateLimit, nil
}

// signedHeadersOK 拒绝混用凭据、重复签名头和冒充内部主体的头。只向后端发送本次认证后签发的主体。
func signedHeadersOK(h http.Header) bool {
	if len(h.Values(headerAuthorization)) > 0 || len(h.Values(headerContentType)) > 1 {
		return false
	}
	for _, name := range accessKeyHeaders {
		if len(h.Values(name)) != 1 {
			return false
		}
	}
	for name := range h {
		key := strings.ToLower(name)
		if strings.HasPrefix(key, "grpc-metadata-") || strings.HasPrefix(key, "x-iot-") &&
			!slices.ContainsFunc(accessKeyHeaders, func(k string) bool { return strings.EqualFold(k, key) }) {
			return false
		}
	}
	return true
}

// grantHolder 是本请求的 AK 解析结果容器：SecretLookup 写入，签名后钩子与主体构造读取（同一请求内顺序访问）。
type grantHolder struct {
	grant biz.AccessKeyGrant
	ok    bool
}

type grantKey struct{}

func holderFrom(ctx context.Context) (*grantHolder, bool) {
	h, ok := ctx.Value(grantKey{}).(*grantHolder)
	return h, ok && h != nil
}

// secretLookup 把 biz.AccessKeys 适配为 authn.SecretLookup，并把解析结果写入请求内容器。
type secretLookup struct {
	keys *biz.AccessKeys
}

// SecretKey 实现 authn.SecretLookup。
func (s secretLookup) SecretKey(ctx context.Context, accessKey string) ([]byte, error) {
	h, ok := holderFrom(ctx)
	if !ok {
		return nil, errNoGrant
	}
	g, err := s.keys.Lookup(ctx, accessKey, httpx.ClientAddrFrom(ctx))
	if err != nil {
		return nil, err
	}
	h.grant, h.ok = g, true
	return []byte(g.Secret), nil
}

// checkSource 是签名校验通过后的钩子：来源 IP（SEC-67 还原结果）须在应用的 IP 白名单内，不通过时不占用 nonce。
func checkSource(ctx context.Context, _ *http.Request, accessKey string) error {
	h, ok := holderFrom(ctx)
	if !ok || !h.ok || h.grant.AccessKey != accessKey {
		return errNoGrant
	}
	return biz.CheckAppSource(h.grant, httpx.ClientAddrFrom(ctx))
}
