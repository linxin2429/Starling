package obsdemo

import (
	"context"
	"crypto/subtle"
	"fmt"
	"net/http"
	"strings"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dengxinlin/iot-platform/pkg/authn"
	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/httpx"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// demoRole 是演示令牌主体的角色，授予 EchoService 的读权限。
const demoRole = "obsdemo-reader"

// demoPermissions 是 demoRole 被授予的权限码。
var demoPermissions = []string{"testing:echo:read"}

// demoAuth 模拟 apigw：校验演示 Bearer 令牌，签发内部主体令牌并放入请求 context，
// 由 grpcx.Dial 的透传拦截器带给 gRPC 服务端。
type demoAuth struct {
	token     []byte
	principal principal.Principal
	issuer    *authn.PrincipalTokenIssuer
	verifier  *authn.PrincipalTokenVerifier
	authz     *authz.Authorizer
	errors    httpx.ErrorWriter
}

// newDemoAuth 用进程内临时生成的 Ed25519 密钥创建签发器与校验器（密钥不落盘，进程重启即轮换）。
func newDemoAuth(cfg DemoConfig, clk clock.Clock, reg prometheus.Registerer, ew httpx.ErrorWriter) (*demoAuth, error) {
	key, err := authn.GenerateSigningKey()
	if err != nil {
		return nil, fmt.Errorf("obsdemo: 生成签名密钥: %w", err)
	}
	keys, err := authn.NewKeySet(&key)
	if err != nil {
		return nil, fmt.Errorf("obsdemo: 创建密钥集: %w", err)
	}
	tokenCfg := authn.DefaultPrincipalTokenConfig()
	tokenCfg.TTL = cfg.TokenTTL
	issuer, err := authn.NewPrincipalTokenIssuer(tokenCfg, keys, clk, idgen.V7{})
	if err != nil {
		return nil, fmt.Errorf("obsdemo: 创建主体令牌签发器: %w", err)
	}
	verifier, err := authn.NewPrincipalTokenVerifier(tokenCfg, keys, clk)
	if err != nil {
		return nil, fmt.Errorf("obsdemo: 创建主体令牌校验器: %w", err)
	}
	m, err := authz.NewMetrics(reg)
	if err != nil {
		return nil, fmt.Errorf("obsdemo: 注册授权指标: %w", err)
	}
	roles := authz.RoleProviderFunc(func(_ context.Context, tenantID, role string) (authz.Grant, error) {
		if tenantID == cfg.TenantID && role == demoRole {
			return authz.Grant{Permissions: demoPermissions}, nil
		}
		return authz.Grant{}, nil
	})
	return &demoAuth{
		token: []byte(cfg.APIToken),
		principal: principal.Principal{
			Type: principal.TypeUser, ID: cfg.UserID, Name: "obsdemo", TenantID: cfg.TenantID,
			Roles: []string{demoRole}, DataScope: principal.ScopeAll,
		},
		issuer:   issuer,
		verifier: verifier,
		authz:    authz.New(roles, authz.WithClock(clk), authz.WithMetrics(m)),
		errors:   ew,
	}, nil
}

// middleware 处理 Authorization 头：没有该头时按匿名请求放行（由 gRPC 方法注解决定是否允许匿名），
// 令牌错误时直接返回 401。
func (a *demoAuth) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := r.Header.Get("Authorization")
		if h == "" {
			next.ServeHTTP(w, r)
			return
		}
		tok, ok := strings.CutPrefix(h, "Bearer ")
		if !ok || len(a.token) == 0 || subtle.ConstantTimeCompare([]byte(tok), a.token) != 1 {
			a.errors.Write(w, r, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "演示令牌无效"))
			return
		}
		p := a.principal
		signed, _, err := a.issuer.Issue(&p)
		if err != nil {
			a.errors.Write(w, r, errorx.Internal(errorx.ReasonInternal, "签发内部主体令牌失败").WithCause(err))
			return
		}
		ctx := principal.WithToken(principal.WithPrincipal(r.Context(), &p), signed)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
