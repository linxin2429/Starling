package server

import (
	"encoding/hex"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
	"github.com/dengxinlin/iot-platform/pkg/idgen"
	"github.com/dengxinlin/iot-platform/pkg/metrics"
	"github.com/dengxinlin/iot-platform/pkg/ratelimit"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// 协议常量限额（不设配置键）：验证码每个可信客户端 IP 每分钟 20 次（proto 注释），刷新每个会话每分钟 10 次。
var (
	authCaptchaLimit = ratelimit.PerMinute(20)
	authRefreshLimit = ratelimit.PerMinute(10)
)

// authDummySecretBytes 是生成假哈希所用随机口令的字节数。
const authDummySecretBytes = 32

// authKit 是 Auth / Account / Session 三个钩子共用的认证组件：进程内降级限流桶、进程内失败计数、假哈希与指标
// 都只能有一份（同名指标只能注册一次）。
type authKit struct {
	auth *biz.AuthUsecase
	// account 由 registerAccount 补建。
	account *biz.AccountUsecase
	// sessions 与 cleaner 由 registerSession 补建。
	sessions *biz.SessionUsecase
	cleaner  *biz.SessionCleaner
}

// registerAuth 装配 AuthService（不返回后台组件）。
func registerAuth(w *wireCtx) ([]app.Component, error) {
	kit, err := w.authComponents()
	if err != nil {
		return nil, err
	}
	iamv1.RegisterAuthServiceServer(w.grpc.GRPC(), service.NewAuthService(kit.auth))
	return nil, nil
}

// authComponents 惰性创建 authKit（三个钩子的调用顺序无关）：注册认证指标与会话审计值的编码，构造认证用例。
func (w *wireCtx) authComponents() (*authKit, error) {
	if w.authKit != nil {
		return w.authKit, nil
	}
	m, err := newAuthMetrics(w.app.Metrics(), w.infra.metrics)
	if err != nil {
		return nil, err
	}
	deps, err := authDeps(w, m)
	if err != nil {
		return nil, err
	}
	service.RegisterSessionAudit(w.auditCodec)
	w.authKit = &authKit{auth: biz.NewAuthUsecase(deps)}
	return w.authKit, nil
}

// authDeps 构造认证用例的依赖（测试可替换其中的端口后自行 biz.NewAuthUsecase）。注册认证限流指标，重复调用返回错误。
func authDeps(w *wireCtx, m *authMetrics) (biz.AuthDeps, error) {
	cfg := w.cfg
	clk := w.app.Clock()
	// 与 wire.go 的 loginState 同参数：限流与进程内计数需要具体类型的键哈希（biz 的 LoginState 也用它）。
	ls := data.NewLoginState(w.infra.cache, []byte(cfg.Login.KeyHashKey), []byte(cfg.Captcha.Key), clk)
	rlMetrics, err := ratelimit.NewMetrics(w.app.Metrics())
	if err != nil {
		return biz.AuthDeps{}, fmt.Errorf("认证限流指标: %w", err)
	}
	limiter := data.NewAuthLimiter(w.infra.cache, ls, data.AuthLimits{
		LoginIP: cfg.Login.IPLimit, LoginUser: cfg.Login.UserLimit, Untrusted: cfg.Login.UntrustedLimit,
		Captcha: authCaptchaLimit, Refresh: authRefreshLimit,
	}, cfg.Login.DegradedDivisor, cfg.Login.DegradedCounterSize, clk, rlMetrics,
		func() { m.ValkeyFallback("rate_limit") })
	signer, err := data.NewAccessTokenSigner(cfg.UserToken, w.infra.userKeys, clk, idgen.V7{})
	if err != nil {
		return biz.AuthDeps{}, err
	}
	keys := make(map[string][]byte, len(cfg.Refresh.Keys))
	for kid, k := range cfg.Refresh.Keys {
		keys[kid] = []byte(k.Key)
	}
	codec, err := data.NewRefreshCodec(cfg.Refresh.Active, keys)
	if err != nil {
		return biz.AuthDeps{}, err
	}
	// 假哈希按当前参数计算一次：不存在的用户校验它，耗时与真实用户一致。
	dummy, err := w.passwords.Hasher().Hash(w.ctx, hex.EncodeToString(crypto.RandomBytes(authDummySecretBytes)))
	if err != nil {
		return biz.AuthDeps{}, fmt.Errorf("iam: 生成认证假哈希: %w", err)
	}
	roles, departments := data.NewRoleRepo(w.data), data.NewDepartmentRepo(w.data)
	return biz.AuthDeps{
		Tx: w.tx, Tenants: w.tenants, Policies: w.policies, Bounds: w.bounds,
		DefaultTenantCode: cfg.Login.DefaultTenantCode, Users: data.NewUserRepo(w.data),
		Auth: data.NewAuthRepo(w.data), Sessions: data.NewSessionRepo(w.data), Settings: data.NewVersionRepo(w.data),
		Grants:   biz.NewSubjectGrants(roles, departments, biz.NewDataScopeComposer(w.infra.metrics)),
		Versions: w.versions, Auditor: w.auditor, LoginLog: data.NewLoginLogWriter(w.data), Passwords: w.passwords,
		DummyHash: dummy, LoginState: ls, Local: data.NewLocalFailures(ls, cfg.Login.DegradedCounterSize, clk),
		Limiter: limiter, Captchas: data.NewCaptchaFactory(), CaptchaTTL: cfg.Captcha.TTL, AccessTokens: signer,
		RefreshTokens: codec, ReuseGrace: cfg.Refresh.ReuseGrace, Metrics: m, Clock: w.clock, IDs: w.ids,
	}, nil
}

// authMetrics 实现 biz.AuthMetrics：T1 定义的认证指标（data.Metrics）加 Valkey 降级计数。
type authMetrics struct {
	*data.Metrics

	fallbacks *prometheus.CounterVec
}

// newAuthMetrics 注册 iot_iam_valkey_fallbacks_total（component 为 rate_limit / login_state）。
func newAuthMetrics(reg prometheus.Registerer, m *data.Metrics) (*authMetrics, error) {
	out := &authMetrics{Metrics: m, fallbacks: prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metrics.Namespace, Subsystem: "iam", Name: "valkey_fallbacks_total",
		Help: "Valkey 不可用时认证限流（rate_limit）或登录状态（login_state）降级的次数。",
	}, []string{"component"})}
	if err := reg.Register(out.fallbacks); err != nil {
		return nil, fmt.Errorf("iam: 注册认证指标: %w", err)
	}
	return out, nil
}

// ValkeyFallback 实现 biz.AuthMetrics。
func (m *authMetrics) ValkeyFallback(component string) { m.fallbacks.WithLabelValues(component).Inc() }
