//go:build integration

package server

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/conf"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/testutil"
)

const (
	// authValkeyITFallbacks 是 Valkey 降级指标的名称。
	authValkeyITFallbacks = "iot_iam_valkey_fallbacks_total"
	// authValkeyITMaxLatency 是故障期间一次调用的耗时上限，须小于调用方（grpcx 客户端）默认 5 秒的调用超时。
	// 客户端对 UNAVAILABLE 最多尝试 3 次，每次服务端约有 3 条 Valkey 命令各受 250ms 上限约束，合计约 2.6 秒。
	authValkeyITMaxLatency = 4 * time.Second
)

// authValkeyITLogin 登录并断言在耗时上限内返回（故障初期同样快速降级，而不是等到调用超时）。
func authValkeyITLogin(ctx context.Context, t *testing.T, f *authITFixture, username, password string,
) (*iamv1.AuthTokens, error) {
	t.Helper()
	start := time.Now()
	tokens, err := f.login(ctx, username, password)
	assert.Less(t, time.Since(start), authValkeyITMaxLatency, "登录 %s 耗时", username)
	return tokens, err
}

// requireAuthValkeyITUnavailable 断言返回 UNAVAILABLE（reason UNAVAILABLE）。
func requireAuthValkeyITUnavailable(t *testing.T, err error, msg string) {
	t.Helper()
	require.Error(t, err, msg)
	assert.Equal(t, errorx.CodeUnavailable, userITCode(err), "%s：%v", msg, err)
	assert.Equal(t, errorx.ReasonUnavailable, authITErr(err).Reason(), "%s：%v", msg, err)
}

// TestAuthValkeyUnavailable 覆盖第 9.9 节：Valkey 不可用（地址指向拒绝连接的端口，默认连接池）时服务仍就绪；从故障一开始，
// 每次 Valkey 调用就在单次时间上限内失败并降级（限流降级到进程内限额，失败计数降级到进程内计数），登录在调用超时之前返回；
// 平台租户与需要验证码的登录 fail closed（UNAVAILABLE，不写登录日志，计 result="unavailable"），不需要验证码的登录照常处理，
// 锁定由库内 locked_until 保证（无口令预言机）；GenerateCaptcha 不可用；两类降级都计入指标。
func TestAuthValkeyUnavailable(t *testing.T) {
	e := authITServer(t, func(c *conf.Config) { c.Cache.Addrs = []string{"127.0.0.1:1"} })
	e.db.CreateTenant(t, testutil.TenantSpec{
		ID: biz.PlatformTenantID, Code: biz.PlatformTenantCode, Plan: "platform", Platform: true,
	})
	rateLimit := authITMetric(t, e, authValkeyITFallbacks, `component="rate_limit"`)
	loginState := authITMetric(t, e, authValkeyITFallbacks, `component="login_state"`)
	unavailable := func() float64 {
		return authITMetric(t, e, "iot_iam_login_attempts_total", `result="unavailable"`)
	}

	t.Run("服务就绪", func(t *testing.T) {
		resp, err := http.Get("http://" + e.handle.AdminAddr() + "/readyz") //nolint:noctx // 测试
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		assert.Equal(t, http.StatusOK, resp.StatusCode, "Valkey 不计入就绪")
	})

	t.Run("平台租户登录", func(t *testing.T) {
		pf := authITFixtureOf(t, e, biz.PlatformTenantID, biz.PlatformTenantCode)
		pf.setPolicy(t, nil)
		pf.user(t, "root", nil)
		before := unavailable()
		_, err := authValkeyITLogin(authITCtx(t, e, authITNewIP()), t, pf, "root", authITPassword)
		requireAuthValkeyITUnavailable(t, err, "平台租户")
		assert.Empty(t, authITLogs(t, e, biz.PlatformTenantID, "username = ?", "root"), "UNAVAILABLE 不写登录日志")
		assert.Greater(t, unavailable(), before, "计 result=unavailable（客户端重试时每次尝试各计一次）")
	})

	t.Run("租户验证码 ALWAYS", func(t *testing.T) {
		f := newAuthITFixture(t, e, "", func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaAlways })
		f.user(t, "always", nil)
		before := unavailable()
		_, err := authValkeyITLogin(authITCtx(t, e, authITNewIP()), t, f, "always", authITPassword)
		requireAuthValkeyITUnavailable(t, err, "ALWAYS")
		assert.Empty(t, authITLogs(t, e, f.tenant, "username = ?", "always"), "UNAVAILABLE 不写登录日志")
		assert.Greater(t, unavailable(), before, "计 result=unavailable（客户端重试时每次尝试各计一次）")
	})

	t.Run("租户验证码 AFTER_FAILURES", func(t *testing.T) {
		f := newAuthITFixture(t, e, "", func(p *biz.SecurityPolicy) {
			p.Captcha = biz.CaptchaPolicy{Mode: biz.CaptchaAfterFailures, FailureThreshold: 3}
			p.Lockout.MaxFailures = 5
		})
		f.user(t, "fine", nil)
		tokens, err := authValkeyITLogin(authITCtx(t, e, authITNewIP()), t, f, "fine", authITPassword)
		require.NoError(t, err, "未达阈值照常处理")
		assert.Equal(t, biz.SessionActive, f.session(t, authITSessionID(t, tokens)).State)

		// 判定用尝试之前的进程内计数：前 3 次不需要验证码，3 次失败后达到阈值，之后需要验证码而降级，fail closed。
		f.user(t, "guess", nil)
		ctx := authITCtx(t, e, authITNewIP())
		before := unavailable()
		for i := range 5 {
			_, err := authValkeyITLogin(ctx, t, f, "guess", authITWrongPassword)
			if i < 3 {
				assert.Equal(t, "LOGIN_FAILED", authITErr(err).Reason(), "第 %d 次", i+1)
				continue
			}
			requireAuthValkeyITUnavailable(t, err, "第 4 次起")
		}
		logs := authITLogs(t, e, f.tenant, "username = ?", "guess")
		assert.Len(t, logs, 3, "只有前 3 次 LOGIN_FAILED 写登录日志，UNAVAILABLE 不写")
		for _, l := range logs {
			assert.Equal(t, "bad_credentials", l.FailureReason)
		}
		assert.Greater(t, unavailable(), before, "计 result=unavailable（客户端重试时每次尝试各计一次）")
	})

	t.Run("租户验证码 NEVER 由库内锁定", func(t *testing.T) {
		f := newAuthITFixture(t, e, "", func(p *biz.SecurityPolicy) {
			p.Captcha.Mode = biz.CaptchaNever
			p.Lockout.MaxFailures = 3
		})
		uid := f.user(t, "locked", nil)
		ctx := authITCtx(t, e, authITNewIP())
		for i := range 3 {
			_, err := authValkeyITLogin(ctx, t, f, "locked", authITWrongPassword)
			assert.Equal(t, "LOGIN_FAILED", authITErr(err).Reason(), "第 %d 次", i+1)
		}
		assert.True(t, f.getUser(t, uid).Locked(time.Now()), "库内达到上限后锁定")
		dbLocked := authITMetric(t, e, "iot_iam_login_db_locked_total")

		_, err := authValkeyITLogin(ctx, t, f, "locked", authITPassword)
		assert.Equal(t, "LOGIN_FAILED", authITErr(err).Reason(), "库内锁定期内正确口令同样失败（无口令预言机）")
		_, err = authValkeyITLogin(ctx, t, f, "locked", authITWrongPassword)
		assert.Equal(t, "LOGIN_FAILED", authITErr(err).Reason())
		assert.InDelta(t, dbLocked+2, authITMetric(t, e, "iot_iam_login_db_locked_total"), 0)
		assert.Zero(t, sessionITCount(t, e, f.tenant, "user_id = ?", uid), "不建会话")
	})

	t.Run("GenerateCaptcha", func(t *testing.T) {
		auth := iamv1.NewAuthServiceClient(e.conn)
		for name, ctx := range map[string]context.Context{
			"可信来源":  authITCtx(t, e, authITNewIP()),
			"不可信来源": context.Background(),
		} {
			start := time.Now()
			_, err := auth.GenerateCaptcha(ctx, &iamv1.GenerateCaptchaRequest{})
			assert.Less(t, time.Since(start), authValkeyITMaxLatency, name)
			requireAuthValkeyITUnavailable(t, err, name)
		}
	})

	t.Run("指标", func(t *testing.T) {
		assert.Greater(t, authITMetric(t, e, authValkeyITFallbacks, `component="rate_limit"`), rateLimit)
		assert.Greater(t, authITMetric(t, e, authValkeyITFallbacks, `component="login_state"`), loginState)
	})
}
