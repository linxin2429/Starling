package biz_test

import (
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func TestEffectivePolicy(t *testing.T) {
	t.Parallel()
	b := biz.DefaultPolicyBounds()
	def := b.Effective(nil, false)
	assert.Equal(t, 12, def.Password.MinLength)
	assert.Equal(t, biz.CaptchaAfterFailures, def.Captcha.Mode)
	assert.Equal(t, 3, def.Captcha.FailureThreshold)

	stored := &biz.SecurityPolicy{
		Password: biz.PasswordPolicy{MinLength: 16},
		Lockout:  biz.LockoutPolicy{MaxFailures: 10, LockDuration: 5 * time.Minute},
		Captcha:  biz.CaptchaPolicy{Mode: biz.CaptchaNever},
		Session:  biz.SessionPolicy{IdleTimeout: 4 * time.Hour, AbsoluteTimeout: 24 * time.Hour},
	}
	p := b.Effective(stored, false)
	assert.Equal(t, 16, p.Password.MinLength)
	assert.Equal(t, 3, p.Password.MinCharacterClasses, "缺失字段取默认值")
	assert.Equal(t, 10, p.Lockout.MaxFailures)
	assert.Equal(t, 15*time.Minute, p.Lockout.FailureWindow)
	assert.Equal(t, biz.CaptchaNever, p.Captcha.Mode)

	// 平台租户按平台边界收紧。
	pp := b.Effective(stored, true)
	assert.Equal(t, 5, pp.Lockout.MaxFailures)
	assert.Equal(t, 30*time.Minute, pp.Lockout.LockDuration)
	assert.Equal(t, biz.CaptchaAlways, pp.Captcha.Mode)
	assert.Equal(t, 30*time.Minute, pp.Session.IdleTimeout)
	assert.Equal(t, 8*time.Hour, pp.Session.AbsoluteTimeout)

	// 不允许租户覆盖登录策略时，锁定与验证码取默认值。
	b.AllowTenantLoginPolicyOverride = false
	np := b.Effective(stored, false)
	assert.Equal(t, b.Defaults.Lockout, np.Lockout)
	assert.Equal(t, b.Defaults.Captcha, np.Captcha)
	assert.Equal(t, 16, np.Password.MinLength, "口令策略仍按租户设置")

	// 验证码阈值总是小于锁定阈值。
	b = biz.DefaultPolicyBounds()
	tp := b.Effective(&biz.SecurityPolicy{Lockout: biz.LockoutPolicy{MaxFailures: 3}, Captcha: biz.CaptchaPolicy{FailureThreshold: 5}}, false)
	assert.Equal(t, 2, tp.Captcha.FailureThreshold)
}

func TestValidatePolicy(t *testing.T) {
	t.Parallel()
	b := biz.DefaultPolicyBounds()
	ok := b.Defaults
	require.NoError(t, b.Validate(ok, false))

	tests := map[string]struct {
		mutate   func(p *biz.SecurityPolicy)
		platform bool
		field    string
	}{
		"口令过短":       {func(p *biz.SecurityPolicy) { p.Password.MinLength = 7 }, false, "password_policy.min_length"},
		"字符类别越界":     {func(p *biz.SecurityPolicy) { p.Password.MinCharacterClasses = 5 }, false, "password_policy.min_character_classes"},
		"过期过长":       {func(p *biz.SecurityPolicy) { p.Password.MaxAge = 400 * 24 * time.Hour }, false, "password_policy.max_age"},
		"历史过多":       {func(p *biz.SecurityPolicy) { p.Password.HistoryCount = 25 }, false, "password_policy.history_count"},
		"失败次数过少":     {func(p *biz.SecurityPolicy) { p.Lockout.MaxFailures = 2 }, false, "lockout_policy.max_failures"},
		"窗口过短":       {func(p *biz.SecurityPolicy) { p.Lockout.FailureWindow = time.Second }, false, "lockout_policy.failure_window"},
		"锁定过长":       {func(p *biz.SecurityPolicy) { p.Lockout.LockDuration = 5 * time.Hour }, false, "lockout_policy.lock_duration"},
		"验证码模式非法":    {func(p *biz.SecurityPolicy) { p.Captcha.Mode = 0 }, false, "captcha_policy.mode"},
		"验证码阈值不小于锁定": {func(p *biz.SecurityPolicy) { p.Captcha.FailureThreshold = 5 }, false, "captcha_policy.failure_threshold"},
		"空闲超时过短":     {func(p *biz.SecurityPolicy) { p.Session.IdleTimeout = time.Minute }, false, "session_policy.idle_timeout"},
		"绝对超时小于空闲": {func(p *biz.SecurityPolicy) {
			p.Session.AbsoluteTimeout = time.Hour
			p.Session.IdleTimeout = 2 * time.Hour
		}, false, "session_policy.absolute_timeout"},
		"会话数过多":  {func(p *biz.SecurityPolicy) { p.Session.MaxSessionsPerUser = 51 }, false, "session_policy.max_sessions_per_user"},
		"平台失败次数": {func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaAlways }, true, "lockout_policy.lock_duration"},
	}
	for name, tt := range tests {
		p := b.Defaults
		tt.mutate(&p)
		err := b.Validate(p, tt.platform)
		require.Error(t, err, name)
		assert.Equal(t, tt.field, errorx.From(err).Metadata()["field"], name)
	}

	// 平台租户：生产要求登录白名单。
	b.Platform.RequireLoginAllowlist = true
	pp := b.Effective(nil, true)
	err := b.Validate(pp, true)
	assert.Equal(t, "login_ip_allowlist", errorx.From(err).Metadata()["field"])
	pp.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	require.NoError(t, b.Validate(pp, true))
}

// 平台租户的白名单不得含前缀长度为 0 的条目（无论是否要求白名单）；普通租户不受此限。
func TestValidatePlatformAllowlistMatchAll(t *testing.T) {
	t.Parallel()
	for _, requireAllowlist := range []bool{false, true} {
		b := biz.DefaultPolicyBounds()
		b.Platform.RequireLoginAllowlist = requireAllowlist
		for _, tc := range []struct {
			allow []string
			ok    bool
		}{
			{[]string{"0.0.0.0/0"}, false},
			{[]string{"::/0"}, false},
			{[]string{"10.0.0.0/8", "0.0.0.0/0"}, false},
			{[]string{"0.0.0.0/1", "128.0.0.0/1"}, true},
			{[]string{"192.0.2.0/24"}, true},
		} {
			pfx, err := biz.ParseAllowlist(tc.allow)
			assert.NoError(t, err)
			p := b.Effective(nil, true)
			p.LoginIPAllowlist = pfx
			err = b.Validate(p, true)
			if tc.ok {
				assert.NoError(t, err, "%v", tc.allow)
				continue
			}
			assert.Equal(t, "login_ip_allowlist", errorx.From(err).Metadata()["field"], "%v", tc.allow)
			np := b.Effective(nil, false)
			np.LoginIPAllowlist = pfx
			assert.NoError(t, b.Validate(np, false), "普通租户允许 %v", tc.allow)
		}
	}
}

func TestAllowlist(t *testing.T) {
	t.Parallel()
	pfx, err := biz.ParseAllowlist([]string{"10.0.0.0/8", "192.168.1.7", "2001:db8::/32", "10.1.2.3/8"})
	require.NoError(t, err)
	assert.Equal(t, "10.0.0.0/8", pfx[3].String(), "规范化为网络地址")
	assert.Equal(t, "192.168.1.7/32", pfx[1].String())
	_, err = biz.ParseAllowlist([]string{"nope"})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	p := biz.SecurityPolicy{LoginIPAllowlist: pfx}
	assert.True(t, p.AllowsIP(netip.MustParseAddr("10.9.9.9")))
	assert.True(t, p.AllowsIP(netip.MustParseAddr("::ffff:10.9.9.9")), "IPv4 映射地址")
	assert.False(t, p.AllowsIP(netip.MustParseAddr("8.8.8.8")))
	assert.False(t, p.AllowsIP(netip.Addr{}), "无效地址在配置了白名单时不放行")
	assert.True(t, (&biz.SecurityPolicy{}).AllowsIP(netip.Addr{}), "未配置白名单不限制")
}
