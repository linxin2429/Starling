package biz_test

import (
	"context"
	"net/netip"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// authWrongPassword 是错误口令。
const authWrongPassword = "Wrong-Passw0rd!"

// authRejectCase 是登录流水线的一个拒绝分支。
type authRejectCase struct {
	name  string
	setup func(e *authEnv)
	in    func(in *biz.LoginInput)
	// reason 与 md 为期望的错误（md 为 nil 时不比较 metadata）。
	reason string
	md     map[string]string
	// metric 为期望的指标 result/platform；空表示不记录。
	metric string
	// log 为期望的登录日志失败原因；空表示不写日志。logTenant 默认 tenantA；logUser 为日志是否带 user_id。
	log       string
	logTenant uuid.UUID
	logUser   bool
	// verifies 为 argon2id 校验次数。
	verifies int
	check    func(t *testing.T, e *authEnv, err error)
}

// known 登记已知租户 acme 与只读快照。
func (e *authEnv) known(policy *biz.SecurityPolicy, user *biz.User) {
	e.knownTenant(authTenant())
	e.snapshot(tenantA, policy, user)
}

// platform 登记平台租户与只读快照。
func (e *authEnv) platform(policy *biz.SecurityPolicy, user *biz.User) {
	e.knownTenant(authPlatformTenant())
	e.snapshot(biz.PlatformTenantID, policy, user)
}

// captcha 预置验证码 cap-1（答案 AB3CD）。
func (e *authEnv) captcha() { e.state.captchas["cap-1"] = "ab3cd" }

// authWithCaptcha 在输入中带上预置验证码。
func authWithCaptcha(in *biz.LoginInput) { in.CaptchaID, in.CaptchaAnswer = "cap-1", "ab3cd" }

func authWithWrongPassword(in *biz.LoginInput) { in.Password = authWrongPassword }

// authLockedUser 返回库内锁定期内的用户。
func authLockedUser() *biz.User {
	u := authUser(tenantA)
	until := authNow.Add(10 * time.Minute)
	u.LockedUntil = &until
	return u
}

// runAuthRejects 依次执行拒绝分支（call 为 Login 或 ChangeExpiredPassword），断言错误、指标、登录日志与 argon2id 次数。
func runAuthRejects(t *testing.T, event biz.LoginEvent, cases []authRejectCase,
	call func(ctx context.Context, uc *biz.AuthUsecase, in biz.LoginInput) error,
) {
	t.Helper()
	for i := range cases {
		c := &cases[i]
		t.Run(c.name, func(t *testing.T) {
			e := newAuthEnv(t)
			e.recordLogs()
			if c.setup != nil {
				c.setup(e)
			}
			in := authInput(c.in)
			err := call(authPrincipalCtx(t), e.uc(), in)
			requireAuthReason(t, err, c.reason, c.md)
			if c.metric == "" {
				assert.Empty(t, e.metrics.attempts)
			} else {
				assert.Equal(t, []string{c.metric}, e.metrics.attempts)
			}
			assert.Equal(t, c.verifies, e.hasher.verifies, "argon2id 校验次数")
			assert.Zero(t, e.hasher.hashes, "拒绝分支不计算哈希")
			if c.log == "" {
				assert.Empty(t, e.logs)
			} else {
				require.Len(t, e.logs, 1)
				l := e.logs[0]
				wantTenant := c.logTenant
				if wantTenant == uuid.Nil {
					wantTenant = tenantA
				}
				assert.Equal(t, c.log, l.FailureReason)
				assert.Equal(t, wantTenant, l.TenantID)
				assert.Equal(t, event, l.Event)
				assert.False(t, l.Succeeded)
				assert.Equal(t, "system:iam", l.By)
				assert.Equal(t, authUsername, l.Username)
				assert.Equal(t, c.logUser, l.UserID != uuid.Nil, "user_id")
				assert.Equal(t, uuid.Nil, l.SessionID)
				if in.Client.Trusted {
					assert.Equal(t, authTrustedIP, l.ClientIP)
					assert.Equal(t, "Mozilla/5.0", l.UserAgent)
				} else {
					assert.False(t, l.ClientIP.IsValid())
					assert.Empty(t, l.UserAgent)
				}
			}
			if c.check != nil {
				c.check(t, e, err)
			}
		})
	}
}

// authLogin 调用 Login。
func authLogin(ctx context.Context, uc *biz.AuthUsecase, in biz.LoginInput) error {
	_, err := uc.Login(ctx, in)
	return err
}

func TestAuthLoginRejects(t *testing.T) {
	t.Parallel()
	unavailable := biz.ErrStateUnavailable
	tenantKey := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	cases := []authRejectCase{
		{
			name: "不可信来源限流", in: func(in *biz.LoginInput) { in.Client = authUntrusted },
			setup:  func(e *authEnv) { e.limiter.errs["untrusted:10.0.0.9"] = authRateLimited() },
			reason: errorx.ReasonRateLimited, md: map[string]string{"retry_after_ms": "1500"},
			metric: "rate_limited/tenant",
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, []string{"untrusted:10.0.0.9"}, e.limiter.calls)
			},
		},
		{
			name:   "可信来源按 IP 限流",
			setup:  func(e *authEnv) { e.limiter.errs["ip:203.0.113.7"] = authRateLimited() },
			reason: errorx.ReasonRateLimited, metric: "rate_limited/tenant",
		},
		{
			name: "登录名限流",
			setup: func(e *authEnv) {
				e.knownTenant(authTenant())
				e.limiter.errs["user:"+tenantKey] = authRateLimited()
			},
			reason: errorx.ReasonRateLimited, metric: "rate_limited/tenant",
		},
		{
			name: "限流器参数错误原样返回、不记指标",
			setup: func(e *authEnv) {
				e.limiter.errs["ip:203.0.113.7"] = errAuthBoom
			},
			reason: errorx.ReasonInternal,
			check:  func(t *testing.T, _ *authEnv, err error) { assert.ErrorIs(t, err, errAuthBoom) },
		},
		{
			name: "锁标记命中：存在的登录名不读库",
			setup: func(e *authEnv) {
				e.knownTenant(authTenant())
				e.state.locks[tenantKey] = authNow.Add(90*time.Second + 500*time.Millisecond)
			},
			reason: "ACCOUNT_LOCKED", md: map[string]string{"retry_after_seconds": "91"},
			metric: "locked/tenant", log: biz.LoginFailLocked,
		},
		{
			name: "锁标记命中：不存在的编码同样零次查询，日志写平台租户",
			in:   func(in *biz.LoginInput) { in.TenantCode = "nope" },
			setup: func(e *authEnv) {
				e.unknownTenant("nope")
				key := authSubjectKey(biz.LoginSubject{TenantCode: "nope", Username: authUsername})
				e.state.locks[key] = authNow.Add(100 * time.Millisecond)
			},
			reason: "ACCOUNT_LOCKED", md: map[string]string{"retry_after_seconds": "1"},
			metric: "locked/tenant", log: biz.LoginFailLocked, logTenant: biz.PlatformTenantID,
			check: func(t *testing.T, e *authEnv, _ error) {
				require.NotNil(t, e.logs[0].AttemptedTenantCode)
				assert.Equal(t, "nope", *e.logs[0].AttemptedTenantCode)
			},
		},
		{
			name: "锁标记格式非法：fail closed，不降级、不校验口令",
			setup: func(e *authEnv) {
				e.knownTenant(authTenant())
				e.state.errs["LockedUntil"] = errAuthBoom
			},
			reason: errorx.ReasonInternal,
			check: func(t *testing.T, e *authEnv, err error) {
				assert.ErrorIs(t, err, errAuthBoom)
				assert.Empty(t, e.metrics.fallbacks)
			},
		},
		{
			name: "平台租户锁标记不可用：UNAVAILABLE 且不读库",
			in:   func(in *biz.LoginInput) { in.TenantCode = biz.PlatformTenantCode },
			setup: func(e *authEnv) {
				e.knownTenant(authPlatformTenant())
				e.state.errs["LockedUntil"] = unavailable
			},
			reason: errorx.ReasonUnavailable, metric: "unavailable/platform",
			check: func(t *testing.T, e *authEnv, err error) {
				assert.Equal(t, 1, e.metrics.fallbacks["login_state"])
				assert.ErrorIs(t, err, biz.ErrStateUnavailable, "保留 Valkey 原始错误")
			},
		},
		{
			name: "租户编码不存在：未知租户执行同样两条查询并校验假哈希",
			in:   func(in *biz.LoginInput) { in.TenantCode = "nope" },
			setup: func(e *authEnv) {
				e.unknownTenant("nope")
				e.snapshot(uuid.Nil, nil, nil)
			},
			reason: "LOGIN_FAILED", md: map[string]string{}, metric: "failed/tenant",
			log: biz.LoginFailBadCredentials, logTenant: biz.PlatformTenantID, verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, "nope", *e.logs[0].AttemptedTenantCode)
				assert.Equal(t, 1, e.state.failures[authSubjectKey(biz.LoginSubject{TenantCode: "nope", Username: authUsername})])
				assert.Equal(t, 1, e.state.ipFailures["203.0.113.7"])
				assert.Equal(t, []uuid.UUID{biz.PlatformTenantID}, e.tx.tenants, "失败日志在平台租户的事务中写入")
			},
		},
		{
			name:   "用户不存在",
			setup:  func(e *authEnv) { e.known(authPolicy(nil), nil) },
			reason: "LOGIN_FAILED", md: map[string]string{}, metric: "failed/tenant",
			log: biz.LoginFailBadCredentials, verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 1, e.state.failures[tenantKey])
				assert.Nil(t, e.logs[0].AttemptedTenantCode)
			},
		},
		{
			name: "口令错误：Valkey、IP 与库内计数各加一",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", md: map[string]string{}, metric: "failed/tenant",
			log: biz.LoginFailBadCredentials, logUser: true, verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 1, e.state.failures[tenantKey])
				assert.Equal(t, 1, e.state.ipFailures["203.0.113.7"])
			},
		},
		{
			name: "验证码 ALWAYS 缺失",
			setup: func(e *authEnv) {
				e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaAlways }), authUser(tenantA))
			},
			reason: "CAPTCHA_REQUIRED", metric: "captcha_required/tenant", log: biz.LoginFailCaptchaRequired,
			logUser: true,
		},
		{
			name: "AFTER_FAILURES 计数 2：阈值 3 时不要求验证码",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.failures[tenantKey] = 2
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailBadCredentials, logUser: true,
			verifies: 1,
		},
		{
			name: "AFTER_FAILURES 计数 3：要求验证码，不计数",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.failures[tenantKey] = 3
			},
			reason: "CAPTCHA_REQUIRED", metric: "captcha_required/tenant", log: biz.LoginFailCaptchaRequired,
			logUser: true, check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 3, e.state.failures[tenantKey])
			},
		},
		{
			name: "IP 维度同一阈值：登录名计数 0 而 IP 计数 3",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.ipFailures["203.0.113.7"] = 3
			},
			reason: "CAPTCHA_REQUIRED", metric: "captcha_required/tenant", log: biz.LoginFailCaptchaRequired,
			logUser: true,
		},
		{
			name: "不可信来源不读也不写 IP 计数",
			in: func(in *biz.LoginInput) {
				in.Client = authUntrusted
				in.Password = authWrongPassword
			},
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.ipFailures["10.0.0.9"] = 9
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailBadCredentials, logUser: true,
			verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Zero(t, e.state.calls["IPFailures"])
				assert.Zero(t, e.state.calls["AddIPFailure"])
			},
		},
		{
			name: "NEVER：计数再高也不要求验证码",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaNever }), authUser(tenantA))
				e.state.failures[tenantKey], e.state.ipFailures["203.0.113.7"] = 4, 9
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailBadCredentials, logUser: true,
			verifies: 1,
		},
		{
			name: "不需要验证码时请求带的验证码不被消费",
			in: func(in *biz.LoginInput) {
				authWithCaptcha(in)
				in.Password = authWrongPassword
			},
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.captcha()
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailBadCredentials, logUser: true,
			verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Zero(t, e.state.calls["VerifyCaptcha"])
				assert.Contains(t, e.state.captchas, "cap-1")
			},
		},
		{
			name: "验证码错误：不计数、不校验口令",
			in:   func(in *biz.LoginInput) { in.CaptchaID, in.CaptchaAnswer = "cap-1", "zzzzz" },
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.failures[tenantKey] = 3
				e.captcha()
			},
			reason: "CAPTCHA_INVALID", metric: "captcha_invalid/tenant", log: biz.LoginFailCaptchaInvalid,
			logUser: true,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 3, e.state.failures[tenantKey])
				assert.NotContains(t, e.state.captchas, "cap-1", "一次性")
			},
		},
		{
			name: "验证码校验时 Valkey 不可用",
			in:   authWithCaptcha,
			setup: func(e *authEnv) {
				e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaAlways }), authUser(tenantA))
				e.state.errs["VerifyCaptcha"] = unavailable
			},
			reason: errorx.ReasonUnavailable, metric: "unavailable/tenant",
		},
		{
			name: "库内锁定 + 正确口令 + NeedsRehash：与口令错误相同的 LOGIN_FAILED，不计算哈希",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authLockedUser())
				e.hasher.rehash = true
			},
			reason: "LOGIN_FAILED", md: map[string]string{}, metric: "failed/tenant", log: biz.LoginFailLocked,
			logUser: true, verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 1, e.metrics.dbLocked)
				assert.Equal(t, 1, e.state.failures[tenantKey], "Valkey 照常计数（与不存在的登录名对称）")
				assert.Equal(t, 1, e.state.ipFailures["203.0.113.7"], "IP 照常计数")
				assert.Zero(t, e.state.calls["Lock"])
			},
		},
		{
			name:   "库内锁定 + 错误口令：响应、日志与指标与正确口令相同",
			in:     authWithWrongPassword,
			setup:  func(e *authEnv) { e.known(authPolicy(nil), authLockedUser()) },
			reason: "LOGIN_FAILED", md: map[string]string{}, metric: "failed/tenant", log: biz.LoginFailLocked,
			logUser: true, verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 1, e.metrics.dbLocked)
				assert.Equal(t, 1, e.state.failures[tenantKey])
			},
		},
		{
			name: "库内锁定时 Valkey 计数的非不可用错误原样返回",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authLockedUser())
				e.state.errs["AddFailure"] = errAuthBoom
			},
			reason: errorx.ReasonInternal, verifies: 1,
			check: func(t *testing.T, _ *authEnv, err error) { assert.ErrorIs(t, err, errAuthBoom) },
		},
		{
			name: "租户停用：口令正确后才返回，不计算哈希",
			setup: func(e *authEnv) {
				t := authTenant()
				t.State = biz.TenantDisabled
				e.knownTenant(t)
				e.snapshot(tenantA, authPolicy(nil), authUser(tenantA))
				e.hasher.rehash = true
			},
			reason: "TENANT_DISABLED", metric: "denied/tenant", log: biz.LoginFailTenantDisabled, logUser: true,
			verifies: 1,
		},
		{
			name: "租户停用 + 错误口令：LOGIN_FAILED",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				t := authTenant()
				t.State = biz.TenantDisabled
				e.knownTenant(t)
				e.snapshot(tenantA, authPolicy(nil), authUser(tenantA))
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailBadCredentials, logUser: true,
			verifies: 1,
		},
		{
			name: "用户禁用",
			setup: func(e *authEnv) {
				u := authUser(tenantA)
				u.State = biz.UserDisabled
				e.known(authPolicy(nil), u)
				e.hasher.rehash = true
			},
			reason: "USER_DISABLED", metric: "denied/tenant", log: biz.LoginFailUserDisabled, logUser: true,
			verifies: 1,
		},
		{
			name: "IP 不在白名单",
			setup: func(e *authEnv) {
				e.known(authPolicy(func(p *biz.SecurityPolicy) {
					p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
				}), authUser(tenantA))
				e.hasher.rehash = true
			},
			reason: "LOGIN_IP_DENIED", metric: "denied/tenant", log: biz.LoginFailIPDenied, logUser: true,
			verifies: 1,
		},
		{
			name: "不可信来源在白名单非空时拒绝",
			in:   func(in *biz.LoginInput) { in.Client = authUntrusted },
			setup: func(e *authEnv) {
				e.known(authPolicy(func(p *biz.SecurityPolicy) {
					p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
				}), authUser(tenantA))
			},
			reason: "LOGIN_IP_DENIED", metric: "denied/tenant", log: biz.LoginFailIPDenied, logUser: true,
			verifies: 1,
		},
		{
			name: "平台租户强制白名单：空白名单拒绝",
			in: func(in *biz.LoginInput) {
				in.TenantCode = biz.PlatformTenantCode
				authWithCaptcha(in)
			},
			setup: func(e *authEnv) {
				e.bounds.Platform.RequireLoginAllowlist = true
				e.platform(authPolicy(nil), authUser(biz.PlatformTenantID))
				e.captcha()
			},
			reason: "LOGIN_IP_DENIED", metric: "denied/platform", log: biz.LoginFailIPDenied,
			logTenant: biz.PlatformTenantID, logUser: true, verifies: 1,
		},
		{
			name: "口令需改密",
			setup: func(e *authEnv) {
				u := authUser(tenantA)
				u.PasswordChangeRequired = true
				e.known(authPolicy(nil), u)
				e.hasher.rehash = true
			},
			reason: "PASSWORD_EXPIRED", metric: "password_expired/tenant", log: biz.LoginFailPasswordExpired,
			logUser: true, verifies: 1,
		},
		{
			name: "口令超过最长使用期限",
			setup: func(e *authEnv) {
				u := authUser(tenantA)
				u.PasswordUpdatedAt = authNow.Add(-91 * 24 * time.Hour)
				e.known(authPolicy(nil), u)
			},
			reason: "PASSWORD_EXPIRED", metric: "password_expired/tenant", log: biz.LoginFailPasswordExpired,
			logUser: true, verifies: 1,
		},
		{
			name: "argon2id 排队超时",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.hasher.verifyErr = biz.ErrUnavailable
			},
			reason: errorx.ReasonUnavailable, metric: "unavailable/tenant", verifies: 1,
		},
		{
			name: "降级：进程内计数、AFTER_FAILURES 未达阈值照常处理",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.errs["LockedUntil"] = unavailable
				e.local.counts[tenantKey] = 2
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailBadCredentials, logUser: true,
			verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 3, e.local.counts[tenantKey])
				assert.Zero(t, e.state.calls["Failures"]+e.state.calls["AddFailure"]+e.state.calls["AddIPFailure"])
				assert.Equal(t, 1, e.metrics.fallbacks["login_state"])
			},
		},
		{
			name: "降级 + ALWAYS：UNAVAILABLE",
			setup: func(e *authEnv) {
				e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaAlways }), authUser(tenantA))
				e.state.errs["LockedUntil"] = unavailable
			},
			reason: errorx.ReasonUnavailable, metric: "unavailable/tenant",
			check: func(t *testing.T, _ *authEnv, err error) {
				assert.ErrorIs(t, err, biz.ErrStateUnavailable, "保留 Valkey 原始错误")
			},
		},
		{
			name: "降级 + 进程内计数达到阈值：UNAVAILABLE",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.errs["LockedUntil"] = unavailable
				e.local.counts[tenantKey] = 3
			},
			reason: errorx.ReasonUnavailable, metric: "unavailable/tenant",
			check: func(t *testing.T, _ *authEnv, err error) {
				assert.ErrorIs(t, err, biz.ErrStateUnavailable, "保留 Valkey 原始错误")
			},
		},
		{
			name: "降级时库内锁定照常，进程内照常计数",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authLockedUser())
				e.state.errs["LockedUntil"] = unavailable
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailLocked, logUser: true, verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 1, e.local.counts[tenantKey])
				assert.Zero(t, e.state.calls["AddFailure"]+e.state.calls["AddIPFailure"])
			},
		},
		{
			name: "平台租户读计数时才发现降级：UNAVAILABLE",
			in: func(in *biz.LoginInput) {
				in.TenantCode = biz.PlatformTenantCode
				authWithCaptcha(in)
			},
			setup: func(e *authEnv) {
				e.platform(authPolicy(nil), authUser(biz.PlatformTenantID))
				e.state.errs["Failures"] = unavailable
			},
			reason: errorx.ReasonUnavailable, metric: "unavailable/platform",
			check: func(t *testing.T, _ *authEnv, err error) {
				assert.ErrorIs(t, err, biz.ErrStateUnavailable, "保留 Valkey 原始错误")
			},
		},
		{
			name: "读失败计数的非不可用错误原样返回",
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.errs["Failures"] = errAuthBoom
			},
			reason: errorx.ReasonInternal,
		},
		{
			name: "写失败计数的非不可用错误原样返回",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.state.errs["AddFailure"] = errAuthBoom
			},
			reason: errorx.ReasonInternal, verifies: 1,
		},
		{
			name: "库内失败计数出错原样返回",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authUser(tenantA))
				e.auth.EXPECT().RecordLoginFailure(gomock.Any(), tenantA, authUserID, gomock.Any(), gomock.Any()).
					Return(nil, errAuthBoom)
			},
			reason: errorx.ReasonInternal, verifies: 1,
		},
		{
			name: "读租户出错原样返回",
			setup: func(e *authEnv) {
				e.tenants.EXPECT().GetTenantByCode(gomock.Any(), authCode).Return(nil, errAuthBoom)
			},
			reason: errorx.ReasonInternal,
		},
		{
			name: "已知租户读策略出错（数据损坏）原样返回",
			setup: func(e *authEnv) {
				e.knownTenant(authTenant())
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(nil, biz.ErrTenantNotFound)
			},
			reason: "TENANT_NOT_FOUND",
		},
		{
			name: "读用户出错原样返回",
			setup: func(e *authEnv) {
				e.knownTenant(authTenant())
				e.policies.EXPECT().GetSecurityPolicy(gomock.Any(), tenantA).Return(authPolicy(nil), nil)
				e.users.EXPECT().GetUserByUsername(gomock.Any(), tenantA, authUsername, biz.LockNone).
					Return(nil, errAuthBoom)
			},
			reason: errorx.ReasonInternal,
		},
	}
	runAuthRejects(t, biz.LoginEventLogin, cases, authLogin)
}

// TestAuthLoginIndistinguishable 断言租户不存在、用户不存在、口令错误三者的错误完全相同，都执行一次 argon2id、都写一条
// 登录日志，且 Valkey 失败计数按同一语义（租户键 + 登录名）递增。
func TestAuthLoginIndistinguishable(t *testing.T) {
	t.Parallel()
	type outcome struct {
		err      error
		verifies int
		logs     int
		count    int
	}
	run := func(t *testing.T, setup func(e *authEnv) biz.LoginSubject, in func(in *biz.LoginInput)) outcome {
		e := newAuthEnv(t)
		e.recordLogs()
		sub := setup(e)
		_, err := e.uc().Login(t.Context(), authInput(in))
		return outcome{err: err, verifies: e.hasher.verifies, logs: len(e.logs), count: e.state.failures[authSubjectKey(sub)]}
	}
	noTenant := run(t, func(e *authEnv) biz.LoginSubject {
		e.unknownTenant("ghost")
		e.snapshot(uuid.Nil, nil, nil)
		return biz.LoginSubject{TenantCode: "ghost", Username: authUsername}
	}, func(in *biz.LoginInput) { in.TenantCode = "ghost" })
	noUser := run(t, func(e *authEnv) biz.LoginSubject {
		e.known(authPolicy(nil), nil)
		return biz.LoginSubject{TenantID: tenantA, Username: authUsername}
	}, nil)
	badPassword := run(t, func(e *authEnv) biz.LoginSubject {
		e.known(authPolicy(nil), authUser(tenantA))
		e.failureRecorded(tenantA, 1)
		return biz.LoginSubject{TenantID: tenantA, Username: authUsername}
	}, authWithWrongPassword)
	for _, o := range []outcome{noTenant, noUser, badPassword} {
		assert.Equal(t, noTenant.err, o.err)
		assert.Equal(t, errorx.From(noTenant.err).Message(), errorx.From(o.err).Message())
		assert.Equal(t, outcome{err: o.err, verifies: 1, logs: 1, count: 1}, o)
	}
}

// TestAuthLoginSuccess 断言成功路径：会话各列、令牌声明、登录日志、认证列写回、失败计数清除与指标；匿名方法上携带的
// apigw 主体不会成为操作者；非 padm 不记审计。
func TestAuthLoginSuccess(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.known(authPolicy(nil), authUser(tenantA))
	key := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	e.state.failures[key] = 2
	role := &biz.Role{ID: authRoleID, TenantID: tenantA, Code: "ops", DataScope: biz.DataScopeAll, Permissions: []string{"device:*:*"}}
	e.session(authSessionSetup{tenant: authTenant(), roles: []*biz.Role{role}, active: []uuid.UUID{authOldSID}}, authUser(tenantA))

	tokens, err := e.uc().Login(authPrincipalCtx(t), authInput(func(in *biz.LoginInput) { in.Username = "  ALICE " }))
	require.NoError(t, err)
	require.Len(t, e.inserted, 1)
	s := e.inserted[0]
	sid := s.ID
	assert.Equal(t, biz.Session{
		ID: sid, TenantID: tenantA, UserID: authUserID, State: biz.SessionActive, AuthMethods: []string{"pwd"},
		ClientIP: authTrustedIP, UserAgent: "Mozilla/5.0", RefreshSalt: []byte("salt-0123456789abcdef0123456789ab"),
		RefreshGeneration: 1, RefreshedAt: authNow, IdleExpireAt: authNow.Add(2 * time.Hour),
		AbsoluteExpireAt: authNow.Add(7 * 24 * time.Hour), Revision: 1, CreatedAt: authNow, UpdatedAt: authNow,
		CreatedBy: "user:" + authUserID.String(), UpdatedBy: "user:" + authUserID.String(),
	}, *s)
	passwordExpire := authNow.Add(-24 * time.Hour).Add(90 * 24 * time.Hour)
	assert.Equal(t, &biz.IssuedTokens{
		AccessToken: "at:" + sid.String(), AccessExpireAt: authNow.Add(15 * time.Minute),
		RefreshToken:    "rt:" + tenantA.String() + ":" + sid.String() + ":1:salt",
		RefreshExpireAt: authNow.Add(2 * time.Hour), TenantID: tenantA, UserID: authUserID, SessionID: sid,
		PasswordExpireAt: &passwordExpire,
	}, tokens)
	assert.Equal(t, []biz.AccessClaims{{
		TenantID: tenantA, UserID: authUserID, SessionID: sid, Roles: []string{"ops"}, Scope: biz.DataScopeAll,
		PermVersion: 11, UserVersion: 7,
	}}, e.signer.claims)
	assert.Equal(t, []biz.LoginLogEntry{{
		TenantID: tenantA, UserID: authUserID, Username: authUsername, Event: biz.LoginEventLogin, Succeeded: true,
		ClientIP: authTrustedIP, UserAgent: "Mozilla/5.0", SessionID: sid, At: authNow,
		By: "user:" + authUserID.String(),
	}}, e.logs)
	assert.Equal(t, []string{"user:" + authUserID.String()}, e.logCtxBy, "成功日志在被认证用户之下写入")
	assert.Equal(t, []string{""}, e.rehashes, "NeedsRehash 为假时不写回哈希")
	assert.Zero(t, e.hasher.hashes)
	assert.NotContains(t, e.state.failures, key, "成功后清除失败计数")
	assert.Equal(t, []string{"succeeded/tenant"}, e.metrics.attempts)
	assert.Equal(t, map[string]int{"access": 1, "refresh": 1}, e.metrics.issued)
	assert.Zero(t, e.metrics.padm)
	assert.Empty(t, e.events.events, "未超过会话上限不挤下线")
	assert.Equal(t, []uuid.UUID{tenantA}, e.tx.tenants, "只有会话事务")
	assert.Equal(t, 1, e.tx.snapshots)
}

func TestAuthLoginDefaultTenantAndDegradedClear(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.defCode = authCode
	e.known(authPolicy(nil), authUser(tenantA))
	e.session(authSessionSetup{tenant: authTenant()}, authUser(tenantA))
	e.state.errs["LockedUntil"] = biz.ErrStateUnavailable
	key := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	e.local.counts[key] = 1

	_, err := e.uc().Login(t.Context(), authInput(func(in *biz.LoginInput) { in.TenantCode = "" }))
	require.NoError(t, err)
	assert.Equal(t, 1, e.local.cleared, "降级时清除进程内计数")
	assert.Zero(t, e.state.calls["ClearFailures"])
	assert.Equal(t, []string{"user:" + key}, e.limiter.calls[1:], "默认租户编码参与登录名限流")
}

func TestAuthLoginClearFailuresErrorIgnored(t *testing.T) {
	t.Parallel()
	for _, clearErr := range []error{biz.ErrStateUnavailable, errAuthBoom} {
		e := newAuthEnv(t)
		e.recordLogs()
		e.known(authPolicy(nil), authUser(tenantA))
		e.session(authSessionSetup{tenant: authTenant()}, authUser(tenantA))
		e.state.errs["ClearFailures"] = clearErr

		tokens, err := e.uc().Login(t.Context(), authInput(nil))
		require.NoError(t, err, "会话已提交，清除失败不改变响应")
		assert.NotNil(t, tokens)
		assert.Equal(t, []string{"succeeded/tenant"}, e.metrics.attempts)
	}
}

// TestAuthLoginPlatformAdmin 断言 padm 登录：令牌 padm、session.created 审计（Auditor 1 次，操作者为本人）与告警指标。
func TestAuthLoginPlatformAdmin(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.recordAudits(1)
	e.bounds.Platform.RequireLoginAllowlist = true
	policy := authPolicy(func(p *biz.SecurityPolicy) {
		p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("203.0.113.0/24")}
	})
	user := authUser(biz.PlatformTenantID)
	e.platform(policy, user)
	e.captcha()
	padm := &biz.Role{
		ID: authRoleID, TenantID: biz.PlatformTenantID, Code: biz.TemplatePlatformSuperAdmin,
		TemplateCode: biz.TemplatePlatformSuperAdmin, DataScope: biz.DataScopeAll,
	}
	e.session(authSessionSetup{tenant: authPlatformTenant(), roles: []*biz.Role{padm}}, user)

	tokens, err := e.uc().Login(authPrincipalCtx(t), authInput(func(in *biz.LoginInput) {
		in.TenantCode = biz.PlatformTenantCode
		authWithCaptcha(in)
	}))
	require.NoError(t, err)
	require.Len(t, e.signer.claims, 1)
	assert.True(t, e.signer.claims[0].PlatformAdmin)
	assert.Equal(t, biz.PlatformTenantID, tokens.TenantID)
	assert.Equal(t, []string{"succeeded/platform"}, e.metrics.attempts)
	assert.Equal(t, 1, e.metrics.padm)
	require.Len(t, e.audits, 1)
	a := e.audits[0]
	assert.Equal(t, "session", a.Entity)
	assert.Equal(t, "created", a.Action)
	assert.Equal(t, biz.PlatformTenantID, a.TenantID)
	assert.Equal(t, biz.UserActor(biz.PlatformTenantID, authUserID, "Alice", tokens.SessionID), a.Actor)
	// 平台租户会话策略按平台边界收紧（空闲 30 分钟）。
	assert.Equal(t, authNow.Add(30*time.Minute), e.inserted[0].IdleExpireAt)
}

// TestAuthLoginSessionLimit 断言达到上限时挤下线最早的会话（Versions.RevokeSessions 收到最早的 n 个并发布 token.revoked）。
func TestAuthLoginSessionLimit(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		max    int
		active []uuid.UUID
		revoke []uuid.UUID
	}{
		{"未达上限", 3, []uuid.UUID{authOldSID, authOldSID2}, nil},
		{"达到上限挤下线最早一个", 2, []uuid.UUID{authOldSID, authOldSID2}, []uuid.UUID{authOldSID}},
		{"超出上限（策略收紧）挤下线最早的两个", 1, []uuid.UUID{authOldSID, authOldSID2}, []uuid.UUID{authOldSID, authOldSID2}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newAuthEnv(t)
			e.recordLogs()
			e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Session.MaxSessionsPerUser = c.max }), authUser(tenantA))
			e.session(authSessionSetup{tenant: authTenant(), active: c.active, revoke: c.revoke}, authUser(tenantA))
			_, err := e.uc().Login(t.Context(), authInput(nil))
			require.NoError(t, err)
			if c.revoke == nil {
				assert.Empty(t, e.events.events)
				return
			}
			require.Len(t, e.events.events, 1)
			p, ok := e.events.events[0].Payload.(biz.TokenRevoked)
			require.True(t, ok)
			assert.Equal(t, c.revoke, p.SessionIDs)
			assert.Equal(t, biz.RevokeSessionLimit, p.Reason)
		})
	}
}

// TestAuthLoginLockOrder 断言会话事务的锁与读取顺序：ShareTenant → GetUser(LockUpdate) → GetTenantSetting → SubjectRoles
// → ActiveSessionIDs → RevokeSessions → InsertSession → RecordLoginSuccess → WriteLoginLog。
func TestAuthLoginLockOrder(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Session.MaxSessionsPerUser = 2 }), authUser(tenantA))
	anyArg := gomock.Any()
	gomock.InOrder(
		e.auth.EXPECT().ShareTenant(anyArg, tenantA).Return(authTenant(), nil),
		e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockUpdate).Return(authUser(tenantA), nil),
		e.settings.EXPECT().GetTenantSetting(anyArg, tenantA).Return(&biz.TenantSetting{PermVersion: 3}, nil),
		e.roles.EXPECT().SubjectRoles(anyArg, tenantA, biz.SubjectUser, authUserID).Return(nil, nil),
		e.sessions.EXPECT().ActiveSessionIDs(anyArg, tenantA, authUserID, authNow).
			Return([]uuid.UUID{authOldSID, authOldSID2}, nil),
		e.revoker.EXPECT().RevokeSessions(anyArg, tenantA, authUserID, []uuid.UUID{authOldSID}, "session_limit").
			Return([]uuid.UUID{authOldSID}, nil),
		e.sessions.EXPECT().InsertSession(anyArg, anyArg).Return(nil),
		e.auth.EXPECT().RecordLoginSuccess(anyArg, tenantA, authUserID, authNow, authTrustedIP, "").Return(nil),
		e.logWrite.EXPECT().WriteLoginLog(anyArg, anyArg).Return(nil),
	)
	_, err := e.uc().Login(t.Context(), authInput(nil))
	require.NoError(t, err)
}

// TestAuthLoginRehash 断言重新哈希在全部判定通过后、事务外执行并写回；排队超时返回 UNAVAILABLE 且不建会话。
func TestAuthLoginRehash(t *testing.T) {
	t.Parallel()
	t.Run("写回", func(t *testing.T) {
		e := newAuthEnv(t)
		e.recordLogs()
		e.hasher.rehash = true
		e.known(authPolicy(nil), authUser(tenantA))
		e.session(authSessionSetup{tenant: authTenant()}, authUser(tenantA))
		_, err := e.uc().Login(t.Context(), authInput(nil))
		require.NoError(t, err)
		assert.Equal(t, 1, e.hasher.hashes)
		assert.Equal(t, []string{"h:" + authPassword}, e.rehashes)
	})
	t.Run("排队超时", func(t *testing.T) {
		e := newAuthEnv(t)
		e.recordLogs()
		e.hasher.rehash = true
		e.hasher.hashErr = biz.ErrUnavailable
		e.known(authPolicy(nil), authUser(tenantA))
		_, err := e.uc().Login(t.Context(), authInput(nil))
		requireAuthReason(t, err, errorx.ReasonUnavailable, nil)
		assert.Equal(t, []string{"unavailable/tenant"}, e.metrics.attempts)
		assert.Empty(t, e.logs)
		assert.Empty(t, e.tx.tenants, "不开会话事务")
	})
	t.Run("其他哈希错误", func(t *testing.T) {
		e := newAuthEnv(t)
		e.hasher.rehash = true
		e.hasher.hashErr = errAuthBoom
		e.known(authPolicy(nil), authUser(tenantA))
		_, err := e.uc().Login(t.Context(), authInput(nil))
		require.ErrorIs(t, err, errAuthBoom)
	})
}

// TestAuthLoginRecheck 断言锁内复核失败（期间被停用、禁用、删除、改密、锁定或要求改密）时不建会话，在同一事务写登录日志。
func TestAuthLoginRecheck(t *testing.T) {
	t.Parallel()
	disabledTenant := authTenant()
	disabledTenant.State = biz.TenantDisabled
	mutated := func(f func(u *biz.User)) *biz.User {
		u := authUser(tenantA)
		f(u)
		return u
	}
	cases := []struct {
		name    string
		tenant  *biz.Tenant
		user    *biz.User
		userErr error
		reason  string
		metric  string
		log     string
	}{
		{"租户期间被停用", disabledTenant, nil, nil, "TENANT_DISABLED", "denied/tenant", biz.LoginFailTenantDisabled},
		{"用户期间被删除", authTenant(), nil, biz.ErrUserNotFound, "LOGIN_FAILED", "failed/tenant", biz.LoginFailUserChanged},
		{
			"口令期间被修改", authTenant(), mutated(func(u *biz.User) { u.PasswordHash = "h:other" }), nil,
			"LOGIN_FAILED", "failed/tenant", biz.LoginFailUserChanged,
		},
		{
			"用户期间被禁用", authTenant(), mutated(func(u *biz.User) { u.State = biz.UserDisabled }), nil,
			"USER_DISABLED", "denied/tenant", biz.LoginFailUserDisabled,
		},
		{
			"用户期间被锁定", authTenant(), mutated(func(u *biz.User) {
				until := authNow.Add(time.Minute)
				u.LockedUntil = &until
			}), nil, "LOGIN_FAILED", "failed/tenant", biz.LoginFailLocked,
		},
		{
			"期间被要求改密", authTenant(), mutated(func(u *biz.User) { u.PasswordChangeRequired = true }), nil,
			"PASSWORD_EXPIRED", "password_expired/tenant", biz.LoginFailPasswordExpired,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newAuthEnv(t)
			e.recordLogs()
			e.known(authPolicy(nil), authUser(tenantA))
			e.auth.EXPECT().ShareTenant(gomock.Any(), tenantA).Return(c.tenant, nil)
			if c.tenant.Active() {
				e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(c.user, c.userErr)
			}
			_, err := e.uc().Login(t.Context(), authInput(nil))
			requireAuthReason(t, err, c.reason, nil)
			assert.Equal(t, []string{c.metric}, e.metrics.attempts)
			require.Len(t, e.logs, 1)
			assert.Equal(t, c.log, e.logs[0].FailureReason)
			assert.Equal(t, authUserID, e.logs[0].UserID)
			assert.Equal(t, "system:iam", e.logs[0].By)
			assert.Empty(t, e.inserted)
			assert.Empty(t, e.metrics.issued)
		})
	}
}

// TestAuthLoginSessionTxErrors 断言会话事务中的错误原样返回（不签发令牌、不记成功指标）。
func TestAuthLoginSessionTxErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		setup func(e *authEnv)
	}{
		{"ShareTenant", func(e *authEnv) {
			e.auth.EXPECT().ShareTenant(gomock.Any(), tenantA).Return(nil, errAuthBoom)
		}},
		{"GetUser", func(e *authEnv) {
			e.auth.EXPECT().ShareTenant(gomock.Any(), tenantA).Return(authTenant(), nil)
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(nil, errAuthBoom)
		}},
		{"GetTenantSetting", func(e *authEnv) {
			e.auth.EXPECT().ShareTenant(gomock.Any(), tenantA).Return(authTenant(), nil)
			e.users.EXPECT().GetUser(gomock.Any(), tenantA, authUserID, biz.LockUpdate).Return(authUser(tenantA), nil)
			e.settings.EXPECT().GetTenantSetting(gomock.Any(), tenantA).Return(nil, errAuthBoom)
		}},
		{"签发失败回滚", func(e *authEnv) {
			e.session(authSessionSetup{tenant: authTenant()}, authUser(tenantA))
			e.signer.err = errAuthBoom
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newAuthEnv(t)
			e.recordLogs()
			e.known(authPolicy(nil), authUser(tenantA))
			c.setup(e)
			_, err := e.uc().Login(t.Context(), authInput(nil))
			require.ErrorIs(t, err, errAuthBoom)
			assert.Empty(t, e.metrics.attempts)
			assert.Empty(t, e.metrics.issued)
		})
	}
}

// TestAuthLoginLockout 断言第 max_failures 次失败写 Valkey 锁标记与库内锁定；锁定期内返回 ACCOUNT_LOCKED；锁到期后
// 计数从 0 开始，不会「每次错误即重新加锁」。
func TestAuthLoginLockout(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaNever }), authUser(tenantA))
	// 库内返回的锁定时间与 Valkey 路径的 now + lock_duration 不同：锁标记的值只能来自 Valkey 计数。
	dbUntil := authNow.Add(30 * time.Minute)
	gomock.InOrder(
		e.auth.EXPECT().RecordLoginFailure(gomock.Any(), tenantA, authUserID, authNow, gomock.Any()).
			Return(nil, nil).Times(4),
		e.auth.EXPECT().RecordLoginFailure(gomock.Any(), tenantA, authUserID, authNow, gomock.Any()).
			Return(&dbUntil, nil),
	)
	uc := e.uc()
	key := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	for i := range 5 {
		_, err := uc.Login(t.Context(), authInput(authWithWrongPassword))
		requireAuthReason(t, err, "LOGIN_FAILED", nil)
		if i < 4 {
			assert.Equal(t, i+1, e.state.failures[key])
		}
	}
	assert.Equal(t, authNow.Add(15*time.Minute), e.state.locks[key], "第 5 次失败按 Valkey 计数写锁标记")
	assert.NotContains(t, e.state.failures, key, "写锁时删除计数")

	_, err := uc.Login(t.Context(), authInput(nil))
	requireAuthReason(t, err, "ACCOUNT_LOCKED", map[string]string{"retry_after_seconds": "900"})

	e.clk.Advance(15*time.Minute + time.Second)
	e.auth.EXPECT().RecordLoginFailure(gomock.Any(), tenantA, authUserID, gomock.Any(), gomock.Any()).Return(nil, nil)
	_, err = uc.Login(t.Context(), authInput(authWithWrongPassword))
	requireAuthReason(t, err, "LOGIN_FAILED", nil)
	assert.Equal(t, 1, e.state.failures[key], "锁到期后从 0 重新计数")
	assert.Equal(t, 1, e.state.calls["Lock"], "不会每次错误即重新加锁")
}

// TestAuthLoginDBLockNotBackfilled 断言 Valkey 锁标记只由 Valkey 计数产生：库内计数达到上限（返回 locked_until）而
// Valkey 计数仍低于上限时不写锁标记，响应仍为 LOGIN_FAILED。
func TestAuthLoginDBLockNotBackfilled(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaNever }), authUser(tenantA))
	key := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	e.state.failures[key] = 1
	dbUntil := authNow.Add(30 * time.Minute)
	e.auth.EXPECT().RecordLoginFailure(gomock.Any(), tenantA, authUserID, authNow, gomock.Any()).Return(&dbUntil, nil)
	_, err := e.uc().Login(t.Context(), authInput(authWithWrongPassword))
	requireAuthReason(t, err, "LOGIN_FAILED", map[string]string{})
	assert.Zero(t, e.state.calls["Lock"], "不因库内锁定补写锁标记")
	assert.NotContains(t, e.state.locks, key)
	assert.Equal(t, 2, e.state.failures[key])
}

// authAttemptSeq 以同一输入连续登录 n 次（返回 CAPTCHA_REQUIRED 时带上预置验证码重试一次），返回各次响应的 reason。
func authAttemptSeq(t *testing.T, e *authEnv, n int) []string {
	t.Helper()
	uc := e.uc()
	var seq []string
	for range n {
		_, err := uc.Login(t.Context(), authInput(nil))
		seq = append(seq, errorx.ReasonOf(err))
		if errorx.IsReason(err, "CAPTCHA_REQUIRED") {
			e.captcha()
			_, err = uc.Login(t.Context(), authInput(authWithCaptcha))
			seq = append(seq, errorx.ReasonOf(err))
		}
	}
	return seq
}

// TestAuthLoginDBLockedSymmetric 断言库内锁定而 Valkey 没有锁标记（锁标记写入失败、丢失或 Valkey 降级）时，存在的登录名
// （正确口令）与不存在的登录名在连续 max_failures + 1 次尝试中得到相同的响应序列与 Valkey / 进程内计数，验证码与锁标记的
// 出现时机不泄露登录名是否存在。
func TestAuthLoginDBLockedSymmetric(t *testing.T) {
	t.Parallel()
	key := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	type outcome struct {
		Seq                            []string
		AddFailure, Lock, AddIPFailure int
		Locks, Local                   int
	}
	run := func(t *testing.T, user *biz.User, degraded bool) outcome {
		e := newAuthEnv(t)
		e.recordLogs()
		e.known(authPolicy(nil), user)
		if degraded {
			e.state.errs["LockedUntil"] = biz.ErrStateUnavailable
		}
		seq := authAttemptSeq(t, e, 6)
		return outcome{
			Seq: seq, AddFailure: e.state.calls["AddFailure"], Lock: e.state.calls["Lock"],
			AddIPFailure: e.state.calls["AddIPFailure"], Locks: len(e.state.locks), Local: e.local.counts[key],
		}
	}
	t.Run("Valkey 可用", func(t *testing.T) {
		t.Parallel()
		existing, missing := run(t, authLockedUser(), false), run(t, nil, false)
		assert.Equal(t, missing, existing)
		assert.Equal(t, outcome{
			Seq: []string{
				"LOGIN_FAILED", "LOGIN_FAILED", "LOGIN_FAILED", "CAPTCHA_REQUIRED", "LOGIN_FAILED",
				"CAPTCHA_REQUIRED", "LOGIN_FAILED", "ACCOUNT_LOCKED",
			},
			AddFailure: 5, Lock: 1, AddIPFailure: 5, Locks: 1,
		}, existing)
	})
	t.Run("Valkey 降级", func(t *testing.T) {
		t.Parallel()
		existing, missing := run(t, authLockedUser(), true), run(t, nil, true)
		assert.Equal(t, missing, existing)
		assert.Equal(t, outcome{
			Seq: []string{
				"LOGIN_FAILED", "LOGIN_FAILED", "LOGIN_FAILED", errorx.ReasonUnavailable, errorx.ReasonUnavailable,
				errorx.ReasonUnavailable,
			},
			Local: 3,
		}, existing)
	})
}

// TestAuthLoginLockUnavailable 断言写锁标记时 Valkey 不可用只计降级指标、不重复计入进程内计数。
func TestAuthLoginLockUnavailable(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaNever }), authUser(tenantA))
	key := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	e.state.failures[key] = 4
	e.state.errs["Lock"] = biz.ErrStateUnavailable
	e.failureRecorded(tenantA, 1)
	_, err := e.uc().Login(t.Context(), authInput(authWithWrongPassword))
	requireAuthReason(t, err, "LOGIN_FAILED", nil)
	assert.Equal(t, 1, e.metrics.fallbacks["login_state"])
	assert.Empty(t, e.local.counts)
	assert.Equal(t, 1, e.state.ipFailures["203.0.113.7"], "IP 计数照常")

	e2 := newAuthEnv(t)
	e2.recordLogs()
	e2.known(authPolicy(func(p *biz.SecurityPolicy) { p.Captcha.Mode = biz.CaptchaNever }), authUser(tenantA))
	e2.state.failures[key] = 4
	e2.state.errs["Lock"] = errAuthBoom
	_, err = e2.uc().Login(t.Context(), authInput(authWithWrongPassword))
	require.ErrorIs(t, err, errAuthBoom)
}

// TestAuthLoginAddFailureUnavailable 断言递增失败计数时 Valkey 不可用：改用进程内计数，不再递增 IP 计数。
func TestAuthLoginAddFailureUnavailable(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.known(authPolicy(nil), authUser(tenantA))
	e.state.errs["AddFailure"] = biz.ErrStateUnavailable
	e.failureRecorded(tenantA, 1)
	_, err := e.uc().Login(t.Context(), authInput(authWithWrongPassword))
	requireAuthReason(t, err, "LOGIN_FAILED", nil)
	key := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	assert.Equal(t, 1, e.local.counts[key])
	assert.Zero(t, e.state.calls["AddIPFailure"])
	require.Len(t, e.logs, 1)

	e2 := newAuthEnv(t)
	e2.recordLogs()
	e2.known(authPolicy(nil), authUser(tenantA))
	e2.state.errs["AddIPFailure"] = errAuthBoom
	_, err = e2.uc().Login(t.Context(), authInput(authWithWrongPassword))
	require.ErrorIs(t, err, errAuthBoom)
}

// authChangeExpired 调用 ChangeExpiredPassword（新口令 authNewPassword）。
func authChangeExpired(ctx context.Context, uc *biz.AuthUsecase, in biz.LoginInput) error {
	_, err := uc.ChangeExpiredPassword(ctx, in, authNewPassword)
	return err
}

// authNewPassword 是满足默认策略的新口令。
const authNewPassword = "N3w-Secret-Kiwi!"

// authExpiredUser 返回需改密的用户。
func authExpiredUser(tid uuid.UUID) *biz.User {
	u := authUser(tid)
	u.PasswordChangeRequired = true
	return u
}

// TestAuthChangeExpiredRejects 断言过期改密复用登录流水线的全部判定（不是旁路）与自身的拒绝分支。
func TestAuthChangeExpiredRejects(t *testing.T) {
	t.Parallel()
	tenantKey := authSubjectKey(biz.LoginSubject{TenantID: tenantA, Username: authUsername})
	cases := []authRejectCase{
		{
			name:   "锁标记",
			setup:  func(e *authEnv) { e.knownTenant(authTenant()); e.state.locks[tenantKey] = authNow.Add(time.Minute) },
			reason: "ACCOUNT_LOCKED", metric: "locked/tenant", log: biz.LoginFailLocked,
		},
		{
			name:   "验证码",
			setup:  func(e *authEnv) { e.known(authPolicy(nil), authExpiredUser(tenantA)); e.state.failures[tenantKey] = 3 },
			reason: "CAPTCHA_REQUIRED", metric: "captcha_required/tenant", log: biz.LoginFailCaptchaRequired,
			logUser: true,
		},
		{
			name: "原口令错误计数",
			in:   authWithWrongPassword,
			setup: func(e *authEnv) {
				e.known(authPolicy(nil), authExpiredUser(tenantA))
				e.failureRecorded(tenantA, 1)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailBadCredentials, logUser: true,
			verifies: 1, check: func(t *testing.T, e *authEnv, _ error) {
				assert.Equal(t, 1, e.state.failures[tenantKey])
			},
		},
		{
			name: "库内锁定",
			setup: func(e *authEnv) {
				u := authLockedUser()
				u.PasswordChangeRequired = true
				e.known(authPolicy(nil), u)
			},
			reason: "LOGIN_FAILED", metric: "failed/tenant", log: biz.LoginFailLocked, logUser: true, verifies: 1,
		},
		{
			name: "IP 白名单外",
			setup: func(e *authEnv) {
				e.known(authPolicy(func(p *biz.SecurityPolicy) {
					p.LoginIPAllowlist = []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
				}), authExpiredUser(tenantA))
			},
			reason: "LOGIN_IP_DENIED", metric: "denied/tenant", log: biz.LoginFailIPDenied, logUser: true, verifies: 1,
		},
		{
			name:   "口令未过期：LOGIN_FAILED 且不计数",
			setup:  func(e *authEnv) { e.known(authPolicy(nil), authUser(tenantA)) },
			reason: "LOGIN_FAILED", md: map[string]string{}, metric: "denied/tenant",
			log: biz.LoginFailPasswordNotExpired, logUser: true, verifies: 1,
			check: func(t *testing.T, e *authEnv, _ error) { assert.Empty(t, e.state.failures) },
		},
		{
			name: "新旧口令相同",
			in:   func(in *biz.LoginInput) { in.Password = authNewPassword },
			setup: func(e *authEnv) {
				u := authExpiredUser(tenantA)
				u.PasswordHash = "h:" + authNewPassword
				e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Password.HistoryCount = 0 }), u)
			},
			reason: "PASSWORD_POLICY_VIOLATED", md: map[string]string{"rule": "reused"}, metric: "denied/tenant",
			log: biz.LoginFailPasswordPolicy, logUser: true, verifies: 1,
		},
	}
	runAuthRejects(t, biz.LoginEventChangeExpiredPassword, cases, authChangeExpired)

	t.Run("新口令不合规", func(t *testing.T) {
		e := newAuthEnv(t)
		e.recordLogs()
		e.known(authPolicy(nil), authExpiredUser(tenantA))
		_, err := e.uc().ChangeExpiredPassword(t.Context(), authInput(nil), "short")
		requireAuthReason(t, err, "PASSWORD_POLICY_VIOLATED", map[string]string{"rule": "min_length"})
		assert.Equal(t, []string{"denied/tenant"}, e.metrics.attempts)
		require.Len(t, e.logs, 1)
		assert.Equal(t, biz.LoginFailPasswordPolicy, e.logs[0].FailureReason)
	})
	t.Run("新口令哈希排队超时", func(t *testing.T) {
		e := newAuthEnv(t)
		e.recordLogs()
		e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Password.HistoryCount = 0 }), authExpiredUser(tenantA))
		e.hasher.hashErr = biz.ErrUnavailable
		_, err := e.uc().ChangeExpiredPassword(t.Context(), authInput(nil), authNewPassword)
		requireAuthReason(t, err, errorx.ReasonUnavailable, nil)
		assert.Equal(t, []string{"unavailable/tenant"}, e.metrics.attempts)
		assert.Empty(t, e.logs)
	})
	t.Run("新口令哈希其他错误", func(t *testing.T) {
		e := newAuthEnv(t)
		e.known(authPolicy(func(p *biz.SecurityPolicy) { p.Password.HistoryCount = 0 }), authExpiredUser(tenantA))
		e.hasher.hashErr = errAuthBoom
		_, err := e.uc().ChangeExpiredPassword(t.Context(), authInput(nil), authNewPassword)
		require.ErrorIs(t, err, errAuthBoom)
	})
}

// TestAuthChangeExpiredSuccess 断言过期改密成功：锁顺序、SetPassword（无需再改密）、吊销遗留会话、登录日志事件、
// user.password_changed 审计（操作者为本人，Auditor 1 次），只调用 Prepare 的哈希（不 rehash）。
func TestAuthChangeExpiredSuccess(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.hasher.rehash = true
	e.known(authPolicy(nil), authExpiredUser(tenantA))
	anyArg := gomock.Any()
	updated := authExpiredUser(tenantA)
	updated.PasswordChangeRequired, updated.PasswordHash = false, "h:"+authNewPassword
	updated.PasswordUpdatedAt, updated.Revision = authNow, 5
	var change biz.PasswordChange
	var entry biz.LoginLogEntry
	gomock.InOrder(
		e.auth.EXPECT().ShareTenant(anyArg, tenantA).Return(authTenant(), nil),
		e.users.EXPECT().GetUser(anyArg, tenantA, authUserID, biz.LockUpdate).Return(authExpiredUser(tenantA), nil),
		e.users.EXPECT().SetPassword(anyArg, tenantA, authUserID, anyArg).DoAndReturn(
			func(ctx context.Context, _, _ uuid.UUID, c biz.PasswordChange) (*biz.User, error) {
				require.Equal(t, "user:"+authUserID.String(), biz.CreatedBy(ctx))
				change = c
				return updated, nil
			}),
		e.revoker.EXPECT().RevokeUserSessions(anyArg, tenantA, authUserID, "password_changed", uuid.Nil).
			Return([]uuid.UUID{authOldSID}, nil),
		e.settings.EXPECT().GetTenantSetting(anyArg, tenantA).Return(&biz.TenantSetting{PermVersion: 3}, nil),
		e.roles.EXPECT().SubjectRoles(anyArg, tenantA, biz.SubjectUser, authUserID).Return(nil, nil),
		e.sessions.EXPECT().ActiveSessionIDs(anyArg, tenantA, authUserID, authNow).Return(nil, nil),
		e.sessions.EXPECT().InsertSession(anyArg, anyArg).Return(nil),
		e.auth.EXPECT().RecordLoginSuccess(anyArg, tenantA, authUserID, authNow, authTrustedIP, "").Return(nil),
		e.logWrite.EXPECT().WriteLoginLog(anyArg, anyArg).DoAndReturn(func(_ context.Context, l biz.LoginLogEntry) error {
			entry = l
			return nil
		}),
		e.auditor.EXPECT().Record(anyArg, anyArg).DoAndReturn(func(_ context.Context, entries ...biz.AuditEntry) error {
			require.Len(t, entries, 1)
			a := entries[0]
			assert.Equal(t, "user", a.Entity)
			assert.Equal(t, "password_changed", a.Action)
			assert.Equal(t, "users/"+authUserID.String(), a.ResourceName)
			require.NotNil(t, a.Actor)
			assert.Equal(t, "user:"+authUserID.String(), biz.ActorCreatedBy(a.Actor))
			assert.Equal(t, tenantA.String(), a.Actor.TenantID)
			assert.NotEmpty(t, a.Actor.SessionID)
			old, ok := a.Old.(*biz.UserView)
			require.True(t, ok)
			assert.True(t, old.User.PasswordChangeRequired)
			assert.False(t, a.New.(*biz.UserView).User.PasswordChangeRequired)
			return nil
		}).Times(1),
	)
	tokens, err := e.uc().ChangeExpiredPassword(authPrincipalCtx(t), authInput(nil), authNewPassword)
	require.NoError(t, err)
	assert.False(t, change.ChangeRequired)
	assert.Equal(t, "h:"+authNewPassword, change.Hash)
	assert.Equal(t, biz.LoginEventChangeExpiredPassword, entry.Event)
	assert.True(t, entry.Succeeded)
	assert.Equal(t, 1, e.hasher.hashes, "只有 Prepare 计算哈希，不 rehash")
	require.Len(t, e.events.events, 1, "遗留会话的 token.revoked")
	expire := authNow.Add(90 * 24 * time.Hour)
	assert.Equal(t, &expire, tokens.PasswordExpireAt, "口令到期按新口令计算")
	assert.Equal(t, []string{"succeeded/tenant"}, e.metrics.attempts)
}

// TestAuthChangeExpiredPlatformAdmin 断言 padm 过期改密记两条审计（user.password_changed 与 session.created）。
func TestAuthChangeExpiredPlatformAdmin(t *testing.T) {
	t.Parallel()
	e := newAuthEnv(t)
	e.recordLogs()
	e.recordAudits(2)
	policy := authPolicy(func(p *biz.SecurityPolicy) { p.Password.HistoryCount = 0 })
	user := authExpiredUser(biz.PlatformTenantID)
	e.platform(policy, user)
	e.captcha()
	padm := &biz.Role{
		ID: authRoleID, TenantID: biz.PlatformTenantID, Code: biz.TemplatePlatformSuperAdmin,
		TemplateCode: biz.TemplatePlatformSuperAdmin, DataScope: biz.DataScopeAll,
	}
	updated := user.Clone()
	updated.PasswordChangeRequired = false
	e.users.EXPECT().SetPassword(gomock.Any(), biz.PlatformTenantID, authUserID, gomock.Any()).Return(updated, nil)
	e.revoker.EXPECT().RevokeUserSessions(gomock.Any(), biz.PlatformTenantID, authUserID, "password_changed", uuid.Nil).
		Return(nil, nil)
	e.session(authSessionSetup{tenant: authPlatformTenant(), roles: []*biz.Role{padm}}, user)

	_, err := e.uc().ChangeExpiredPassword(t.Context(), authInput(func(in *biz.LoginInput) {
		in.TenantCode = biz.PlatformTenantCode
		authWithCaptcha(in)
	}), authNewPassword)
	require.NoError(t, err)
	require.Len(t, e.audits, 2)
	assert.Equal(t, "user/password_changed", e.audits[0].Entity+"/"+e.audits[0].Action)
	assert.Equal(t, "session/created", e.audits[1].Entity+"/"+e.audits[1].Action)
	assert.Equal(t, 1, e.metrics.padm)
	assert.True(t, e.signer.claims[0].PlatformAdmin)
}
