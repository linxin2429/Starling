package biz

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现认证用例的公共部分（设计文档第 6.1、14 节，T4）：登录流水线（Login 与 ChangeExpiredPassword 共用，
// 判定顺序固定）、失败计数与锁定、登录日志与指标。
//
// 不可区分：租户编码不存在、登录名不存在与口令错误返回同一个 LOGIN_FAILED，都执行一次 argon2id（不存在的用户校验
// 假哈希）、都写一条登录日志；未知租户同样执行一次只读快照（两条查询）。ACCOUNT_LOCKED 只由口令校验之前的 Valkey 锁标记
// 产生（此时尚未读库）；库内锁定期内不论口令对错都返回 LOGIN_FAILED；状态类错误只在口令正确后返回。

// authSystemActor 是失败登录日志与未认证写入的操作者。
const authSystemActor = "system:iam"

// 降级指标的组件（iot_iam_valkey_fallbacks_total 的 component 标签）。
const authFallbackLoginState = "login_state"

// AuthDeps 是认证用例的依赖。
type AuthDeps struct {
	Tx       Transactor
	Tenants  TenantReader
	Policies PolicyReader
	Bounds   PolicyBounds
	// DefaultTenantCode 为请求未带租户编码时使用的默认值（login.default_tenant_code）；为空表示必须提供。
	DefaultTenantCode string
	Users             UserRepo
	Auth              AuthRepo
	Sessions          SessionRepo
	Settings          PermVersionReader
	Grants            *SubjectGrants
	Versions          *Versions
	Auditor           Auditor
	LoginLog          LoginLogWriter
	Passwords         *Passwords
	// DummyHash 为不存在的用户校验口令时使用的假哈希（按当前参数计算，校验耗时与真实用户一致）。
	DummyHash  string
	LoginState LoginStateStore
	// Local 为 Valkey 不可用时的进程内失败计数。
	Local         LocalFailureCounter
	Limiter       AuthLimiter
	Captchas      CaptchaFactory
	CaptchaTTL    time.Duration
	AccessTokens  AccessTokenSigner
	RefreshTokens RefreshTokenCodec
	// ReuseGrace 为并发刷新的宽限期（refresh.reuse_grace）。
	ReuseGrace time.Duration
	// Metrics 可为 nil（不记录）。
	Metrics AuthMetrics
	Clock   Clock
	IDs     IDGenerator
}

// AuthUsecase 实现 AuthService 的认证用例与本人改密。可并发使用。
type AuthUsecase struct {
	d AuthDeps
}

// NewAuthUsecase 创建认证用例。
func NewAuthUsecase(d AuthDeps) *AuthUsecase {
	if d.Metrics == nil {
		d.Metrics = noopAuthMetrics{}
	}
	return &AuthUsecase{d: d}
}

// noopAuthMetrics 是未注入指标时使用的空实现。
type noopAuthMetrics struct{}

func (noopAuthMetrics) LoginAttempt(string, bool, time.Duration) {}
func (noopAuthMetrics) LoginDBLocked()                           {}
func (noopAuthMetrics) TokenIssued(string)                       {}
func (noopAuthMetrics) TokenRefreshed(string)                    {}
func (noopAuthMetrics) PlatformAdminLogin()                      {}
func (noopAuthMetrics) ValkeyFallback(string)                    {}

// authenticatedAs 返回以被认证用户为调用主体的 context：确认身份之后的全部写入（改密、吊销、轮换、审计、事件）都在它
// 之下执行，使 updated_by、事件与审计的操作者为 user:<id>，而不是匿名方法上可能携带的 apigw 服务主体。
func authenticatedAs(ctx context.Context, tenantID uuid.UUID, u *User, sessionID uuid.UUID) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{
		Type: principal.TypeUser, ID: u.ID.String(), TenantID: tenantID.String(), SessionID: sessionID.String(),
		Name: u.DisplayName,
	})
}

// authFlow 是使用登录流水线的方法。
type authFlow int

const (
	authFlowLogin authFlow = iota + 1
	authFlowChangeExpired
)

// event 返回登录日志事件。
func (f authFlow) event() LoginEvent {
	if f == authFlowChangeExpired {
		return LoginEventChangeExpiredPassword
	}
	return LoginEventLogin
}

// authAttempt 是一次认证尝试的上下文（登录流水线逐步填充）。
type authAttempt struct {
	flow   authFlow
	in     LoginInput
	client ClientMeta
	// username 为规范化后的登录名（去首尾空白、小写），code 为租户编码（空时取默认值）。
	username, code string
	// tenant 为按编码读到的租户；nil 表示租户不存在（未知租户）。
	tenant  *Tenant
	subject LoginSubject
	// policy 为生效策略（PolicyBounds.Effective）。
	policy SecurityPolicy
	// user 为按登录名读到的用户；nil 表示不存在或尚未读取。
	user *User
	// degraded 为 true 表示 Valkey 不可用，失败计数改用进程内计数。
	degraded bool
	// degradedCause 为首次降级时的 Valkey 错误（fail closed 返回 UNAVAILABLE 时作为原因保留）。
	degradedCause error
	start         time.Time
}

// platform 判断尝试的租户是否为平台租户（未知租户为 false）。
func (a *authAttempt) platform() bool { return a.tenant != nil && a.tenant.IsPlatform }

// logTenant 返回登录日志所属租户：已知租户为本租户，未知租户为平台租户。
func (a *authAttempt) logTenant() uuid.UUID {
	if a.tenant == nil {
		return PlatformTenantID
	}
	return a.tenant.ID
}

// failureEntry 返回本次尝试的失败登录日志（操作者 system:iam：用户未被认证）。
func (a *authAttempt) failureEntry(event LoginEvent, reason string, at time.Time) LoginLogEntry {
	e := LoginLogEntry{
		TenantID: a.logTenant(), Username: a.username, Event: event, FailureReason: reason,
		ClientIP: a.client.IP, UserAgent: a.client.UserAgent, At: at, By: authSystemActor,
	}
	if a.user != nil {
		e.UserID = a.user.ID
	}
	if a.tenant == nil {
		code := a.code
		e.AttemptedTenantCode = &code
	}
	return e
}

// authReject 是一个拒绝分支：返回的错误、指标 result 与登录日志的失败原因（为空不写日志）。
type authReject struct {
	result string
	reason string
	err    error
}

// observe 记录一次尝试的结果与耗时（指标 iot_iam_login_attempts_total / iot_iam_login_duration_seconds）。
func (uc *AuthUsecase) observe(att *authAttempt, result string) {
	uc.d.Metrics.LoginAttempt(result, att.platform(), uc.d.Clock.Now().Sub(att.start))
}

// reject 写失败登录日志（reason 非空时，短事务）、记录指标并返回拒绝的错误。日志写入失败时原样返回该错误（fail-fast）。
func (uc *AuthUsecase) reject(ctx context.Context, att *authAttempt, r authReject) error {
	if r.reason != "" {
		if err := uc.writeLog(ctx, att.logTenant(), att.failureEntry(att.flow.event(), r.reason,
			uc.d.Clock.Now())); err != nil {
			return err
		}
	}
	uc.observe(att, r.result)
	return r.err
}

// writeLog 在租户 tenantID 的短事务中写一条登录日志。
func (uc *AuthUsecase) writeLog(ctx context.Context, tenantID uuid.UUID, e LoginLogEntry) error {
	return uc.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		return uc.d.LoginLog.WriteLoginLog(ctx, e)
	})
}

// limited 处理限流判定的错误：RATE_LIMITED 记指标后原样返回（不写登录日志，避免攻击时放大写入），其他错误原样返回。
func (uc *AuthUsecase) limited(att *authAttempt, err error) error {
	if errorx.IsReason(err, errorx.ReasonRateLimited) {
		uc.observe(att, LoginResultRateLimited)
	}
	return err
}

// unavailable 记 unavailable 指标并返回 UNAVAILABLE（不写登录日志）：cause 已是 UNAVAILABLE（argon2id 排队超时）时
// 原样返回，其他 cause（Valkey 不可用，降级判定时为 att.degradedCause）作为原因保留。
func (uc *AuthUsecase) unavailable(att *authAttempt, cause error) error {
	uc.observe(att, LoginResultUnavailable)
	if errors.Is(cause, ErrUnavailable) {
		return cause
	}
	return ErrUnavailable.WithCause(cause)
}

// stateFallback 判断 Valkey 登录状态错误是否为「不可用」：是则把尝试标为降级（保留首次的错误）并计降级指标，返回 true；
// 其他错误返回 false（调用方原样返回，fail closed）。
func (uc *AuthUsecase) stateFallback(att *authAttempt, err error) bool {
	if !IsStateUnavailable(err) {
		return false
	}
	att.degraded = true
	if att.degradedCause == nil {
		att.degradedCause = err
	}
	uc.d.Metrics.ValkeyFallback(authFallbackLoginState)
	return true
}

// authLockedError 返回 ACCOUNT_LOCKED（metadata retry_after_seconds = ceil(until − now)，至少 1）。
func authLockedError(until, now time.Time) error {
	secs := max(int64(math.Ceil(until.Sub(now).Seconds())), 1)
	return ErrAccountLocked.WithMetadata("retry_after_seconds", strconv.FormatInt(secs, 10))
}

// authenticate 执行登录流水线的第 1～13 步（设计第 6.1 节，判定顺序固定）：来源限流 → 规范化 → 按编码读租户 →
// 登录名限流 → Valkey 锁标记 → 平台租户降级 → 只读快照（策略与用户）→ 验证码 → argon2id → 库内锁定 → 失败计数 →
// 租户 / 用户 / IP 白名单 → 口令过期。每个拒绝分支写一条登录日志（RATE_LIMITED 与 UNAVAILABLE 除外）并记指标。
func (uc *AuthUsecase) authenticate(ctx context.Context, in LoginInput, flow authFlow) (*authAttempt, error) {
	att := &authAttempt{flow: flow, in: in, client: in.Client, start: uc.d.Clock.Now()}
	if err := uc.precheck(ctx, att); err != nil {
		return nil, err
	}
	// 7. 只读快照：安全策略与用户（验证码模式与阈值取自生效策略，必须先于验证码判定）。
	if err := uc.loadSnapshot(ctx, att); err != nil {
		return nil, err
	}
	// 8. 验证码。
	if err := uc.checkCaptcha(ctx, att); err != nil {
		return nil, err
	}
	// 9. argon2id 校验（用户不存在时校验假哈希）；此前不做任何依赖口令是否正确的计算。
	hash := uc.d.DummyHash
	if att.user != nil {
		hash = att.user.PasswordHash
	}
	ok, err := uc.d.Passwords.Hasher().Verify(ctx, in.Password, hash)
	if err != nil {
		if errors.Is(err, ErrUnavailable) {
			return nil, uc.unavailable(att, err)
		}
		return nil, err
	}
	if err := uc.judgePassword(ctx, att, ok); err != nil {
		return nil, err
	}
	return att, nil
}

// precheck 是读库之前的判定（第 1～6 步）：来源限流 → 规范化与按编码读租户（事务外）→ 登录名限流（未知租户同样计算）
// → Valkey 锁标记（只需 LoginSubject，存在与不存在的登录名、编码都是零次查询）→ 平台租户降级 fail closed。
func (uc *AuthUsecase) precheck(ctx context.Context, att *authAttempt) error {
	if err := uc.allowSource(ctx, att.client); err != nil {
		return uc.limited(att, err)
	}
	if err := uc.resolveSubject(ctx, att); err != nil {
		return err
	}
	if err := uc.d.Limiter.AllowLoginUser(ctx, att.subject); err != nil {
		return uc.limited(att, err)
	}
	until, locked, err := uc.d.LoginState.LockedUntil(ctx, att.subject)
	switch {
	case err != nil && !uc.stateFallback(att, err):
		return err
	case locked:
		return uc.reject(ctx, att, authReject{
			result: LoginResultLocked, reason: LoginFailLocked, err: authLockedError(until, uc.d.Clock.Now()),
		})
	case att.degraded && att.platform():
		return uc.unavailable(att, att.degradedCause)
	}
	return nil
}

// judgePassword 是口令校验之后的判定（第 10～13 步）：库内锁定 → 凭据失败（记录失败）→ 租户 / 用户 / IP 白名单 →
// 口令过期。
func (uc *AuthUsecase) judgePassword(ctx context.Context, att *authAttempt, ok bool) error {
	now := uc.d.Clock.Now()
	// 10. 库内锁定期内不论口令对错都返回 LOGIN_FAILED：库内不计数、不延长，Valkey / 进程内与 IP 维度照常计数，
	// 与不存在的登录名在 Valkey 侧对称（锁标记丢失或降级时，验证码与锁标记的出现时机不泄露登录名是否存在）。
	if att.user != nil && att.user.Locked(now) {
		uc.d.Metrics.LoginDBLocked()
		if err := uc.countSubjectFailure(ctx, att, att.policy.Lockout, now); err != nil {
			return err
		}
		return uc.reject(ctx, att, authReject{result: LoginResultFailed, reason: LoginFailLocked, err: ErrLoginFailed})
	}
	// 11. 口令错误或用户 / 租户不存在：记录失败（含登录日志）。
	if !ok || att.user == nil {
		if err := uc.recordFailure(ctx, att, att.flow.event()); err != nil {
			return err
		}
		uc.observe(att, LoginResultFailed)
		return ErrLoginFailed
	}
	// 12～13. 口令正确之后的状态判定。
	if r := uc.checkStatus(att, now); r != nil {
		return uc.reject(ctx, att, *r)
	}
	return nil
}

// allowSource 按来源限流：不可信按对端地址（未知来源），可信按客户端 IP。
func (uc *AuthUsecase) allowSource(ctx context.Context, client ClientMeta) error {
	if !client.Trusted {
		return uc.d.Limiter.AllowUntrusted(ctx, client.Peer)
	}
	return uc.d.Limiter.AllowLoginIP(ctx, client.IP)
}

// resolveSubject 规范化登录名与租户编码，并在事务外按编码读取租户（不存在或编码为空按未知租户处理）。
func (uc *AuthUsecase) resolveSubject(ctx context.Context, att *authAttempt) error {
	att.username = strings.ToLower(strings.TrimSpace(att.in.Username))
	att.code = strings.TrimSpace(att.in.TenantCode)
	if att.code == "" {
		att.code = uc.d.DefaultTenantCode
	}
	if att.code != "" {
		t, err := uc.d.Tenants.GetTenantByCode(ctx, att.code)
		switch {
		case errors.Is(err, ErrTenantNotFound):
		case err != nil:
			return err
		default:
			att.tenant = t
		}
	}
	att.subject = LoginSubject{TenantCode: att.code, Username: att.username}
	if att.tenant != nil {
		att.subject.TenantID = att.tenant.ID
		traceTenant(ctx, att.tenant.ID)
	}
	return nil
}

// traceTenant 为当前 span（iam.<RPC 方法>）补充租户属性 iot.tenant_id（OBS-41）：匿名方法入口没有主体，
// 由用例在可信地确定租户后补充。
func traceTenant(ctx context.Context, tenantID uuid.UUID) {
	trace.SpanFromContext(ctx).SetAttributes(attribute.String("iot.tenant_id", tenantID.String()))
}

// loadSnapshot 在只读快照中读取安全策略与用户，并计算生效策略。未知租户以 uuid.Nil 执行同样两条查询（RLS 下读不到
// 任何行，策略取默认值），使查询条数与存在时一致。
func (uc *AuthUsecase) loadSnapshot(ctx context.Context, att *authAttempt) error {
	tid := uuid.Nil
	if att.tenant != nil {
		tid = att.tenant.ID
	}
	var (
		stored *SecurityPolicy
		user   *User
	)
	err := uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		var err error
		stored, err = uc.d.Policies.GetSecurityPolicy(ctx, tid)
		switch {
		case errors.Is(err, ErrTenantNotFound) && att.tenant == nil:
			stored = nil
		case err != nil:
			return err
		}
		user, err = uc.d.Users.GetUserByUsername(ctx, tid, att.username, LockNone)
		switch {
		case errors.Is(err, ErrUserNotFound):
			user = nil
		case err != nil:
			return err
		}
		return nil
	})
	if err != nil {
		return err
	}
	if att.tenant != nil {
		att.user = user
	}
	att.policy = uc.d.Bounds.Effective(stored, att.platform())
	return nil
}

// checkCaptcha 判定是否需要验证码并校验：需要 ⇔ 模式为 ALWAYS，或为 AFTER_FAILURES 且登录名或 IP 维度在本次尝试之前的
// 失败次数达到阈值。需要验证码而 Valkey 不可用时 fail closed（UNAVAILABLE）；不需要时请求带的验证码被忽略（不消费）。
func (uc *AuthUsecase) checkCaptcha(ctx context.Context, att *authAttempt) error {
	failures, ipFailures, err := uc.failureCounts(ctx, att)
	if err != nil {
		return err
	}
	if att.degraded && att.platform() {
		return uc.unavailable(att, att.degradedCause)
	}
	cp := att.policy.Captcha
	need := cp.Mode == CaptchaAlways ||
		(cp.Mode == CaptchaAfterFailures && max(failures, ipFailures) >= cp.FailureThreshold)
	if !need {
		return nil
	}
	if att.degraded {
		return uc.unavailable(att, att.degradedCause)
	}
	if att.in.CaptchaID == "" {
		return uc.reject(ctx, att, authReject{
			result: LoginResultCaptchaRequired, reason: LoginFailCaptchaRequired, err: ErrCaptchaRequired,
		})
	}
	ok, err := uc.d.LoginState.VerifyCaptcha(ctx, att.in.CaptchaID, att.in.CaptchaAnswer)
	switch {
	case err != nil && IsStateUnavailable(err):
		uc.d.Metrics.ValkeyFallback(authFallbackLoginState)
		return uc.unavailable(att, err)
	case err != nil:
		return err
	case !ok:
		return uc.reject(ctx, att, authReject{
			result: LoginResultCaptchaInvalid, reason: LoginFailCaptchaInvalid, err: ErrCaptchaInvalid,
		})
	}
	return nil
}

// failureCounts 返回本次尝试之前登录名维度与 IP 维度的失败次数：降级时登录名维度取进程内计数；IP 维度只在来源可信且
// 未降级时读取，否则为 0。
func (uc *AuthUsecase) failureCounts(ctx context.Context, att *authAttempt) (int, int, error) {
	var failures, ipFailures int
	if !att.degraded {
		n, err := uc.d.LoginState.Failures(ctx, att.subject)
		if err != nil && !uc.stateFallback(att, err) {
			return 0, 0, err
		}
		failures = n
	}
	if att.degraded {
		return uc.d.Local.Failures(att.subject), 0, nil
	}
	if att.client.Trusted {
		n, err := uc.d.LoginState.IPFailures(ctx, att.client.IP.String())
		if err != nil && !uc.stateFallback(att, err) {
			return 0, 0, err
		}
		ipFailures = n
	}
	return failures, ipFailures, nil
}

// checkStatus 是口令正确之后的判定（第 12、13 步）：租户 → 用户 → 登录 IP 白名单 → 口令过期。
func (uc *AuthUsecase) checkStatus(att *authAttempt, now time.Time) *authReject {
	u := att.user
	switch {
	case !att.tenant.Active():
		return &authReject{result: LoginResultDenied, reason: LoginFailTenantDisabled, err: ErrTenantDisabled}
	case !u.Active():
		return &authReject{result: LoginResultDenied, reason: LoginFailUserDisabled, err: ErrUserDisabled}
	case !uc.allowsLoginIP(att.platform(), &att.policy, att.client):
		return &authReject{result: LoginResultDenied, reason: LoginFailIPDenied, err: ErrLoginIPDenied}
	}
	expired := authPasswordExpired(u, att.policy.Password, now)
	switch {
	case att.flow == authFlowLogin && expired:
		return &authReject{
			result: LoginResultPasswordExpired, reason: LoginFailPasswordExpired, err: ErrPasswordExpired,
		}
	case att.flow == authFlowChangeExpired && !expired:
		return &authReject{result: LoginResultDenied, reason: LoginFailPasswordNotExpired, err: ErrLoginFailed}
	}
	return nil
}

// allowsLoginIP 判定登录 IP 白名单（登录、过期改密与刷新共用）：平台租户在要求白名单时未配置即拒绝；来源不可信时
// IP 为零值，白名单非空即拒绝。
func (uc *AuthUsecase) allowsLoginIP(platform bool, p *SecurityPolicy, client ClientMeta) bool {
	if platform && uc.d.Bounds.Platform.RequireLoginAllowlist && len(p.LoginIPAllowlist) == 0 {
		return false
	}
	return p.AllowsIP(client.IP)
}

// authPasswordExpired 判断口令是否须先修改：需改密，或超过最长使用期限。
func authPasswordExpired(u *User, p PasswordPolicy, now time.Time) bool {
	return u.PasswordChangeRequired || p.Expired(u.PasswordUpdatedAt, now)
}

// recordFailure 记录一次凭据失败（口令错误或用户 / 租户不存在）：先在 Valkey / 进程内计数（countSubjectFailure），
// 再在一个短事务内递增库内计数（用户存在时）并写登录日志（event 为空时不写，本人改密）。事务错误原样返回。
func (uc *AuthUsecase) recordFailure(ctx context.Context, att *authAttempt, event LoginEvent) error {
	lp := att.policy.Lockout
	now := uc.d.Clock.Now()
	if err := uc.countSubjectFailure(ctx, att, lp, now); err != nil {
		return err
	}
	tid := att.logTenant()
	return uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		if att.user != nil {
			if _, err := uc.d.Auth.RecordLoginFailure(ctx, tid, att.user.ID, now, lp); err != nil {
				return err
			}
		}
		if event == "" {
			return nil
		}
		return uc.d.LoginLog.WriteLoginLog(ctx, att.failureEntry(event, LoginFailBadCredentials, now))
	})
}

// countSubjectFailure 计入一次失败的 Valkey / 进程内部分（凭据失败与库内锁定期内的尝试共用，不碰数据库）：Valkey 计数
// 达到上限时写锁标记（同一步删除计数），降级时改用进程内计数；可信来源且未降级时递增 IP 计数。Valkey「不可用」类错误
// 按降级处理，其他错误原样返回。
func (uc *AuthUsecase) countSubjectFailure(ctx context.Context, att *authAttempt, lp LockoutPolicy,
	now time.Time,
) error {
	if !att.degraded {
		if err := uc.countFailure(ctx, att, lp, now); err != nil {
			return err
		}
	}
	if att.degraded {
		uc.d.Local.AddFailure(att.subject, lp.FailureWindow)
	}
	if att.client.Trusted && !att.degraded {
		if _, err := uc.d.LoginState.AddIPFailure(ctx, att.client.IP.String()); err != nil &&
			!uc.stateFallback(att, err) {
			return err
		}
	}
	return nil
}

// countFailure 递增 Valkey 中登录名维度的失败计数，达到上限时写锁标记。Valkey 不可用时把尝试标为降级（由调用方改用
// 进程内计数），其他错误原样返回。
func (uc *AuthUsecase) countFailure(ctx context.Context, att *authAttempt, lp LockoutPolicy, now time.Time) error {
	n, err := uc.d.LoginState.AddFailure(ctx, att.subject, lp.FailureWindow)
	if err != nil {
		if uc.stateFallback(att, err) {
			return nil
		}
		return err
	}
	if n < lp.MaxFailures {
		return nil
	}
	if err := uc.d.LoginState.Lock(ctx, att.subject, now.Add(lp.LockDuration)); err != nil {
		// 计数已写入 Valkey：锁标记写入不可用时只计降级指标，不再重复计入进程内计数。
		if !IsStateUnavailable(err) {
			return err
		}
		uc.d.Metrics.ValkeyFallback(authFallbackLoginState)
	}
	return nil
}

// clearFailures 在登录成功（会话已提交）后清除失败计数；失败只记 WARN 日志与降级指标，不改变响应。
func (uc *AuthUsecase) clearFailures(ctx context.Context, att *authAttempt) {
	if att.degraded {
		uc.d.Local.ClearFailures(att.subject)
		return
	}
	if err := uc.d.LoginState.ClearFailures(ctx, att.subject); err != nil {
		if IsStateUnavailable(err) {
			uc.d.Metrics.ValkeyFallback(authFallbackLoginState)
		}
		log.From(ctx).WarnContext(ctx, "登录成功后清除失败计数失败", slog.Any("error", err))
	}
}
