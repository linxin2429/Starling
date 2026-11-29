package biz

import (
	"context"
	"net/netip"
	"time"

	"github.com/google/uuid"
)

// 本文件定义认证（登录、刷新、验证码、限流、令牌签发）的端口与模型（T4，设计第 6 节），由 internal/data 实现。

// ClientMeta 是请求来源（service 由 grpcx.ClientInfo 生成）。只有 apigw 令牌伴随的客户端信息可信；
// 不可信来源的对端地址只用于「未知来源」限流，不参与白名单、不写入会话与登录日志。
type ClientMeta struct {
	// IP 为可信时的客户端 IP，否则为零值。
	IP netip.Addr
	// UserAgent 为可信时的 User-Agent（合法 UTF-8，≤ 256 字节），否则为空。
	UserAgent string
	// Trusted 表示客户端信息由可信签发方（apigw）的令牌伴随。
	Trusted bool
	// Peer 为不可信时的对端地址文本（只用于「未知来源」限流），可空。
	Peer string
}

// LoginEvent 是登录日志事件（login_log.event）。
type LoginEvent string

// 登录日志事件。
const (
	LoginEventLogin                 LoginEvent = "login"
	LoginEventLogout                LoginEvent = "logout"
	LoginEventChangeExpiredPassword LoginEvent = "change_expired_password"
	LoginEventRefreshTokenReused    LoginEvent = "refresh_token_reused"
)

// 登录日志失败原因（login_log.failure_reason）。
const (
	LoginFailBadCredentials     = "bad_credentials"
	LoginFailLocked             = "locked"
	LoginFailCaptchaRequired    = "captcha_required"
	LoginFailCaptchaInvalid     = "captcha_invalid"
	LoginFailTenantDisabled     = "tenant_disabled"
	LoginFailUserDisabled       = "user_disabled"
	LoginFailIPDenied           = "ip_denied"
	LoginFailPasswordExpired    = "password_expired"
	LoginFailPasswordNotExpired = "password_not_expired"
	LoginFailPasswordPolicy     = "password_policy"
	LoginFailUserChanged        = "user_changed"
	LoginFailRefreshTokenReused = "refresh_token_reused"
)

// 登录结果（指标 iot_iam_login_attempts_total 与 iot_iam_login_duration_seconds 的 result 标签）。
const (
	LoginResultSucceeded       = "succeeded"
	LoginResultFailed          = "failed"
	LoginResultLocked          = "locked"
	LoginResultCaptchaRequired = "captcha_required"
	LoginResultCaptchaInvalid  = "captcha_invalid"
	LoginResultRateLimited     = "rate_limited"
	LoginResultPasswordExpired = "password_expired"
	LoginResultDenied          = "denied"
	LoginResultUnavailable     = "unavailable"
)

// 刷新结果（指标 iot_iam_token_refresh_total 的 result 标签）。
const (
	RefreshResultRotated       = "rotated"
	RefreshResultGraceReissued = "grace_reissued"
	RefreshResultReused        = "reused"
	RefreshResultInvalid       = "invalid"
)

// 协议常量（不设配置键）。
const (
	// AuthSessionsNotBeforeSkew 是判定「会话建立于租户停用之前」时的时钟余量：吸收副本间时钟偏差
	// （session.created_at 与 tenant.sessions_not_before 来自不同副本的时钟）。
	AuthSessionsNotBeforeSkew = 5 * time.Second
	// AuthSessionCleanupBatch 是会话清理每批处理的行数上限。
	AuthSessionCleanupBatch = 5000
	// AuthMaxAccountSessions 是 ListAccountSessions 返回的会话数上限。
	AuthMaxAccountSessions = 50
)

// LoginLogEntry 是一条登录日志。UserID / SessionID 为 uuid.Nil、ClientIP 无效时写 NULL。
type LoginLogEntry struct {
	// TenantID 为日志所属租户；租户编码不存在的失败登录记入平台租户。
	TenantID uuid.UUID
	// UserID 为用户 ID；uuid.Nil 表示未读出用户。
	UserID uuid.UUID
	// Username 为规范化后的登录名（写入时截断到 128 字符）。
	Username string
	// Event 为事件。
	Event LoginEvent
	// Succeeded 为结果。
	Succeeded bool
	// FailureReason 为失败原因（LoginFail*）；成功为空串。
	FailureReason string
	// ClientIP 为可信的客户端 IP；零值写 NULL。
	ClientIP netip.Addr
	// UserAgent 为可信的 User-Agent。
	UserAgent string
	// SessionID 为会话 ID；uuid.Nil 写 NULL。
	SessionID uuid.UUID
	// AttemptedTenantCode 只在平台租户记录不存在的编码（写入时截断到 32 字符）；nil 写 NULL。
	AttemptedTenantCode *string
	// At 为事件时间（created_at，同时决定日志 ID 的时间前缀与分区）。
	At time.Time
	// By 为 created_by / updated_by（成功为被认证的用户 user:<id>，失败与重放为 system:iam）。
	By string
}

// LoginLogWriter 在当前事务中写入登录日志（必须在 Entry.TenantID 的事务内调用）。
type LoginLogWriter interface {
	WriteLoginLog(ctx context.Context, e LoginLogEntry) error
}

// AuthRepo 是认证流程维护的 tenant 行锁与 iam_user 认证列（不递增 revision、不改 updated_at / updated_by，设计第 7.2 节）。
// 全部方法必须在该租户的事务内调用。
type AuthRepo interface {
	// ShareTenant 对 tenant 行 FOR SHARE 并返回（登录 / 刷新 / 过期改密事务的第一把锁）；不存在返回 ErrTenantNotFound。
	ShareTenant(ctx context.Context, id uuid.UUID) (*Tenant, error)
	// RecordLoginFailure 递增库内失败计数（窗口外从 1 开始），达到 p.MaxFailures 时写 locked_until = now + p.LockDuration
	// 并清零计数；返回本次写入的锁定到期时间（未锁定为 nil）。用户已删除或仍在锁定期时不修改，返回 nil。
	RecordLoginFailure(ctx context.Context, tenantID, userID uuid.UUID, now time.Time, p LockoutPolicy,
	) (*time.Time, error)
	// RecordLoginSuccess 清零失败计数与已过期的 locked_until，写 last_login_at / last_login_ip（ip 无效写 NULL）；
	// rehash 非空时写回 password_hash。
	RecordLoginSuccess(ctx context.Context, tenantID, userID uuid.UUID, now time.Time, ip netip.Addr,
		rehash string) error
}

// PermVersionReader 不加锁读取租户版本（data.VersionRepo 满足）。
type PermVersionReader interface {
	GetTenantSetting(ctx context.Context, tenantID uuid.UUID) (*TenantSetting, error)
}

// AccessClaims 是访问令牌的业务声明。
type AccessClaims struct {
	// TenantID 为用户所属租户（padm 为平台租户），UserID 为用户，SessionID 为会话（sid）。
	TenantID, UserID, SessionID uuid.UUID
	// Roles 为角色编码（升序）。
	Roles []string
	// Scope 为合成后的数据范围（数值与 principal.DataScope 相同）。
	Scope DataScope
	// Orgs 为数据范围的部门（≤ 50）。
	Orgs []uuid.UUID
	// PermVersion 为租户权限版本（pv），UserVersion 为用户授权版本（uv）。
	PermVersion, UserVersion int64
	// PlatformAdmin 为平台超级管理员（padm）。
	PlatformAdmin bool
}

// AccessTokenSigner 签发访问令牌（amr 固定为 pwd），返回令牌与过期时间。
type AccessTokenSigner interface {
	Sign(c AccessClaims) (token string, expiresAt time.Time, err error)
}

// RefreshToken 是解析后的 refresh token（ADR-0026）。
type RefreshToken struct {
	// KeyID 为 MAC 密钥的 kid。
	KeyID string
	// TenantID 与 SessionID 为令牌所属的租户与会话。
	TenantID  uuid.UUID
	SessionID uuid.UUID
	// Generation 为代数（≥ 1）。
	Generation int64
	// MAC 为 HMAC-SHA256（32 字节）。
	MAC []byte
}

// RefreshTokenCodec 编解码 refresh token（ADR-0026）。
type RefreshTokenCodec interface {
	// NewSalt 生成会话的 MAC 盐（32 字节）。
	NewSalt() ([]byte, error)
	// Encode 用当前密钥计算 MAC 并返回令牌文本。
	Encode(tenantID, sessionID uuid.UUID, generation int64, salt []byte) (string, error)
	// Decode 解析令牌文本（格式、kid、规范形式）；不合法返回 ErrRefreshTokenInvalid。不校验 MAC。
	Decode(raw string) (RefreshToken, error)
	// Verify 用会话的盐重算 MAC 并常量时间比较。
	Verify(t RefreshToken, salt []byte) bool
}

// IssuedTokens 是签发结果（service 转为 AuthTokens）。
type IssuedTokens struct {
	AccessToken     string
	AccessExpireAt  time.Time
	RefreshToken    string
	RefreshExpireAt time.Time
	TenantID        uuid.UUID
	UserID          uuid.UUID
	SessionID       uuid.UUID
	// PasswordExpireAt 为口令到期时间；策略不要求定期改密时为 nil。
	PasswordExpireAt *time.Time
}

// AuthLimiter 是认证限流：超限返回 RATE_LIMITED（retry_after_ms）；Valkey 不可用时已降级到进程内限额，
// 只有参数错误返回其他错误。
type AuthLimiter interface {
	// AllowUntrusted 按对端地址限流来源不可信的匿名请求。
	AllowUntrusted(ctx context.Context, peer string) error
	// AllowLoginIP 按可信客户端 IP 限流登录与过期改密。
	AllowLoginIP(ctx context.Context, ip netip.Addr) error
	// AllowLoginUser 按「租户键 + 登录名」限流。
	AllowLoginUser(ctx context.Context, s LoginSubject) error
	// AllowCaptcha 按可信客户端 IP 限流验证码生成。
	AllowCaptcha(ctx context.Context, ip netip.Addr) error
	// AllowRefresh 按会话限流刷新（MAC 校验通过之后调用）。
	AllowRefresh(ctx context.Context, sessionID uuid.UUID) error
}

// LocalFailureCounter 是 Valkey 不可用时的进程内失败计数（只用于验证码判定；锁定由库内 locked_until 保证）。
type LocalFailureCounter interface {
	// Failures 返回窗口内的失败次数。
	Failures(s LoginSubject) int
	// AddFailure 递增失败次数（窗口外从 1 开始），返回递增后的值。
	AddFailure(s LoginSubject, window time.Duration) int
	// ClearFailures 清除失败次数。
	ClearFailures(s LoginSubject)
}

// Captcha 是新生成的验证码。
type Captcha struct {
	// ID 为验证码 ID，Answer 为答案（大小写不敏感），ContentType 为图片类型。
	ID, Answer, ContentType string
	// Image 为图片内容。
	Image []byte
}

// CaptchaFactory 生成验证码。
type CaptchaFactory interface {
	New() (Captcha, error)
}

// AuthMetrics 记录认证指标（设计第 15 节）。
type AuthMetrics interface {
	// LoginAttempt 记录一次登录（含过期改密）尝试的结果与耗时。
	LoginAttempt(result string, platform bool, d time.Duration)
	// LoginDBLocked 记录库内锁定期内被拒的尝试。
	LoginDBLocked()
	// TokenIssued 记录签发的令牌（kind 为 access / refresh）。
	TokenIssued(kind string)
	// TokenRefreshed 记录刷新结果。
	TokenRefreshed(result string)
	// PlatformAdminLogin 记录平台超级管理员登录成功。
	PlatformAdminLogin()
	// ValkeyFallback 记录 Valkey 不可用时的降级（component 为 rate_limit / login_state）。
	ValkeyFallback(component string)
}
