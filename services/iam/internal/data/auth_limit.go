package data

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// 认证限流的 Valkey 键前缀与限流器名称（指标 iot_ratelimit_requests_total 的 limiter 标签）。
const (
	authLimitKeyPrefix = "iot:rl:iam:"
	authLimiterName    = "iam_auth"
)

// errAuthLimitIP 表示按 IP 限流时传入了无效地址（调用方只对可信来源调用，属于编程错误）。
var errAuthLimitIP = errors.New("认证限流: 客户端 IP 无效")

// AuthLimits 是认证限流的各项限额。
type AuthLimits struct {
	// LoginIP 为每个可信客户端 IP 的登录与过期改密限额。
	LoginIP ratelimit.Limit
	// LoginUser 为每个「租户键 + 登录名」的限额。
	LoginUser ratelimit.Limit
	// Untrusted 为来源不可信的匿名请求按对端地址的限额。
	Untrusted ratelimit.Limit
	// Captcha 为每个可信客户端 IP 的验证码生成限额。
	Captcha ratelimit.Limit
	// Refresh 为每个会话的刷新限额。
	Refresh ratelimit.Limit
}

// AuthLimiter 实现 biz.AuthLimiter：Valkey GCRA（前缀 iot:rl:iam:），Valkey 出错时降级到进程内令牌桶（限额按除数整除）。
// 键中不出现明文 IP 与登录名（复用 LoginState 的 HMAC 键）。
type AuthLimiter struct {
	ls      *LoginState
	limits  AuthLimits
	limiter ratelimit.Limiter
	valkey  *authTimeoutLimiter
}

var _ biz.AuthLimiter = (*AuthLimiter)(nil)

// NewAuthLimiter 创建认证限流器。divisor 为降级时的限额除数，capacity 为进程内令牌桶的键数上限；m 为限流指标
// （必须非 nil）；onFallback 在每次因 Valkey 出错而降级时调用（计降级指标，不逐请求打日志）。
func NewAuthLimiter(client redis.UniversalClient, ls *LoginState, limits AuthLimits, divisor, capacity int,
	clk clock.Clock, m *ratelimit.Metrics, onFallback func(),
) *AuthLimiter {
	primary := &authTimeoutLimiter{
		next:    ratelimit.NewValkey(client, ratelimit.WithKeyPrefix(authLimitKeyPrefix)),
		timeout: authValkeyCallTimeout,
	}
	degraded := &authDegradedLimiter{next: ratelimit.NewLocal(capacity, ratelimit.WithClock(clk)), divisor: divisor}
	l := ratelimit.Fallback(primary, degraded, func(context.Context, error) {
		if onFallback != nil {
			onFallback()
		}
	})
	return &AuthLimiter{ls: ls, limits: limits, limiter: ratelimit.Instrument(l, m, authLimiterName), valkey: primary}
}

// allow 判定一次请求；超限返回 RATE_LIMITED（retry_after_ms）。
func (l *AuthLimiter) allow(ctx context.Context, key string, limit ratelimit.Limit) error {
	res, err := ratelimit.Allow(ctx, l.limiter, key, limit)
	if err != nil {
		return err
	}
	return res.Err()
}

// AllowUntrusted 实现 biz.AuthLimiter：对端地址为空时归入同一个「unknown」桶。
func (l *AuthLimiter) AllowUntrusted(ctx context.Context, peer string) error {
	if peer == "" {
		peer = "unknown"
	}
	return l.allow(ctx, "login:untrusted:"+l.ls.hash("ip", peer), l.limits.Untrusted)
}

// AllowLoginIP 实现 biz.AuthLimiter。
func (l *AuthLimiter) AllowLoginIP(ctx context.Context, ip netip.Addr) error {
	if !ip.IsValid() {
		return errAuthLimitIP
	}
	return l.allow(ctx, "login:ip:"+l.ls.hash("ip", ip.String()), l.limits.LoginIP)
}

// AllowLoginUser 实现 biz.AuthLimiter。
func (l *AuthLimiter) AllowLoginUser(ctx context.Context, s biz.LoginSubject) error {
	return l.allow(ctx, "login:user:"+l.ls.subjectKey(s), l.limits.LoginUser)
}

// AllowCaptcha 实现 biz.AuthLimiter。
func (l *AuthLimiter) AllowCaptcha(ctx context.Context, ip netip.Addr) error {
	if !ip.IsValid() {
		return errAuthLimitIP
	}
	return l.allow(ctx, "captcha:ip:"+l.ls.hash("ip", ip.String()), l.limits.Captcha)
}

// AllowRefresh 实现 biz.AuthLimiter。
func (l *AuthLimiter) AllowRefresh(ctx context.Context, sessionID uuid.UUID) error {
	return l.allow(ctx, "refresh:session:"+idgen.Compact(sessionID), l.limits.Refresh)
}

// authTimeoutLimiter 给 Valkey 限流的单次判定加时间上限（authValkeyCallTimeout）；超时与其他后端错误一样由 Fallback 降级，
// 降级后的进程内判定仍使用调用方原来的 context。
type authTimeoutLimiter struct {
	next    ratelimit.Limiter
	timeout time.Duration
}

// AllowN 实现 ratelimit.Limiter。
func (l *authTimeoutLimiter) AllowN(ctx context.Context, key string, limit ratelimit.Limit, n int,
) (ratelimit.Result, error) {
	ctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	return l.next.AllowN(ctx, key, limit, n)
}

// authDegradedLimiter 是 Valkey 不可用时的进程内限流：Rate / Burst 按除数整除（至少为 1）后转给 next。
// 多实例时每个实例独立计数，除数使全局限额大致不超过正常值。
type authDegradedLimiter struct {
	next    ratelimit.Limiter
	divisor int
}

// AllowN 实现 ratelimit.Limiter。
func (d *authDegradedLimiter) AllowN(ctx context.Context, key string, limit ratelimit.Limit, n int,
) (ratelimit.Result, error) {
	if d.divisor > 1 {
		limit.Rate = max(limit.Rate/d.divisor, 1)
		limit.Burst = max(limit.Burst/d.divisor, 1)
	}
	return d.next.AllowN(ctx, key, limit, n)
}
