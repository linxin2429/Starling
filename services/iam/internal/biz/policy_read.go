package biz

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// CaptchaMode 是验证码触发方式（数值与 iamv1.SecurityPolicy_CaptchaPolicy_Mode 一致）。
type CaptchaMode int

// 验证码触发方式。
const (
	CaptchaUnspecified CaptchaMode = iota
	CaptchaNever
	CaptchaAfterFailures
	CaptchaAlways
)

// PasswordPolicy 是口令策略；数值字段为 0 表示未设置（取默认值）。
type PasswordPolicy struct {
	MinLength           int
	MinCharacterClasses int
	ForbidUsername      bool
	MaxAge              time.Duration
	HistoryCount        int
}

// LockoutPolicy 是登录失败锁定策略。
type LockoutPolicy struct {
	MaxFailures   int
	FailureWindow time.Duration
	LockDuration  time.Duration
}

// CaptchaPolicy 是验证码策略。
type CaptchaPolicy struct {
	Mode             CaptchaMode
	FailureThreshold int
}

// SessionPolicy 是会话策略。
type SessionPolicy struct {
	IdleTimeout        time.Duration
	AbsoluteTimeout    time.Duration
	MaxSessionsPerUser int
}

// SecurityPolicy 是租户的账号安全策略（tenant_setting.security_policy）。
type SecurityPolicy struct {
	Password         PasswordPolicy
	Lockout          LockoutPolicy
	Captcha          CaptchaPolicy
	Session          SessionPolicy
	LoginIPAllowlist []netip.Prefix
	// Revision 与 UpdatedAt 为 tenant_setting 的版本与更新时间（etag），只读。
	Revision  int64
	UpdatedAt time.Time
}

// AllowsIP 判断客户端 IP 是否在登录白名单内；白名单为空表示不限制。ip 无效时只在白名单为空时放行。
func (p *SecurityPolicy) AllowsIP(ip netip.Addr) bool {
	if len(p.LoginIPAllowlist) == 0 {
		return true
	}
	if !ip.IsValid() {
		return false
	}
	ip = ip.Unmap()
	return slices.ContainsFunc(p.LoginIPAllowlist, func(pfx netip.Prefix) bool { return pfx.Contains(ip) })
}

// DefaultSecurityPolicy 返回平台默认安全策略（等保三级取舍，设计第 14 节）。
func DefaultSecurityPolicy() SecurityPolicy {
	return SecurityPolicy{
		Password: PasswordPolicy{
			MinLength: 12, MinCharacterClasses: 3, ForbidUsername: true, MaxAge: 90 * 24 * time.Hour, HistoryCount: 5,
		},
		Lockout: LockoutPolicy{MaxFailures: 5, FailureWindow: 15 * time.Minute, LockDuration: 15 * time.Minute},
		Captcha: CaptchaPolicy{Mode: CaptchaAfterFailures, FailureThreshold: 3},
		Session: SessionPolicy{IdleTimeout: 2 * time.Hour, AbsoluteTimeout: 7 * 24 * time.Hour, MaxSessionsPerUser: 10},
	}
}

// PlatformPolicyBounds 是平台租户更严的边界（SEC-43 偏差的补偿控制，设计第 14 节）。
type PlatformPolicyBounds struct {
	// MaxFailures 为锁定前允许的失败次数上限（≤ 5）。
	MaxFailures int
	// MinLockDuration 为锁定时长下限（≥ 30 分钟）。
	MinLockDuration time.Duration
	// MaxIdleTimeout 为空闲超时上限（≤ 30 分钟）。
	MaxIdleTimeout time.Duration
	// MaxAbsoluteTimeout 为绝对超时上限（≤ 8 小时）。
	MaxAbsoluteTimeout time.Duration
	// RequireLoginAllowlist 为 true 时平台租户必须配置登录 IP 白名单（生产）。
	RequireLoginAllowlist bool
}

// PolicyBounds 是平台对租户安全策略的边界与默认值（配置 policy_bounds）。取值范围的硬上下界与 proto 校验一致，
// 这里只能进一步收紧。
type PolicyBounds struct {
	// Defaults 为新租户与缺失字段使用的默认策略。
	Defaults SecurityPolicy
	// MinPasswordLength 为租户可设置的口令最小长度的下限（≥ 8）。
	MinPasswordLength int
	// Platform 为平台租户的边界。
	Platform PlatformPolicyBounds
	// AllowTenantLoginPolicyOverride 为 false 时普通租户的锁定与验证码策略固定为默认值（需要隐藏租户编码是否存在的部署）。
	AllowTenantLoginPolicyOverride bool
}

// DefaultPolicyBounds 返回默认边界。
func DefaultPolicyBounds() PolicyBounds {
	return PolicyBounds{
		Defaults:          DefaultSecurityPolicy(),
		MinPasswordLength: 8,
		Platform: PlatformPolicyBounds{
			MaxFailures: 5, MinLockDuration: 30 * time.Minute, MaxIdleTimeout: 30 * time.Minute,
			MaxAbsoluteTimeout: 8 * time.Hour,
		},
		AllowTenantLoginPolicyOverride: true,
	}
}

// Effective 计算生效的策略：缺失字段取默认值；不允许租户覆盖登录策略时锁定与验证码取默认值；
// 平台租户按平台边界收紧（验证码一律 ALWAYS）。stored 可为 nil（使用默认策略）。
func (b PolicyBounds) Effective(stored *SecurityPolicy, platform bool) SecurityPolicy {
	d := b.Defaults
	p := d
	if stored != nil {
		p = *stored
		p.LoginIPAllowlist = slices.Clone(stored.LoginIPAllowlist)
		fill(&p.Password.MinLength, d.Password.MinLength)
		fill(&p.Password.MinCharacterClasses, d.Password.MinCharacterClasses)
		fill(&p.Lockout.MaxFailures, d.Lockout.MaxFailures)
		fill(&p.Lockout.FailureWindow, d.Lockout.FailureWindow)
		fill(&p.Lockout.LockDuration, d.Lockout.LockDuration)
		fill(&p.Captcha.Mode, d.Captcha.Mode)
		fill(&p.Captcha.FailureThreshold, d.Captcha.FailureThreshold)
		fill(&p.Session.IdleTimeout, d.Session.IdleTimeout)
		fill(&p.Session.AbsoluteTimeout, d.Session.AbsoluteTimeout)
		fill(&p.Session.MaxSessionsPerUser, d.Session.MaxSessionsPerUser)
	}
	if !platform && !b.AllowTenantLoginPolicyOverride {
		p.Lockout, p.Captcha = d.Lockout, d.Captcha
	}
	if platform {
		pb := b.Platform
		p.Lockout.MaxFailures = min(p.Lockout.MaxFailures, pb.MaxFailures)
		p.Lockout.LockDuration = max(p.Lockout.LockDuration, pb.MinLockDuration)
		p.Captcha.Mode = CaptchaAlways
		p.Session.IdleTimeout = min(p.Session.IdleTimeout, pb.MaxIdleTimeout)
		p.Session.AbsoluteTimeout = min(p.Session.AbsoluteTimeout, pb.MaxAbsoluteTimeout)
	}
	if p.Captcha.FailureThreshold >= p.Lockout.MaxFailures {
		p.Captcha.FailureThreshold = p.Lockout.MaxFailures - 1
	}
	return p
}

func fill[T comparable](v *T, def T) {
	var zero T
	if *v == zero {
		*v = def
	}
}

// Validate 校验租户提交的完整策略是否在平台边界内（UpdateSecurityPolicy 使用）；不满足时返回
// ErrSecurityPolicyInvalid（metadata field）。p 必须已填充全部字段（即 Effective 之前的合并结果）。
func (b PolicyBounds) Validate(p SecurityPolicy, platform bool) error {
	rules := b.tenantRules(&p)
	if platform {
		rules = append(rules, b.platformRules(&p)...)
	}
	for _, r := range rules {
		if !r.ok {
			return ErrSecurityPolicyInvalid.WithMetadata("field", r.field)
		}
	}
	return nil
}

// policyRule 是一条策略边界规则。
type policyRule struct {
	field string
	ok    bool
}

func between[T int | time.Duration](v, lo, hi T) bool { return v >= lo && v <= hi }

// tenantRules 是全部租户共用的边界（与 proto 校验一致，MinPasswordLength 可进一步收紧）。
func (b PolicyBounds) tenantRules(p *SecurityPolicy) []policyRule {
	pw, lo, ca, se := p.Password, p.Lockout, p.Captcha, p.Session
	const day = 24 * time.Hour
	return []policyRule{
		{"password_policy.min_length", between(pw.MinLength, max(8, b.MinPasswordLength), 64)},
		{"password_policy.min_character_classes", between(pw.MinCharacterClasses, 1, 4)},
		{"password_policy.max_age", between(pw.MaxAge, 0, 365*day)},
		{"password_policy.history_count", between(pw.HistoryCount, 0, 24)},
		{"lockout_policy.max_failures", between(lo.MaxFailures, 3, 20)},
		{"lockout_policy.failure_window", between(lo.FailureWindow, time.Minute, day)},
		{"lockout_policy.lock_duration", between(lo.LockDuration, time.Minute, 4*time.Hour)},
		{"captcha_policy.mode", between(int(ca.Mode), int(CaptchaNever), int(CaptchaAlways))},
		{"captcha_policy.failure_threshold", between(ca.FailureThreshold, 1, 10) &&
			(ca.Mode != CaptchaAfterFailures || ca.FailureThreshold < lo.MaxFailures)},
		{"session_policy.idle_timeout", between(se.IdleTimeout, 5*time.Minute, 7*day)},
		{"session_policy.absolute_timeout", between(se.AbsoluteTimeout, max(time.Hour, se.IdleTimeout), 30*day)},
		{"session_policy.max_sessions_per_user", between(se.MaxSessionsPerUser, 1, 50)},
		{"login_ip_allowlist", len(p.LoginIPAllowlist) <= 100},
	}
}

// platformRules 是平台租户更严的边界（SEC-43 偏差的补偿控制）。白名单不得含前缀长度为 0 的条目（0.0.0.0/0、::/0），
// 否则「全放行」条目会架空白名单强制。
func (b PolicyBounds) platformRules(p *SecurityPolicy) []policyRule {
	pb := b.Platform
	matchAll := slices.ContainsFunc(p.LoginIPAllowlist, func(pfx netip.Prefix) bool { return pfx.Bits() == 0 })
	return []policyRule{
		{"lockout_policy.max_failures", p.Lockout.MaxFailures <= pb.MaxFailures},
		{"lockout_policy.lock_duration", p.Lockout.LockDuration >= pb.MinLockDuration},
		{"captcha_policy.mode", p.Captcha.Mode == CaptchaAlways},
		{"session_policy.idle_timeout", p.Session.IdleTimeout <= pb.MaxIdleTimeout},
		{"session_policy.absolute_timeout", p.Session.AbsoluteTimeout <= pb.MaxAbsoluteTimeout},
		{"login_ip_allowlist", !pb.RequireLoginAllowlist || len(p.LoginIPAllowlist) > 0},
		{"login_ip_allowlist", !matchAll},
	}
}

// ParseAllowlist 解析登录 IP 白名单（CIDR 或单个 IP），规范化为前缀；非法时返回字段错误。
func ParseAllowlist(items []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(items))
	for i, s := range items {
		pfx, err := netip.ParsePrefix(s)
		if err != nil {
			addr, aerr := netip.ParseAddr(s)
			if aerr != nil {
				return nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "登录 IP 白名单格式非法").
					WithMetadata(fmt.Sprintf("field.login_ip_allowlist[%d]", i), "须为 CIDR 或 IP 地址")
			}
			pfx = netip.PrefixFrom(addr.Unmap(), addr.Unmap().BitLen())
		}
		out = append(out, pfx.Masked())
	}
	return out, nil
}

// PolicyReader 读取租户的安全策略（T1 共享端口，tenant_setting.security_policy）；返回的策略只包含已存储的字段，
// 由调用方经 PolicyBounds.Effective 补全。必须在该租户的事务内调用。
type PolicyReader interface {
	GetSecurityPolicy(ctx context.Context, tenantID uuid.UUID) (*SecurityPolicy, error)
}
