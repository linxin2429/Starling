package biz

import (
	"context"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 本文件实现安全策略用例（SecurityPolicyService，设计文档第 9.1、14 节，T3）。策略按调用方租户读写：Get 返回生效策略；
// Update 以生效策略为基准按叶子字段合并后整体校验，事务内只取 Versions.LockTenant（tenant_setting 行锁），
// 不递增任何版本、不发领域事件（登录、刷新、改密每次读取策略，立即生效）。

// 安全策略的叶子字段路径（UpdateSecurityPolicy 的修改单位，与 PolicyBounds.Validate 的 field 取值一致）。
const (
	PolicyFieldMinLength           = "password_policy.min_length"
	PolicyFieldMinCharacterClasses = "password_policy.min_character_classes"
	PolicyFieldForbidUsername      = "password_policy.forbid_username"
	PolicyFieldMaxAge              = "password_policy.max_age"
	PolicyFieldHistoryCount        = "password_policy.history_count"
	PolicyFieldMaxFailures         = "lockout_policy.max_failures"
	PolicyFieldFailureWindow       = "lockout_policy.failure_window"
	PolicyFieldLockDuration        = "lockout_policy.lock_duration"
	PolicyFieldCaptchaMode         = "captcha_policy.mode"
	PolicyFieldCaptchaThreshold    = "captcha_policy.failure_threshold"
	PolicyFieldIdleTimeout         = "session_policy.idle_timeout"
	PolicyFieldAbsoluteTimeout     = "session_policy.absolute_timeout"
	PolicyFieldMaxSessions         = "session_policy.max_sessions_per_user"
	PolicyFieldLoginIPAllowlist    = "login_ip_allowlist"
)

const (
	// SecurityPolicyResourceType 是安全策略的资源类型。
	SecurityPolicyResourceType = "iam.iot/SecurityPolicy"
	// auditEntitySecurityPolicy 是安全策略审计的实体（subject audit.iam.security_policy.<action>）。
	auditEntitySecurityPolicy = "security_policy"
	// securityPolicyResourceName 是安全策略的资源名（单例资源）。
	securityPolicyResourceName = "securityPolicy"
)

// PolicyLeafFields 是全部 14 个叶子字段（固定顺序）。
var PolicyLeafFields = []string{
	PolicyFieldMinLength, PolicyFieldMinCharacterClasses, PolicyFieldForbidUsername, PolicyFieldMaxAge,
	PolicyFieldHistoryCount, PolicyFieldMaxFailures, PolicyFieldFailureWindow, PolicyFieldLockDuration,
	PolicyFieldCaptchaMode, PolicyFieldCaptchaThreshold, PolicyFieldIdleTimeout, PolicyFieldAbsoluteTimeout,
	PolicyFieldMaxSessions, PolicyFieldLoginIPAllowlist,
}

// policyLeaf 是一个叶子字段的复制与比较。
type policyLeaf struct {
	copy  func(dst, src *SecurityPolicy)
	equal func(a, b *SecurityPolicy) bool
}

// leafOf 由字段访问函数构造可比较类型的叶子。
func leafOf[T comparable](field func(p *SecurityPolicy) *T) policyLeaf {
	return policyLeaf{
		copy:  func(dst, src *SecurityPolicy) { *field(dst) = *field(src) },
		equal: func(a, b *SecurityPolicy) bool { return *field(a) == *field(b) },
	}
}

// policyLeaves 是叶子路径到复制与比较的映射；白名单按规范化（去重、排序）后的前缀集合复制与比较。
var policyLeaves = map[string]policyLeaf{
	PolicyFieldMinLength:           leafOf(func(p *SecurityPolicy) *int { return &p.Password.MinLength }),
	PolicyFieldMinCharacterClasses: leafOf(func(p *SecurityPolicy) *int { return &p.Password.MinCharacterClasses }),
	PolicyFieldForbidUsername:      leafOf(func(p *SecurityPolicy) *bool { return &p.Password.ForbidUsername }),
	PolicyFieldMaxAge:              leafOf(func(p *SecurityPolicy) *time.Duration { return &p.Password.MaxAge }),
	PolicyFieldHistoryCount:        leafOf(func(p *SecurityPolicy) *int { return &p.Password.HistoryCount }),
	PolicyFieldMaxFailures:         leafOf(func(p *SecurityPolicy) *int { return &p.Lockout.MaxFailures }),
	PolicyFieldFailureWindow:       leafOf(func(p *SecurityPolicy) *time.Duration { return &p.Lockout.FailureWindow }),
	PolicyFieldLockDuration:        leafOf(func(p *SecurityPolicy) *time.Duration { return &p.Lockout.LockDuration }),
	PolicyFieldCaptchaMode:         leafOf(func(p *SecurityPolicy) *CaptchaMode { return &p.Captcha.Mode }),
	PolicyFieldCaptchaThreshold:    leafOf(func(p *SecurityPolicy) *int { return &p.Captcha.FailureThreshold }),
	PolicyFieldIdleTimeout:         leafOf(func(p *SecurityPolicy) *time.Duration { return &p.Session.IdleTimeout }),
	PolicyFieldAbsoluteTimeout: leafOf(func(p *SecurityPolicy) *time.Duration {
		return &p.Session.AbsoluteTimeout
	}),
	PolicyFieldMaxSessions: leafOf(func(p *SecurityPolicy) *int { return &p.Session.MaxSessionsPerUser }),
	PolicyFieldLoginIPAllowlist: {
		copy: func(dst, src *SecurityPolicy) { dst.LoginIPAllowlist = normalizeAllowlist(src.LoginIPAllowlist) },
		equal: func(a, b *SecurityPolicy) bool {
			return slices.Equal(normalizeAllowlist(a.LoginIPAllowlist), normalizeAllowlist(b.LoginIPAllowlist))
		},
	},
}

// normalizeAllowlist 返回去重并排序后的白名单副本。
func normalizeAllowlist(in []netip.Prefix) []netip.Prefix {
	out := slices.Clone(in)
	slices.SortFunc(out, netip.Prefix.Compare)
	return slices.Compact(out)
}

// PolicyLeaves 返回顶层字段（password_policy 等）或叶子路径展开后的叶子（固定顺序）；未知路径返回 nil。
func PolicyLeaves(path string) []string {
	if _, ok := policyLeaves[path]; ok {
		return []string{path}
	}
	var out []string
	for _, leaf := range PolicyLeafFields {
		if strings.HasPrefix(leaf, path+".") {
			out = append(out, leaf)
		}
	}
	return out
}

// ApplyPolicyFields 把 values 中 fields 指定的叶子写入 base 的副本（白名单规范化：前缀去重排序）；未知叶子忽略。
func ApplyPolicyFields(base, values SecurityPolicy, fields []string) SecurityPolicy {
	out := base
	out.LoginIPAllowlist = slices.Clone(base.LoginIPAllowlist)
	for _, f := range fields {
		if leaf, ok := policyLeaves[f]; ok {
			leaf.copy(&out, &values)
		}
	}
	return out
}

// ChangedPolicyFields 返回两份策略中取值不同的叶子（升序；白名单按前缀集合比较）。
func ChangedPolicyFields(a, b SecurityPolicy) []string {
	var out []string
	for _, f := range PolicyLeafFields {
		if !policyLeaves[f].equal(&a, &b) {
			out = append(out, f)
		}
	}
	slices.Sort(out)
	return out
}

// SecurityPolicyUpdate 是 UpdateSecurityPolicy 的输入。
type SecurityPolicyUpdate struct {
	// Values 为请求中的取值（只读取 Fields 指定的叶子）。
	Values SecurityPolicy
	// Fields 为要修改的叶子路径（service 由 update_mask 展开或取请求中的非零叶子）。
	Fields []string
	// ExpectedRevision 为期望的 revision（etag）；0 表示不校验。
	ExpectedRevision int64
	// ClientIP 为可信客户端 IP（apigw 提供）；不可信或缺失时为零值，此时跳过自锁保护。
	ClientIP netip.Addr
}

// PolicyDeps 是安全策略用例的依赖。
type PolicyDeps struct {
	Tx Transactor
	// Versions 提供 LockTenant（tenant_setting FOR UPDATE，与角色、部门、目录同步互斥）。
	Versions *Versions
	Reader   PolicyReader
	Repo     SecurityPolicyRepo
	Bounds   PolicyBounds
	Auditor  Auditor
}

// PolicyUsecase 实现 SecurityPolicyService 的业务规则。可并发使用。
type PolicyUsecase struct {
	d PolicyDeps
}

// NewPolicyUsecase 创建安全策略用例。
func NewPolicyUsecase(d PolicyDeps) *PolicyUsecase { return &PolicyUsecase{d: d} }

// policyCaller 返回调用主体与调用方租户（代租户时为目标租户）。主体缺失返回 UNAUTHENTICATED，租户非法返回 PERMISSION_DENIED。
func policyCaller(ctx context.Context) (*principal.Principal, uuid.UUID, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return nil, uuid.Nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	tid, err := uuid.Parse(p.TenantID)
	if err != nil {
		return nil, uuid.Nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	return p, tid, nil
}

// Get 返回调用方租户的生效安全策略（即登录实际执行的策略），Revision / UpdatedAt 为 tenant_setting 的版本与更新时间。
func (uc *PolicyUsecase) Get(ctx context.Context) (*SecurityPolicy, error) {
	_, tid, err := policyCaller(ctx)
	if err != nil {
		return nil, err
	}
	var stored *SecurityPolicy
	err = uc.d.Tx.InSnapshot(ctx, tid, func(ctx context.Context) error {
		var err error
		stored, err = uc.d.Reader.GetSecurityPolicy(ctx, tid)
		return err
	})
	if err != nil {
		return nil, err
	}
	p := uc.d.Bounds.Effective(stored, tid == PlatformTenantID)
	return &p, nil
}

// Update 按叶子字段更新调用方租户的安全策略：在 tenant_setting 行锁内以生效策略为基准合并，校验 etag、登录策略覆盖开关、
// 平台边界与自锁保护；无实际变化时幂等返回（etag 不变），否则写入完整策略（revision + 1）并审计。
func (uc *PolicyUsecase) Update(ctx context.Context, in SecurityPolicyUpdate) (*SecurityPolicy, error) {
	p, tid, err := policyCaller(ctx)
	if err != nil {
		return nil, err
	}
	for _, f := range in.Fields {
		if _, ok := policyLeaves[f]; !ok {
			return nil, InvalidField("update_mask", "不支持更新字段 "+f)
		}
	}
	var out *SecurityPolicy
	err = uc.d.Tx.InTx(ctx, tid, func(ctx context.Context) error {
		var err error
		out, err = uc.updateLocked(ctx, p, tid, in)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// updateLocked 是 Update 在事务内的部分。
func (uc *PolicyUsecase) updateLocked(ctx context.Context, p *principal.Principal, tid uuid.UUID,
	in SecurityPolicyUpdate,
) (*SecurityPolicy, error) {
	if _, err := uc.d.Versions.LockTenant(ctx, tid); err != nil {
		return nil, err
	}
	stored, err := uc.d.Reader.GetSecurityPolicy(ctx, tid)
	if err != nil {
		return nil, err
	}
	if err := checkRevision(in.ExpectedRevision, stored.Revision); err != nil {
		return nil, err
	}
	platform := tid == PlatformTenantID
	base := uc.d.Bounds.Effective(stored, platform)
	merged := ApplyPolicyFields(base, in.Values, in.Fields)
	if err := uc.checkLoginOverride(merged, in.Fields, platform); err != nil {
		return nil, err
	}
	if err := uc.d.Bounds.Validate(merged, platform); err != nil {
		return nil, err
	}
	changed := ChangedPolicyFields(base, merged)
	if err := checkSelfLock(p, tid, changed, &merged, in.ClientIP); err != nil {
		return nil, err
	}
	if len(changed) == 0 {
		return &base, nil
	}
	rev, at, err := uc.d.Repo.UpdateSecurityPolicy(ctx, tid, &merged)
	if err != nil {
		return nil, err
	}
	merged.Revision, merged.UpdatedAt = rev, at
	err = uc.d.Auditor.Record(ctx, AuditEntry{
		TenantID: tid, Entity: auditEntitySecurityPolicy, Action: "updated", ResourceType: SecurityPolicyResourceType,
		ResourceName: securityPolicyResourceName, Old: &base, New: &merged, ChangedFields: changed,
	})
	if err != nil {
		return nil, err
	}
	out := uc.d.Bounds.Effective(&merged, platform)
	return &out, nil
}

// checkLoginOverride 在平台禁止租户自定义登录策略时校验普通租户的锁定与验证码叶子：取值必须等于平台默认值
// （允许原样提交 Get 的结果），否则返回 SECURITY_POLICY_INVALID（metadata field 为该叶子）。
func (uc *PolicyUsecase) checkLoginOverride(merged SecurityPolicy, fields []string, platform bool) error {
	if platform || uc.d.Bounds.AllowTenantLoginPolicyOverride {
		return nil
	}
	defaults := uc.d.Bounds.Defaults
	for _, f := range fields {
		if !strings.HasPrefix(f, "lockout_policy.") && !strings.HasPrefix(f, "captcha_policy.") {
			continue
		}
		if !policyLeaves[f].equal(&merged, &defaults) {
			return ErrSecurityPolicyInvalid.WithMetadata("field", f)
		}
	}
	return nil
}

// checkSelfLock 是自锁保护：白名单发生变化且非空、调用方是该租户本身的用户（非代租户）、请求带可信客户端 IP 时，
// 新白名单必须包含该 IP；没有可信 IP 时跳过。
func checkSelfLock(p *principal.Principal, tid uuid.UUID, changed []string, merged *SecurityPolicy,
	clientIP netip.Addr,
) error {
	if !slices.Contains(changed, PolicyFieldLoginIPAllowlist) || len(merged.LoginIPAllowlist) == 0 ||
		p.ActorTenantID() != tid.String() || !clientIP.IsValid() || merged.AllowsIP(clientIP) {
		return nil
	}
	return InvalidField("security_policy.login_ip_allowlist", "新白名单不包含当前登录来源，保存后将无法登录")
}
