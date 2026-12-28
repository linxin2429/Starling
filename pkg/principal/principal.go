// Package principal 定义平台统一的调用主体（谁在调用）模型，以及在 context 中的传递方式。
//
// 主体由入口（apigw、接入层）完成认证后签发为短期内部令牌，经 gRPC metadata 在服务间传递；
// 各服务的拦截器校验令牌后，通过 WithPrincipal 放入 context，业务代码用 From 读取。
// 令牌的签发与校验见 pkg/authn，鉴权见 pkg/authz。
package principal

import (
	"context"
	"slices"
)

// Type 是主体类型，取值与 iot.common.v1.PrincipalType 一致。
type Type int32

// 主体类型。
const (
	TypeUnspecified Type = 0
	TypeUser        Type = 1 // 控制台用户
	TypeApp         Type = 2 // 开放平台应用（AK/SK）
	TypeService     Type = 3 // 平台内部服务
	TypeDevice      Type = 4 // 设备
)

// String 返回主体类型名称。
func (t Type) String() string {
	switch t {
	case TypeUser:
		return "user"
	case TypeApp:
		return "app"
	case TypeService:
		return "service"
	case TypeDevice:
		return "device"
	default:
		return "unspecified"
	}
}

// ParseType 按名称（user、app、service、device，与 String 一致）解析主体类型。
func ParseType(s string) (Type, bool) {
	for _, t := range []Type{TypeUser, TypeApp, TypeService, TypeDevice} {
		if t.String() == s {
			return t, true
		}
	}
	return TypeUnspecified, false
}

// DataScope 是数据权限范围（用于对象级访问控制与列表过滤）。
type DataScope int32

// 数据权限范围。
const (
	ScopeUnspecified DataScope = 0
	ScopeAll         DataScope = 1 // 租户内全部数据
	ScopeOrgAndBelow DataScope = 2 // 本部门及下级
	ScopeOrg         DataScope = 3 // 本部门
	ScopeSelf        DataScope = 4 // 仅本人创建
	ScopeCustom      DataScope = 5 // 自定义部门集合
)

// Principal 是经过认证的调用主体。字段在令牌签发后只读。
type Principal struct {
	// Type 为主体类型。
	Type Type `json:"type"`
	// ID 为主体标识：用户 ID、应用 ID（应用 UUID，AK 只是凭据）、服务名或设备 ID。
	ID string `json:"id"`
	// Name 为显示名（用于审计）。
	Name string `json:"name,omitempty"`
	// TenantID 为主体所属租户；平台管理员代租户操作时为目标租户。
	TenantID string `json:"tid,omitempty"`
	// HomeTenantID 只在平台管理员代租户操作时非空，值为操作者所属租户（平台租户）；
	// 审计的 actor_tenant_id 取该值（ADR-0025）。
	HomeTenantID string `json:"htid,omitempty"`
	// PlatformAdmin 表示平台级管理员（可跨租户，需审计）。
	PlatformAdmin bool `json:"padm,omitempty"`
	// Roles 为角色编码列表。
	Roles []string `json:"roles,omitempty"`
	// DataScope 为数据权限范围。
	DataScope DataScope `json:"ds,omitempty"`
	// OrgIDs 为可访问的部门 ID（DataScope 为部门类时有效）。
	OrgIDs []string `json:"orgs,omitempty"`
	// Scopes 为开放平台应用被授予的权限码子集（Type 为 App 时有效）。
	Scopes []string `json:"scopes,omitempty"`
	// AccessKeyRef 为通过签名验证的 APP 密钥内部 UUID，不能用于查找或还原密钥。
	AccessKeyRef string `json:"ak_ref,omitempty"`
	// AppRevision 为签名时的应用修订。与 AccessKeyRef 同时缺失时仅兼容旧接口。
	AppRevision int64 `json:"app_rev,omitzero"`
	// SessionID 为登录会话 ID（用于吊销）。
	SessionID string `json:"sid,omitempty"`
	// PermVersion 为签发时的权限版本，权限变更后旧令牌立即失效。
	PermVersion int64 `json:"pv,omitempty"`
	// IssuedBy 为签发该内部令牌的组件（按 kid 策略登记的服务名，如 apigw），由校验方填写，不进入令牌；
	// 校验方未配置 kid 策略时为空。用于判定令牌伴随的客户端信息是否可信（SEC-67）。
	IssuedBy string `json:"-"`
}

// HasRole 判断主体是否具有指定角色。
func (p *Principal) HasRole(role string) bool {
	return p != nil && slices.Contains(p.Roles, role)
}

// IsService 表示主体是否为平台内部服务。
func (p *Principal) IsService() bool { return p != nil && p.Type == TypeService }

// ActorTenantID 返回操作者所属租户：代租户操作时为 HomeTenantID，否则为 TenantID。
func (p *Principal) ActorTenantID() string {
	if p == nil {
		return ""
	}
	if p.HomeTenantID != "" {
		return p.HomeTenantID
	}
	return p.TenantID
}

type (
	principalKey struct{}
	tokenKey     struct{}
)

// WithPrincipal 返回携带主体的 context。
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	return context.WithValue(ctx, principalKey{}, p)
}

// From 取出 context 中的主体；不存在时 ok 为 false。
func From(ctx context.Context) (*Principal, bool) {
	p, ok := ctx.Value(principalKey{}).(*Principal)
	return p, ok && p != nil
}

// WithToken 保存调用方传入的原始内部令牌，供下游调用透传。
func WithToken(ctx context.Context, token string) context.Context {
	return context.WithValue(ctx, tokenKey{}, token)
}

// Token 取出 context 中的原始内部令牌。
func Token(ctx context.Context) (string, bool) {
	t, ok := ctx.Value(tokenKey{}).(string)
	return t, ok && t != ""
}
