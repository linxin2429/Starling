package authz

import (
	"context"
	"slices"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// ScopeFilter 是由主体数据权限范围（SEC-52）推导出的过滤条件，用于：
//
//   - 列表查询：data 层按字段生成 SQL 条件（Unrestricted 不加条件；OrgIDs + IncludeSubOrgs
//     对应部门路径匹配；CreatorID 对应 created_by）；
//   - 对象级校验（BOLA）：Allows 判断单个资源是否可见，不可见时业务应返回 NOT_FOUND。
//
// 零值不允许访问任何数据（fail closed）。
type ScopeFilter struct {
	// TenantID 为必须匹配的租户；为空仅出现在平台管理员 / 内部服务的平台级操作中，表示不限租户。
	TenantID string
	// Unrestricted 为 true 时租户内全部数据可见。
	Unrestricted bool
	// OrgIDs 为可见的部门。
	OrgIDs []string
	// IncludeSubOrgs 为 true 时 OrgIDs 的下级部门也可见（本部门及下级）。
	IncludeSubOrgs bool
	// CreatorID 非空时只有该主体创建的数据可见（仅本人）；取值为 CreatedBy(主体)，即带类型前缀的
	// created_by 比较值（PG-15），SQL 条件 created_by = CreatorID 与 Allows 使用同一个值。
	CreatorID string
}

// Resource 描述被访问资源的归属，供 ScopeFilter.Allows 判断。
type Resource struct {
	// TenantID 为资源所属租户。
	TenantID string
	// OrgPath 为资源所属部门及其全部上级，自根向下排列，最后一个元素为直接所属部门；不属于任何部门时为空。
	OrgPath []string
	// CreatorID 为资源创建者（created_by 列的值，带类型前缀，如 user:<id>）。
	CreatorID string
}

// NewScopeFilter 按主体生成数据范围过滤条件：
//
//   - 平台管理员（用户主体）与内部服务不受限，仍限定在主体的租户内（租户为空表示平台级）；
//   - 用户与应用按 DataScope 生成；DataScope 未指定时什么都看不到；
//   - 设备主体与未知类型什么都看不到。
func NewScopeFilter(p *principal.Principal) (ScopeFilter, error) {
	if p == nil {
		return ScopeFilter{}, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	switch {
	case p.Type == principal.TypeService, p.Type == principal.TypeUser && p.PlatformAdmin:
		return ScopeFilter{TenantID: p.TenantID, Unrestricted: true}, nil
	case p.Type == principal.TypeUser, p.Type == principal.TypeApp:
	default:
		return ScopeFilter{TenantID: p.TenantID}, nil
	}
	if p.TenantID == "" {
		return ScopeFilter{}, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	f := ScopeFilter{TenantID: p.TenantID}
	switch p.DataScope {
	case principal.ScopeAll:
		f.Unrestricted = true
	case principal.ScopeOrgAndBelow:
		f.OrgIDs, f.IncludeSubOrgs = slices.Clone(p.OrgIDs), true
	case principal.ScopeOrg, principal.ScopeCustom:
		f.OrgIDs = slices.Clone(p.OrgIDs)
	case principal.ScopeSelf:
		f.CreatorID = CreatedBy(p)
	default: // 未指定或未知范围：什么都看不到
	}
	return f, nil
}

// CreatedBy 返回主体写入 created_by / updated_by 列的值（PG-15）：user:<用户 ID>、app:<应用 ID>、
// system:<服务名>、device:<设备 ID>；主体为空或类型未知时返回空字符串。
func CreatedBy(p *principal.Principal) string {
	if p == nil || p.ID == "" {
		return ""
	}
	switch p.Type {
	case principal.TypeUser:
		return "user:" + p.ID
	case principal.TypeApp:
		return "app:" + p.ID
	case principal.TypeService:
		return "system:" + p.ID
	case principal.TypeDevice:
		return "device:" + p.ID
	default:
		return ""
	}
}

// ScopeFilterFrom 按 context 中的主体生成过滤条件。
func ScopeFilterFrom(ctx context.Context) (ScopeFilter, error) {
	p, _ := principal.From(ctx)
	return NewScopeFilter(p)
}

// MatchesNothing 表示过滤条件不允许看到任何数据（列表查询可直接返回空结果）。
func (f ScopeFilter) MatchesNothing() bool {
	return !f.Unrestricted && len(f.OrgIDs) == 0 && f.CreatorID == ""
}

// Allows 判断资源是否在数据范围内。
func (f ScopeFilter) Allows(r Resource) bool {
	if f.TenantID != "" && r.TenantID != f.TenantID {
		return false
	}
	switch {
	case f.Unrestricted:
		return true
	case f.CreatorID != "":
		return r.CreatorID == f.CreatorID
	case len(f.OrgIDs) == 0 || len(r.OrgPath) == 0:
		return false
	case f.IncludeSubOrgs:
		return slices.ContainsFunc(r.OrgPath, func(org string) bool { return slices.Contains(f.OrgIDs, org) })
	default:
		return slices.Contains(f.OrgIDs, r.OrgPath[len(r.OrgPath)-1])
	}
}

// ErrTenantMismatch 表示请求携带的租户与调用主体不一致（PERMISSION_DENIED / TENANT_MISMATCH）。
var ErrTenantMismatch = errorx.PermissionDenied(errorx.ReasonTenantMismatch, "请求的租户与调用主体不一致")

// CheckTenant 校验请求涉及的租户 tenantID 与主体一致（SEC-51），用于 X-Tenant-Id、路径或消息体中显式携带的租户：
//
//   - 一致时通过；
//   - 平台管理员（用户主体）或内部服务未绑定目标租户时视为平台级操作，允许访问任意租户（调用方须记录审计）；
//   - 其他情况返回 ErrTenantMismatch。
//
// 按 ID 访问其他租户的对象属于 BOLA 场景，应返回 NOT_FOUND，而不是本函数的 TENANT_MISMATCH。
func CheckTenant(p *principal.Principal, tenantID string) error {
	if p == nil {
		return errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	if tenantID == "" {
		return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "缺少租户标识")
	}
	if p.TenantID == tenantID {
		return nil
	}
	platform := p.Type == principal.TypeService || p.Type == principal.TypeUser && p.PlatformAdmin
	if platform && p.TenantID == "" {
		return nil
	}
	return ErrTenantMismatch
}

// CheckTenantContext 用 context 中的主体执行 CheckTenant。
func CheckTenantContext(ctx context.Context, tenantID string) error {
	p, _ := principal.From(ctx)
	return CheckTenant(p, tenantID)
}

// TenantFrom 返回 context 中主体的租户（SEC-51：租户只能来自认证主体）；主体缺失或未绑定租户时返回错误。
func TenantFrom(ctx context.Context) (string, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return "", errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	if p.TenantID == "" {
		return "", errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	return p.TenantID, nil
}
