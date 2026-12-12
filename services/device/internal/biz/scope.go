package biz

import (
	"context"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件是设备数据范围的判定（设计文档 D9、iam §8.4）：范围以 pkg/authz.ScopeFilter 表示，由调用主体或范围快照（任务创建者、
// 内部接口的 TargetScope）推导；「本部门及下级」经 ScopeResolver 展开后，按 ID 访问用 Visible 判定，列表、导出与设备集合由
// data 层把同一个过滤条件编译为 SQL（data/scope.go）。不可见的设备一律按不存在处理（BOLA 统一 *_NOT_FOUND）。

// ScopeFrom 返回调用主体对设备的数据范围：用户与应用按 DataScope（未指定时什么都看不到）；平台管理员（含代租户）为租户内
// 全部；主体缺失或租户非法时返回错误。
func ScopeFrom(ctx context.Context) (authz.ScopeFilter, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return authz.ScopeFilter{}, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	if p.TenantID == "" {
		return authz.ScopeFilter{}, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	return authz.NewScopeFilter(p)
}

// ScopeSnapshot 是数据范围快照（第 6.9、6.11 节）：导出任务保存创建者的快照，设备集合解析与设备身份由调用方传入发起者的
// 快照（TargetScope）。快照不展开部门，执行时才经 ScopeResolver 展开。
type ScopeSnapshot struct {
	// DataScope 为数据范围；未指定时结果为空集（fail closed）。
	DataScope principal.DataScope
	// DepartmentIDs 为部门 ID：本部门及下级、本部门为发起者所在部门，自定义为角色的部门集合；其他范围忽略。
	DepartmentIDs []string
	// Creator 为发起者的 created_by（user:<ID> / app:<ID>），本人范围必填。
	Creator string
}

// SnapshotOf 返回调用主体的范围快照，判定规则与 ScopeFrom（authz.NewScopeFilter）相同，快照不会比实时范围更大：
// 服务主体与平台管理员用户为全部；用户与应用取主体的 DataScope 与部门（应用的平台管理员标记不放开范围）；其他主体类型
// 什么都看不到。
func SnapshotOf(p *principal.Principal) ScopeSnapshot {
	if p == nil {
		return ScopeSnapshot{}
	}
	creator := authz.CreatedBy(p)
	switch {
	case p.Type == principal.TypeService, p.Type == principal.TypeUser && p.PlatformAdmin:
		return ScopeSnapshot{DataScope: principal.ScopeAll, Creator: creator}
	case p.Type == principal.TypeUser, p.Type == principal.TypeApp:
		return ScopeSnapshot{DataScope: p.DataScope, DepartmentIDs: slices.Clone(p.OrgIDs), Creator: creator}
	default:
		return ScopeSnapshot{Creator: creator}
	}
}

// Filter 返回快照在租户 tenantID 内的过滤条件；本人范围缺少 Creator 时返回 INVALID_ARGUMENT（field.scope.creator）。
func (s ScopeSnapshot) Filter(tenantID uuid.UUID) (authz.ScopeFilter, error) {
	f := authz.ScopeFilter{TenantID: tenantID.String()}
	switch s.DataScope {
	case principal.ScopeAll:
		f.Unrestricted = true
	case principal.ScopeOrgAndBelow:
		f.OrgIDs, f.IncludeSubOrgs = slices.Clone(s.DepartmentIDs), true
	case principal.ScopeOrg, principal.ScopeCustom:
		f.OrgIDs = slices.Clone(s.DepartmentIDs)
	case principal.ScopeSelf:
		if s.Creator == "" {
			return authz.ScopeFilter{}, InvalidField("scope.creator", "本人范围必须给出发起者")
		}
		f.CreatorID = s.Creator
	default: // 未指定或未知范围：什么都看不到
	}
	return f, nil
}

// Owner 是设备在数据范围判定中的归属。
type Owner struct {
	// TenantID 为设备所属租户。
	TenantID uuid.UUID
	// OrgID 为设备所属部门；uuid.Nil 表示未指定（只有全部与本人范围的创建者可见）。
	OrgID uuid.UUID
	// CreatedBy 为设备的 created_by（导入的设备为任务创建者）。
	CreatedBy string
}

// Visible 判断设备是否在范围 f 内（按 ID 访问的 BOLA 判定）。f 须已经 ScopeResolver 展开：只比较设备的直接所属部门。
func Visible(f authz.ScopeFilter, o Owner) bool {
	if f.IncludeSubOrgs {
		return false // 未展开的「本部门及下级」不能按 ID 判定（fail closed）
	}
	r := authz.Resource{TenantID: o.TenantID.String(), CreatorID: o.CreatedBy}
	if o.OrgID != uuid.Nil {
		r.OrgPath = []string{o.OrgID.String()}
	}
	return f.Allows(r)
}

// IsDepartmentScope 判断范围是否为部门类（本部门、本部门及下级、自定义，以及什么都看不到的范围）：此时创建与改部门时
// 部门必填且须在范围内；全部与本人范围的调用方可以不指定部门（D9）。
func IsDepartmentScope(f authz.ScopeFilter) bool {
	return !f.Unrestricted && f.CreatorID == ""
}

// CheckDepartment 校验调用方能否把设备放在部门 org（uuid.Nil 表示不指定）：部门类范围要求部门非空且在已展开的范围内，
// 否则返回 DEVICE_DEPARTMENT_INVALID（metadata department）。全部与本人范围不在此判定部门是否存在，由调用方经部门展开确认。
func CheckDepartment(f authz.ScopeFilter, org uuid.UUID) error {
	if !IsDepartmentScope(f) {
		return nil
	}
	if org == uuid.Nil {
		return ErrDeviceDepartmentInvalid.WithMetadata("department", "")
	}
	if f.IncludeSubOrgs || !slices.Contains(f.OrgIDs, org.String()) {
		return ErrDeviceDepartmentInvalid.WithMetadata("department", "departments/"+org.String())
	}
	return nil
}

// RequireAllScope 要求调用方的数据范围为全部：修改动态分组条件与删除分组只允许全部范围（D13），否则返回
// PERMISSION_DENIED（metadata check=data_scope）。
func RequireAllScope(f authz.ScopeFilter) error {
	if f.Unrestricted {
		return nil
	}
	return ErrPermissionDenied.WithMetadata("check", "data_scope")
}

// TaskVisible 判断导入导出任务对调用方是否可见（第 6.10 节）：全部范围的调用方可见租户内全部任务，其他调用方只可见自己
// 创建的任务（任务行的 created_by 等于调用方的 created_by）。
func TaskVisible(f authz.ScopeFilter, caller, createdBy string) bool {
	return f.Unrestricted || caller != "" && caller == createdBy
}
