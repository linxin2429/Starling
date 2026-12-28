package biz

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件实现角色用例（设计文档第 5.3、8.2、9.4 节，T2）：角色是租户级配置，读取不受数据范围约束；
// 写入遵守全局锁顺序 tenant_setting → role / department，权限集合或数据范围变化与删除递增 perm_version。

// 角色审计的实体与资源类型（subject audit.iam.role.<action>）。
const (
	roleAuditEntity    = "role"
	roleResourceType   = "iam.iot/Role"
	roleResourcePrefix = "roles/"
)

// ErrRoleLimitExceeded 表示租户的角色数已达上限（metadata limit）。上限是固定的硬约束、等待不会解除，
// 与部门数、访问密钥数上限一样用 FAILED_PRECONDITION（复用公共 reason PRECONDITION_FAILED），不用可重试的
// RESOURCE_EXHAUSTED。
var ErrRoleLimitExceeded = errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "租户的角色数已达上限")

// RoleDraft 是 CreateRole 的输入（service 从 API 表示转换而来）。
type RoleDraft struct {
	Code        string
	DisplayName string
	Description string
	DataScope   DataScope
	Permissions []string
	// CustomDepartmentIDs 为自定义数据范围的部门，只在 DataScope 为 DataScopeCustom 时允许非空。
	CustomDepartmentIDs []uuid.UUID
}

// RoleDeps 是角色用例的依赖。
type RoleDeps struct {
	Tx          Transactor
	Callers     *CallerResolver
	Grants      *GrantChecker
	Catalog     *Catalog
	Roles       RoleRepo
	Departments DepartmentRepo
	Versions    *Versions
	Auditor     Auditor
	Clock       Clock
	IDs         IDGenerator
}

// RoleUseCase 实现 RoleService 的用例。
type RoleUseCase struct {
	d RoleDeps
}

// NewRoleUseCase 创建角色用例。
func NewRoleUseCase(d RoleDeps) *RoleUseCase { return &RoleUseCase{d: d} }

// GetRole 读取角色（租户内全部角色对有读权限的调用方可见）；不存在返回 ErrRoleNotFound。
func (u *RoleUseCase) GetRole(ctx context.Context, id uuid.UUID) (*Role, error) {
	c, err := u.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	var out *Role
	err = u.d.Tx.InSnapshot(ctx, c.TenantID(), func(ctx context.Context) error {
		r, err := u.d.Roles.GetRole(ctx, c.TenantID(), id, LockNone)
		out = r
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListRoles 在同一快照中分页列出角色并统计满足过滤条件的总数（过滤与排序字段见 RoleRepo.ListRoles）。
func (u *RoleUseCase) ListRoles(ctx context.Context, q listing.Query) ([]*Role, int64, error) {
	c, err := u.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, 0, err
	}
	var (
		rows  []*Role
		total int64
	)
	err = u.d.Tx.InSnapshot(ctx, c.TenantID(), func(ctx context.Context) error {
		var err error
		if rows, err = u.d.Roles.ListRoles(ctx, c.TenantID(), q); err != nil {
			return err
		}
		total, err = u.d.Roles.CountRoles(ctx, c.TenantID(), q.Filter)
		return err
	})
	if err != nil {
		return nil, 0, err
	}
	return rows, total, nil
}

// CreateRole 创建自定义角色：编码不得使用内置角色的保留前缀与模板编码；权限与数据范围须可授予（第 9.4 节①②③）；
// 自定义部门须存在且可见。新角色未被引用，不影响任何令牌，不递增版本（第 5.3 节）。
//
// 事务先 LockTenant 再计数与写入：与同租户的其他创建串行，使每租户 MaxRolesPerTenant 的上限精确成立
// （不加租户锁时，并发创建会各自读到旧的计数而略超上限）；之后对自定义部门 FOR KEY SHARE。
func (u *RoleUseCase) CreateRole(ctx context.Context, in RoleDraft) (*Role, error) {
	in, err := u.validateDraft(in)
	if err != nil {
		return nil, err
	}
	c, err := u.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	if err := u.d.Grants.CheckPermissions(c, in.Permissions); err != nil {
		return nil, err
	}
	tenantID := c.TenantID()
	var out *Role
	err = u.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		if _, err := u.d.Versions.LockTenant(ctx, tenantID); err != nil {
			return err
		}
		n, err := u.d.Roles.CountRoles(ctx, tenantID, nil)
		if err != nil {
			return err
		}
		if n >= MaxRolesPerTenant {
			return ErrRoleLimitExceeded.WithMetadata("limit", strconv.Itoa(MaxRolesPerTenant))
		}
		if err := u.checkScopeAndDepartments(ctx, c, in.DataScope, in.CustomDepartmentIDs, nil); err != nil {
			return err
		}
		now, by := u.d.Clock.Now().UTC(), CreatedBy(ctx)
		r := &Role{
			ID: u.d.IDs.New(), TenantID: tenantID, Code: in.Code, DisplayName: in.DisplayName,
			Description: in.Description, DataScope: in.DataScope, Permissions: in.Permissions,
			CustomDepartmentIDs: in.CustomDepartmentIDs, Revision: 1, CreatedAt: now, UpdatedAt: now,
			CreatedBy: by, UpdatedBy: by,
		}
		if err := u.d.Roles.InsertRole(ctx, r); err != nil {
			return err
		}
		out = r
		return u.d.Auditor.Record(ctx, roleAudit(tenantID, r.ID, "created", nil, r))
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// validateDraft 校验并规范化创建输入（必填、保留编码、上限；权限模式由 CheckPermissions 校验）。
func (u *RoleUseCase) validateDraft(in RoleDraft) (RoleDraft, error) {
	switch {
	case in.Code == "":
		return in, InvalidField("role.code", "必填")
	case !roleCodePattern.MatchString(in.Code):
		return in, InvalidField("role.code", "格式须为 ^[a-z][a-z0-9_]{1,63}$")
	case IsReservedRoleCode(in.Code):
		return in, InvalidField("role.code", "以 platform_ 或 tenant_ 开头的编码保留给内置角色")
	case strings.TrimSpace(in.DisplayName) == "":
		return in, InvalidField("role.display_name", "必填")
	case in.DataScope == DataScopeUnspecified:
		return in, InvalidField("role.data_scope", "必填")
	}
	if _, ok := u.d.Catalog.Template(in.Code); ok {
		return in, ErrRoleCodeDuplicated.WithMetadata("code", in.Code)
	}
	var err error
	if in.Permissions, err = normalizeRolePermissions(in.Permissions); err != nil {
		return in, err
	}
	if in.CustomDepartmentIDs, err = normalizeRoleDepartments(in.DataScope, in.CustomDepartmentIDs); err != nil {
		return in, err
	}
	return in, nil
}

// normalizeRolePermissions 去重排序权限模式并校验数量上限。
func normalizeRolePermissions(perms []string) ([]string, error) {
	out := slices.Compact(slices.Sorted(slices.Values(perms)))
	if len(out) > MaxRolePermissions {
		return nil, InvalidField("role.permissions", "权限模式不能超过 "+strconv.Itoa(MaxRolePermissions)+" 个")
	}
	return out, nil
}

// normalizeRoleDepartments 去重排序自定义部门并校验：custom 时必填且不超过上限，其他数据范围不得提供。
func normalizeRoleDepartments(scope DataScope, ids []uuid.UUID) ([]uuid.UUID, error) {
	out := sortedUnique(ids)
	switch {
	case scope != DataScopeCustom && len(out) > 0:
		return nil, InvalidField("role.custom_departments", "仅数据范围为 custom 时有效")
	case scope == DataScopeCustom && len(out) == 0:
		return nil, InvalidField("role.custom_departments", "数据范围为 custom 时必填")
	case len(out) > MaxRoleCustomDepartments:
		return nil, InvalidField("role.custom_departments",
			"自定义部门不能超过 "+strconv.Itoa(MaxRoleCustomDepartments)+" 个")
	}
	return out, nil
}

// checkScopeAndDepartments 判定数据范围的可授予性（③），再对自定义部门 FOR KEY SHARE 并确认都存在。
// 先判可见性再判存在：不可见的部门不论是否存在都返回 PERMISSION_NOT_GRANTABLE，不泄露其他部门是否存在。
func (u *RoleUseCase) checkScopeAndDepartments(ctx context.Context, c *Caller, scope DataScope, custom,
	grantees []uuid.UUID,
) error {
	if err := u.d.Grants.CheckRoleDataScope(ctx, c, scope, custom, grantees); err != nil {
		return err
	}
	if len(custom) == 0 {
		return nil
	}
	found, err := u.d.Departments.GetDepartments(ctx, c.TenantID(), custom, LockKeyShare)
	if err != nil {
		return err
	}
	for _, id := range custom {
		if !slices.ContainsFunc(found, func(d *Department) bool { return d.ID == id }) {
			return ErrDepartmentNotFound.WithMetadata("department_id", id.String())
		}
	}
	return nil
}

// UpdateRole 按 patch 更新自定义角色（patch 中为 nil 的字段不修改；Permissions / CustomDepartmentIDs 整体替换）。
// expectedRevision 为 0 时不校验 etag。锁顺序：LockTenant → 角色行 FOR UPDATE → 自定义部门 FOR KEY SHARE。
// 权限集合、数据范围或自定义部门有实际变化时判定可授予性（被授予者部门取 RoleGranteeDepartments）并递增
// perm_version；只改显示名或描述不递增版本；没有任何实际变化时不写入、不记审计。
func (u *RoleUseCase) UpdateRole(ctx context.Context, id uuid.UUID, expectedRevision int64, patch RolePatch,
) (*Role, error) {
	patch, err := validateRolePatch(patch)
	if err != nil {
		return nil, err
	}
	c, err := u.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	tenantID := c.TenantID()
	var out *Role
	err = u.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		old, err := u.lockCustomRole(ctx, c, id, expectedRevision)
		if err != nil {
			return err
		}
		change, err := diffRole(old, patch)
		if err != nil {
			return err
		}
		if change.empty() {
			out = old
			return nil
		}
		if err := u.checkGrantChange(ctx, c, id, change); err != nil {
			return err
		}
		updated, err := u.d.Roles.UpdateRole(ctx, tenantID, id, change.patch)
		if err != nil {
			return err
		}
		if reason, ok := change.permReason(); ok {
			if err := u.advanceRoleVersions(ctx, tenantID, old, updated, reason); err != nil {
				return err
			}
		}
		out = updated
		return u.d.Auditor.Record(ctx, roleAudit(tenantID, id, "updated", old, updated))
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (u *RoleUseCase) advanceRoleVersions(ctx context.Context, tenantID uuid.UUID, old, updated *Role,
	reason PermissionChangeReason,
) error {
	if roleInterrupted(old, updated) {
		if err := u.d.Versions.invalidateShared(ctx, u.d.Auditor, tenantID, reason.String()); err != nil {
			return err
		}
	}
	_, err := u.d.Versions.BumpPerm(ctx, tenantID, reason, []string{old.Code})
	return err
}

// checkGrantChange 在权限集合、数据范围或自定义部门有变化时判定修改后的角色可授予：权限满足①②，数据范围满足③
// （本人部门类按已绑定该角色的主体所在部门判定，防止借修改已绑定的角色把数据范围授予到调用方看不见的部门），
// 自定义部门存在（FOR KEY SHARE）。
func (u *RoleUseCase) checkGrantChange(ctx context.Context, c *Caller, id uuid.UUID, change *roleChange) error {
	if !change.permsChanged && !change.scopeChanged {
		return nil
	}
	if err := u.d.Grants.CheckPermissions(c, change.perms); err != nil {
		return err
	}
	grantees, err := u.d.Roles.RoleGranteeDepartments(ctx, c.TenantID(), id)
	if err != nil {
		return err
	}
	return u.checkScopeAndDepartments(ctx, c, change.scope, change.custom, grantees)
}

// DeleteRole 删除自定义角色：LockTenant → 角色行 FOR UPDATE → etag → 仍被绑定返回 ErrRoleInUse → 删除 →
// 递增 perm_version（ROLE_DELETED）→ 审计。expectedRevision 为 0 时不校验 etag。
func (u *RoleUseCase) DeleteRole(ctx context.Context, id uuid.UUID, expectedRevision int64) error {
	c, err := u.d.Callers.Resolve(ctx)
	if err != nil {
		return err
	}
	tenantID := c.TenantID()
	return u.d.Tx.InTx(ctx, tenantID, func(ctx context.Context) error {
		old, err := u.lockCustomRole(ctx, c, id, expectedRevision)
		if err != nil {
			return err
		}
		inUse, err := u.d.Roles.RoleInUse(ctx, tenantID, id)
		if err != nil {
			return err
		}
		if inUse {
			return ErrRoleInUse.WithMetadata("role", id.String())
		}
		if err := u.d.Roles.DeleteRole(ctx, tenantID, id); err != nil {
			return err
		}
		if err := u.d.Versions.invalidateShared(ctx, u.d.Auditor, tenantID,
			PermReasonRoleDeleted.String()); err != nil {
			return err
		}
		if _, err := u.d.Versions.BumpPerm(ctx, tenantID, PermReasonRoleDeleted, []string{old.Code}); err != nil {
			return err
		}
		return u.d.Auditor.Record(ctx, roleAudit(tenantID, id, "deleted", old, nil))
	})
}

// lockCustomRole 按锁顺序取租户级锁与角色行锁，并确认角色为自定义角色、etag 匹配、调用方能管理该角色。
func (u *RoleUseCase) lockCustomRole(ctx context.Context, c *Caller, id uuid.UUID, expectedRevision int64,
) (*Role, error) {
	if _, err := u.d.Versions.LockTenant(ctx, c.TenantID()); err != nil {
		return nil, err
	}
	old, err := u.d.Roles.GetRole(ctx, c.TenantID(), id, LockUpdate)
	if err != nil {
		return nil, err
	}
	if old.Builtin() {
		return nil, ErrRoleBuiltinImmutable.WithMetadata("role", id.String())
	}
	if err := checkRevision(expectedRevision, old.Revision); err != nil {
		return nil, err
	}
	if err := u.checkManageRole(ctx, c, old); err != nil {
		return nil, err
	}
	return old, nil
}

// checkManageRole 判定角色的可管理性（与第 9.4 节「目标可管理性」同理）：修改或删除角色会改变绑定该角色的全部
// 主体的能力，因此调用方须覆盖角色**原有**的权限，且原有数据范围满足可授予性第 3 条；否则低权限的调用方可以削改
// 或删除高权限者定义、使用的角色。违反时返回 ErrPermissionNotGrantable（check = target，另带 permission /
// department）。padm 豁免。
func (u *RoleUseCase) checkManageRole(ctx context.Context, c *Caller, r *Role) error {
	if c.IsPlatformAdmin() {
		return nil
	}
	if p, ok := c.uncovered(r.Permissions); !ok {
		return notGrantable(GrantCheckTarget, "permission", p)
	}
	err := u.d.Grants.CheckRoleDataScope(ctx, c, r.DataScope, r.CustomDepartmentIDs, nil)
	if errors.Is(err, ErrPermissionNotGrantable) {
		if d := errorx.From(err).Metadata()["department"]; d != "" {
			return notGrantable(GrantCheckTarget, "department", d)
		}
		return notGrantable(GrantCheckTarget)
	}
	return err
}

// validateRolePatch 校验并规范化 patch：显式提供的必填字段不能为零值，权限与自定义部门去重排序并校验上限。
func validateRolePatch(p RolePatch) (RolePatch, error) {
	if p.DisplayName != nil && strings.TrimSpace(*p.DisplayName) == "" {
		return p, InvalidField("role.display_name", "不能为空")
	}
	if p.DataScope != nil && *p.DataScope == DataScopeUnspecified {
		return p, InvalidField("role.data_scope", "不能为空")
	}
	if p.Permissions != nil {
		perms, err := normalizeRolePermissions(*p.Permissions)
		if err != nil {
			return p, err
		}
		p.Permissions = &perms
	}
	if p.CustomDepartmentIDs != nil {
		ids := sortedUnique(*p.CustomDepartmentIDs)
		if len(ids) > MaxRoleCustomDepartments {
			return p, InvalidField("role.custom_departments",
				"自定义部门不能超过 "+strconv.Itoa(MaxRoleCustomDepartments)+" 个")
		}
		p.CustomDepartmentIDs = &ids
	}
	return p, nil
}

// roleChange 是 patch 相对当前角色的实际变化。
type roleChange struct {
	// patch 只含实际变化的字段。
	patch        RolePatch
	perms        []string
	scope        DataScope
	custom       []uuid.UUID
	permsChanged bool
	scopeChanged bool
}

func (c *roleChange) empty() bool {
	p := c.patch
	return p.DisplayName == nil && p.Description == nil && p.DataScope == nil && p.Permissions == nil &&
		p.CustomDepartmentIDs == nil
}

// permReason 返回需要递增 perm_version 的原因：权限集合变化优先（同时变化时只递增一次）。
func (c *roleChange) permReason() (PermissionChangeReason, bool) {
	switch {
	case c.permsChanged:
		return PermReasonRolePermissionsChanged, true
	case c.scopeChanged:
		return PermReasonRoleDataScopeChanged, true
	default:
		return 0, false
	}
}

// diffRole 计算修改后的值与实际变化。数据范围改为非 custom 时清空自定义部门；请求设置数据范围或自定义部门且结果为
// custom 时自定义部门不能为空。
func diffRole(old *Role, p RolePatch) (*roleChange, error) {
	c := &roleChange{perms: old.Permissions, scope: old.DataScope, custom: old.CustomDepartmentIDs}
	if p.DisplayName != nil && *p.DisplayName != old.DisplayName {
		c.patch.DisplayName = p.DisplayName
	}
	if p.Description != nil && *p.Description != old.Description {
		c.patch.Description = p.Description
	}
	if p.Permissions != nil {
		c.perms = *p.Permissions
	}
	if p.DataScope != nil {
		c.scope = *p.DataScope
	}
	custom, err := nextCustomDepartments(c.scope, old.CustomDepartmentIDs, p)
	if err != nil {
		return nil, err
	}
	c.custom = custom
	if !slices.Equal(c.perms, old.Permissions) {
		c.permsChanged = true
		c.patch.Permissions = &c.perms
	}
	if c.scope != old.DataScope {
		c.scopeChanged = true
		c.patch.DataScope = &c.scope
	}
	if !slices.Equal(c.custom, old.CustomDepartmentIDs) {
		c.scopeChanged = true
		custom := slices.Clone(c.custom)
		if custom == nil {
			custom = []uuid.UUID{}
		}
		c.patch.CustomDepartmentIDs = &custom
	}
	return c, nil
}

// nextCustomDepartments 返回修改后的自定义部门：数据范围为 custom 时取 patch（未提供则沿用原值）；其他数据范围
// 清空自定义部门，patch 显式提供非空列表时报错。「custom 时不能为空」只约束设置了数据范围或自定义部门的请求：
// 部门删除（DeleteRoleDepartmentRefs）可能让 custom 角色的自定义部门变空，此时只改显示名、描述或权限的请求
// 沿用空列表，不因请求未涉及的字段失败。
func nextCustomDepartments(scope DataScope, old []uuid.UUID, p RolePatch) ([]uuid.UUID, error) {
	custom := old
	if p.CustomDepartmentIDs != nil {
		custom = *p.CustomDepartmentIDs
	}
	touched := p.DataScope != nil || p.CustomDepartmentIDs != nil
	switch {
	case scope != DataScopeCustom && p.CustomDepartmentIDs != nil && len(custom) > 0:
		return nil, InvalidField("role.custom_departments", "仅数据范围为 custom 时有效")
	case scope != DataScopeCustom:
		return nil, nil
	case touched && len(custom) == 0:
		return nil, InvalidField("role.custom_departments", "数据范围为 custom 时必填")
	default:
		return custom, nil
	}
}

// roleAudit 构造角色审计记录。
func roleAudit(tenantID, id uuid.UUID, action string, old, updated *Role) AuditEntry {
	e := AuditEntry{
		TenantID: tenantID, Entity: roleAuditEntity, Action: action, ResourceType: roleResourceType,
		ResourceName: roleResourcePrefix + id.String(),
	}
	if old != nil {
		e.Old = old
	}
	if updated != nil {
		e.New = updated
	}
	return e
}
