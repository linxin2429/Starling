package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/authz"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
)

// 本文件实现调用方模型、可见性、可授予性与目标可管理性（设计文档第 8.4、9.4 节，T2；应用部分供 T5 调用）。
//
//   - 可授予性（创建 / 修改自定义角色、给用户或应用分配角色）：① 权限被调用方有效权限覆盖；② 普通租户不得授予
//     平台专用权限与全局通配；③ 数据范围不宽于调用方（ALL ⊃ ORG_AND_BELOW ⊃ ORG / CUSTOM，涉及的部门都可见，
//     SELF 总是可授予）；④ 不可分配的模板（platform_super_admin）不能经任何 API 分配。
//   - 目标可管理性：对用户 / 应用的全量管理要求目标可见且其有效权限（应用另加数据范围）被调用方覆盖；
//     只降低目标能力的操作（解锁、强制下线、禁用应用）只要求可见。
//   - padm（含代租户）豁免 ①、③ 与目标可管理性的覆盖与可见性判定；②、④ 与 USER_PROTECTED 仍然适用。

// ManageMode 是目标可管理性的判定强度。
type ManageMode int

// 目标可管理性的判定强度。
const (
	// ManageFull 要求目标可见且被调用方覆盖：UpdateUser、DeleteUser、Disable / EnableUser、ResetUserPassword、
	// AssignUserRoles；CreateAccessKey、RotateAccessKey、DeleteAccessKey、UpdateApp、EnableApp、DeleteApp。
	ManageFull ManageMode = iota + 1
	// ManageScopeOnly 只要求目标可见：UnlockUser、ForceLogoutUser、SessionService 的吊销、DisableApp。
	ManageScopeOnly
)

// 可授予性错误的 check 取值（ErrPermissionNotGrantable 的 metadata check）。
const (
	GrantCheckPermission = "permission"
	GrantCheckDataScope  = "data_scope"
	GrantCheckTarget     = "target"
)

// Caller 是判定可见性、可授予性与目标可管理性时的调用方，由 service 从认证主体与其有效权限构造（NewCaller）。
// 可见部门集合（本部门及下级的展开）在第一次需要时经 DepartmentExpander 计算并缓存；Caller 只在一个请求内使用，
// 不可并发使用。
type Caller struct {
	tenantID      uuid.UUID
	typ           principal.Type
	id            uuid.UUID
	createdBy     string
	platformAdmin bool
	permissions   *authz.Set
	scope         DataScope
	orgs          []uuid.UUID
	departments   DepartmentExpander
	expanded      map[uuid.UUID]struct{}
}

// NewCaller 由认证主体构造调用方：
//
//   - p 为 grpcx 认证后的用户或应用主体（iam 对外方法不接受服务主体）；租户取 p.TenantID（代租户时为目标租户）；
//   - permissions 为调用方的有效权限模式：用户为其令牌 roles 中全部角色的权限并集（RoleRepo.GetRolesByCodes 或
//     RoleResolver 读取），应用为 EffectiveAppPermissions(角色权限, scopes)；padm 代租户主体的 roles 为空，传 nil；
//   - 数据范围取令牌的 ds / orgs；padm 一律视为 ALL；
//   - departments 用于惰性展开「本部门及下级」（DepartmentRepo）；调用 SeesDepartmentID / SeesUser 的请求必须提供。
func NewCaller(p *principal.Principal, permissions []string, departments DepartmentExpander) (*Caller, error) {
	if p == nil {
		return nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	if p.Type != principal.TypeUser && p.Type != principal.TypeApp {
		return nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体类型不允许该操作")
	}
	tenantID, err := uuid.Parse(p.TenantID)
	if err != nil {
		return nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	id, err := uuid.Parse(p.ID)
	if err != nil {
		return nil, fmt.Errorf("调用主体 ID %q 不是 UUID: %w", p.ID, err)
	}
	set, err := authz.NewSet(permissions...)
	if err != nil {
		return nil, fmt.Errorf("调用方的有效权限: %w", err)
	}
	c := &Caller{
		tenantID: tenantID, typ: p.Type, id: id, createdBy: authz.CreatedBy(p),
		platformAdmin: p.Type == principal.TypeUser && p.PlatformAdmin, permissions: set,
		scope: DataScope(p.DataScope), departments: departments,
	}
	if c.platformAdmin {
		c.scope = DataScopeAll
		return c, nil
	}
	for _, s := range p.OrgIDs {
		org, err := uuid.Parse(s)
		if err != nil {
			return nil, fmt.Errorf("调用主体的部门 %q 不是 UUID: %w", s, err)
		}
		c.orgs = append(c.orgs, org)
	}
	c.orgs = sortedUnique(c.orgs)
	return c, nil
}

// TenantID 返回调用方操作的租户（代租户时为目标租户）。
func (c *Caller) TenantID() uuid.UUID { return c.tenantID }

// ID 返回用户 ID 或应用 ID。
func (c *Caller) ID() uuid.UUID { return c.id }

// Type 返回主体类型（用户或应用）。
func (c *Caller) Type() principal.Type { return c.typ }

// IsPlatformAdmin 判断是否为平台超级管理员（padm，含代租户）。
func (c *Caller) IsPlatformAdmin() bool { return c.platformAdmin }

// IsUser 判断调用方是否就是用户 userID（「自己」）。
func (c *Caller) IsUser(userID uuid.UUID) bool { return c.typ == principal.TypeUser && c.id == userID }

// CreatedBy 返回调用方的 created_by 值（user:<id> / app:<id>），也是 SELF 数据范围的比较值。
func (c *Caller) CreatedBy() string { return c.createdBy }

// Permissions 返回调用方的有效权限集合。
func (c *Caller) Permissions() *authz.Set { return c.permissions }

// DataScope 返回调用方的数据范围（padm 为 ALL）。
func (c *Caller) DataScope() DataScope { return c.scope }

// Orgs 返回令牌中的部门（升序）。
func (c *Caller) Orgs() []uuid.UUID { return slices.Clone(c.orgs) }

// OrgScope 返回列表查询的可见性约束（部门表按 path 区间、用户表按所属部门，均不需要展开）。
func (c *Caller) OrgScope() OrgScope {
	switch c.scope {
	case DataScopeAll:
		return OrgScope{All: true}
	case DataScopeDepartmentAndBelow:
		return OrgScope{SubtreeRoots: slices.Clone(c.orgs)}
	case DataScopeDepartment, DataScopeCustom:
		return OrgScope{Departments: slices.Clone(c.orgs)}
	case DataScopeSelf:
		return OrgScope{CreatedBy: c.createdBy}
	default:
		return OrgScope{}
	}
}

// SeesDepartment 判断部门对调用方是否可见（按 ID 访问部门的 BOLA 判定，与 OrgScope 的列表语义一致）：
// ALL 全部可见；本部门及下级按 d 的物化路径判断；本部门 / 自定义为精确匹配；SELF 只看自己创建的部门。
func (c *Caller) SeesDepartment(d *Department) bool {
	if d == nil {
		return false
	}
	switch c.scope {
	case DataScopeAll:
		return true
	case DataScopeDepartmentAndBelow:
		ids, err := d.PathIDs()
		return err == nil && slices.ContainsFunc(ids, func(id uuid.UUID) bool { return slices.Contains(c.orgs, id) })
	case DataScopeDepartment, DataScopeCustom:
		return slices.Contains(c.orgs, d.ID)
	case DataScopeSelf:
		return d.CreatedBy == c.createdBy
	default:
		return false
	}
}

// SeesDepartmentID 判断部门 ID 是否在调用方的可见部门集合内（只有 ID 时使用，如 SeesUser 中用户的所属部门、
// 可授予性判定中授予的部门）：ALL 为真；本部门及下级在第一次调用时展开子树并缓存（必须在该租户的事务内调用）；
// 本部门 / 自定义为精确匹配；SELF 与未指定为假（SELF 不覆盖任何部门，也只能授予 SELF）。
// 用户的目标部门（CreateUser / UpdateUser 调入）是按 ID 访问部门，用 SeesDepartment 判定。
func (c *Caller) SeesDepartmentID(ctx context.Context, id uuid.UUID) (bool, error) {
	switch c.scope {
	case DataScopeAll:
		return true, nil
	case DataScopeDepartmentAndBelow:
		if c.expanded == nil {
			if c.departments == nil {
				return false, errors.New("调用方缺少部门展开依赖")
			}
			ids, err := c.departments.ExpandSubtrees(ctx, c.tenantID, c.orgs, MaxExpandDepartments)
			if err != nil {
				return false, fmt.Errorf("展开调用方的可见部门: %w", err)
			}
			c.expanded = make(map[uuid.UUID]struct{}, len(ids))
			for _, v := range ids {
				c.expanded[v] = struct{}{}
			}
		}
		_, ok := c.expanded[id]
		return ok, nil
	case DataScopeDepartment, DataScopeCustom:
		return slices.Contains(c.orgs, id), nil
	default:
		return false, nil
	}
}

// SeesUser 判断用户对调用方是否可见：ALL 全部可见；SELF 只看自己创建的用户；部门类按用户的所属部门判断
// （没有部门的用户只对 ALL 可见）。
func (c *Caller) SeesUser(ctx context.Context, u *User) (bool, error) {
	switch {
	case c.scope == DataScopeAll:
		return true, nil
	case c.scope == DataScopeSelf:
		return u.CreatedBy == c.createdBy, nil
	case u.DepartmentID == uuid.Nil:
		return false, nil
	default:
		return c.SeesDepartmentID(ctx, u.DepartmentID)
	}
}

// scopeRank 是数据范围的宽窄序（ALL ⊃ ORG_AND_BELOW ⊃ ORG / CUSTOM ⊃ SELF）；未指定为 -1。
func scopeRank(s DataScope) int {
	switch s {
	case DataScopeAll:
		return 3
	case DataScopeDepartmentAndBelow:
		return 2
	case DataScopeDepartment, DataScopeCustom:
		return 1
	case DataScopeSelf:
		return 0
	default:
		return -1
	}
}

// uncovered 返回 perms 中第一个不被调用方有效权限覆盖的模式；全部覆盖时 ok 为 true。perms 须为合法模式。
func (c *Caller) uncovered(perms []string) (string, bool) {
	for _, s := range perms {
		q, err := authz.ParsePattern(s)
		if err != nil || !c.permissions.CoversPattern(q) {
			return s, false
		}
	}
	return "", true
}

// notGrantable 返回带 check 与附加 metadata 的 ErrPermissionNotGrantable。
func notGrantable(check string, kv ...string) error {
	return ErrPermissionNotGrantable.WithMetadata(append([]string{"check", check}, kv...)...)
}

// GrantChecker 判定可授予性与目标可管理性（只依赖平台目录，可并发使用）。
type GrantChecker struct {
	catalog *Catalog
}

// NewGrantChecker 创建判定器。
func NewGrantChecker(cat *Catalog) *GrantChecker { return &GrantChecker{catalog: cat} }

// CheckPermissions 判定权限模式的可授予性（①、②，创建 / 修改自定义角色、修改应用 scopes 时调用）：
// 模式非法返回 ErrPermissionInvalid（metadata permission）；普通租户中平台专用权限与全局通配（* / *:*:*）、
// 以及不被调用方覆盖的模式（padm 豁免）返回 ErrPermissionNotGrantable（check = permission，metadata permission）。
func (g *GrantChecker) CheckPermissions(c *Caller, perms []string) error {
	for _, s := range perms {
		if _, err := authz.ParsePattern(s); err != nil {
			return ErrPermissionInvalid.WithMetadata("permission", s)
		}
	}
	if err := g.checkPlatformOnly(c, perms); err != nil {
		return err
	}
	if c.platformAdmin {
		return nil
	}
	if p, ok := c.uncovered(perms); !ok {
		return notGrantable(GrantCheckPermission, "permission", p)
	}
	return nil
}

// checkPlatformOnly 判定 ②：普通租户不得授予平台专用权限与全局通配（padm 同样适用）。
func (g *GrantChecker) checkPlatformOnly(c *Caller, perms []string) error {
	if c.tenantID == PlatformTenantID {
		return nil
	}
	for _, s := range perms {
		p, err := authz.ParsePattern(s)
		if err != nil {
			return ErrPermissionInvalid.WithMetadata("permission", s)
		}
		if p.String() == authz.Wildcard || g.catalog.MatchesPlatformOnly(s) {
			return notGrantable(GrantCheckPermission, "permission", s)
		}
	}
	return nil
}

// CheckRoleDataScope 判定自定义角色的数据范围可授予性（③，CreateRole / UpdateRole）：数据范围不宽于调用方，
// 角色涉及的部门都在调用方的可见部门集合内——custom 为自定义部门；本人部门类按被授予者的部门 granteeDepartments
// 判定。SELF 总是可授予，padm 豁免。违反时返回 ErrPermissionNotGrantable（check = data_scope，部门不可见时
// metadata department）。
//
//   - CreateRole：新角色没有被授予者，granteeDepartments 传 nil（本人部门类只比较宽窄，可见性在分配时由
//     CheckAssignRoles 判定）。
//   - UpdateRole：修改权限、数据范围或自定义部门时，以修改后的数据范围调用，granteeDepartments 传
//     RoleRepo.RoleGranteeDepartments 的结果（已绑定该角色的用户所在部门与应用负责人所在部门），
//     防止借修改已绑定的角色把数据范围授予到调用方看不见的部门。
func (g *GrantChecker) CheckRoleDataScope(ctx context.Context, c *Caller, scope DataScope, custom []uuid.UUID,
	granteeDepartments []uuid.UUID,
) error {
	return g.checkScope(ctx, c, scope, custom, granteeDepartments)
}

// checkScope 判定 ③：scope 不宽于调用方，涉及的部门（custom；本人部门类的 homes）都可见。
func (g *GrantChecker) checkScope(ctx context.Context, c *Caller, scope DataScope, custom, homes []uuid.UUID,
) error {
	if c.platformAdmin || scope == DataScopeSelf {
		return nil
	}
	if scopeRank(scope) > scopeRank(c.scope) {
		return notGrantable(GrantCheckDataScope)
	}
	var involved []uuid.UUID
	switch scope {
	case DataScopeCustom:
		involved = custom
	case DataScopeDepartment, DataScopeDepartmentAndBelow:
		involved = homes
	default:
	}
	for _, id := range involved {
		if id == uuid.Nil {
			continue
		}
		ok, err := c.SeesDepartmentID(ctx, id)
		if err != nil {
			return err
		}
		if !ok {
			return notGrantable(GrantCheckDataScope, "department", id.String())
		}
	}
	return nil
}

// CheckAssignRoles 判定给用户或应用分配角色的可授予性（AssignUserRoles 与 CreateUser 的新增角色、CreateApp /
// UpdateApp 的新增角色）：④ 不可分配的模板一律拒绝（padm 也不例外）；每个角色的权限满足 ①、②；数据范围满足 ③，
// 其中本人部门类按被授予者的部门 granteeDepartment 判定可见性（应用为负责人部门；uuid.Nil 表示没有部门，
// 本人部门类不贡献部门）。roles 只传新增的角色（移除角色由目标可管理性约束）。
// 违反时返回 ErrPermissionNotGrantable（metadata check，以及 permission / department），metadata 键与
// errors.proto 的注释一致，不携带角色编码。
func (g *GrantChecker) CheckAssignRoles(ctx context.Context, c *Caller, roles []*Role, granteeDepartment uuid.UUID,
) error {
	for _, r := range roles {
		if r.Builtin() {
			if tpl, ok := g.catalog.Template(r.TemplateCode); !ok || !tpl.Assignable {
				return notGrantable(GrantCheckPermission)
			}
		}
		if err := g.checkPlatformOnly(c, r.Permissions); err != nil {
			return err
		}
		if !c.platformAdmin {
			if p, ok := c.uncovered(r.Permissions); !ok {
				return notGrantable(GrantCheckPermission, "permission", p)
			}
		}
		if err := g.checkScope(ctx, c, r.DataScope, r.CustomDepartmentIDs, []uuid.UUID{granteeDepartment}); err != nil {
			return err
		}
	}
	return nil
}

// CheckManageUser 判定目标用户的可管理性（设计第 9.4 节「目标可管理性」第 1 条）：目标不可见返回 ErrUserNotFound
// （metadata user_id，BOLA）；mode 为 ManageFull 时目标的有效权限（targetRoles 的权限并集）必须被调用方覆盖，
// 且目标每个角色的数据范围（本人部门类按目标的部门）满足可授予性第 3 条，否则返回 ErrPermissionNotGrantable
// （check = target，metadata user_id，权限未覆盖时另带 permission，部门不可见时另带 department）。
// 非 padm 调用方不能对平台超级管理员（绑定 platform_super_admin）执行 ManageFull 操作：padm 的能力（authz 旁路、
// 代租户）不被任何权限模式覆盖，否则持有 `*` 的平台租户用户可重置其口令、借其身份获得 padm（可授予性第 4 条、
// 第 14 节「不可经 API 扩散」）。padm 豁免。USER_PROTECTED 另由 CheckUserProtected 判定。
func (g *GrantChecker) CheckManageUser(ctx context.Context, c *Caller, target *User, targetRoles []*Role,
	mode ManageMode,
) error {
	if c.platformAdmin {
		return nil
	}
	visible, err := c.SeesUser(ctx, target)
	if err != nil {
		return err
	}
	if !visible {
		return ErrUserNotFound.WithMetadata("user_id", target.ID.String())
	}
	if mode != ManageFull {
		return nil
	}
	if HasTemplate(targetRoles, TemplatePlatformSuperAdmin) {
		return notGrantable(GrantCheckTarget, "user_id", target.ID.String())
	}
	for _, r := range targetRoles {
		if p, ok := c.uncovered(r.Permissions); !ok {
			return notGrantable(GrantCheckTarget, "user_id", target.ID.String(), "permission", p)
		}
	}
	// 目标的数据范围同样不得宽于调用方（与应用的第 2 条一致）：否则调用方重置口令后可借目标身份看到更宽的数据。
	for _, r := range targetRoles {
		err := g.checkScope(ctx, c, r.DataScope, r.CustomDepartmentIDs, []uuid.UUID{target.DepartmentID})
		if errors.Is(err, ErrPermissionNotGrantable) {
			kv := []string{"user_id", target.ID.String()}
			if d := errorx.From(err).Metadata()["department"]; d != "" {
				kv = append(kv, "department", d)
			}
			return notGrantable(GrantCheckTarget, kv...)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// UserAction 是受 USER_PROTECTED 约束的用户操作。
type UserAction int

// 受 USER_PROTECTED 约束的用户操作。
const (
	UserActionDisable UserAction = iota + 1
	UserActionEnable
	UserActionDelete
	UserActionAssignRoles
	UserActionChangeDepartment
)

// CheckUserProtected 判定 USER_PROTECTED（设计第 9.4 节「目标可管理性」第 3 条，padm 同样适用）：
//
//   - 调用方不能经 UserService 修改自己的状态、角色与部门；
//   - 平台超级管理员（绑定 platform_super_admin）不能被禁用、删除或改动角色；
//   - 不能让租户失去最后一个有效系统管理员：目标为 active 且绑定 tenant_admin，操作为禁用 / 删除，或分配角色后
//     next 中不再有 tenant_admin，且租户内有效系统管理员数（含目标）≤ 1。
//
// current 为目标当前的角色，next 为分配后的角色（只在 UserActionAssignRoles 时使用）。activeAdmins 只在需要时调用，
// 返回 UserRepo.CountActiveUsersWithTemplate(TemplateTenantAdmin)，调用方须已 LockTenant。
// 违反时返回 ErrUserProtected（metadata user_id）。
func CheckUserProtected(c *Caller, action UserAction, target *User, current, next []*Role,
	activeAdmins func() (int64, error),
) error {
	protected := ErrUserProtected.WithMetadata("user_id", target.ID.String())
	if c.IsUser(target.ID) {
		return protected
	}
	switch action {
	case UserActionDisable, UserActionDelete, UserActionAssignRoles:
	default:
		return nil
	}
	if HasTemplate(current, TemplatePlatformSuperAdmin) {
		return protected
	}
	losesAdmin := target.Active() && HasTemplate(current, TemplateTenantAdmin) &&
		(action != UserActionAssignRoles || !HasTemplate(next, TemplateTenantAdmin))
	if !losesAdmin {
		return nil
	}
	n, err := activeAdmins()
	if err != nil {
		return fmt.Errorf("统计有效系统管理员: %w", err)
	}
	if n <= 1 {
		return protected
	}
	return nil
}

// AppTarget 是目标可管理性判定中的应用（T5 构造）。
type AppTarget struct {
	AppID uuid.UUID
	// CreatedBy 为应用的 created_by（SELF 调用方的可见性比较值）。
	CreatedBy string
	// Permissions 为应用的有效权限：EffectiveAppPermissions(角色权限并集, scopes)。
	Permissions []string
	// Scope 为按负责人部门合成的数据范围（ComposeDataScope）。
	Scope ComposedScope
	// OwnerDepartment 为负责人所在部门；nil 表示负责人没有部门。
	OwnerDepartment *Department
}

// CheckManageApp 判定目标应用的可管理性（设计第 9.4 节「目标可管理性」第 2 条）：应用不可见（负责人部门不可见；
// SELF 调用方为非本人创建）返回 ErrAppNotFound（metadata app_id）；mode 为 ManageFull 时应用的有效权限必须被调用方
// 覆盖、数据范围不宽于调用方，否则返回 ErrPermissionNotGrantable（check = target，metadata app_id 与
// permission / department）。padm 豁免。
func (g *GrantChecker) CheckManageApp(ctx context.Context, c *Caller, t AppTarget, mode ManageMode) error {
	if c.platformAdmin {
		return nil
	}
	appID := t.AppID.String()
	var visible bool
	switch c.scope {
	case DataScopeAll:
		visible = true
	case DataScopeSelf:
		visible = t.CreatedBy == c.createdBy
	default:
		visible = c.SeesDepartment(t.OwnerDepartment)
	}
	if !visible {
		return ErrAppNotFound.WithMetadata("app_id", appID)
	}
	if mode != ManageFull {
		return nil
	}
	if p, ok := c.uncovered(t.Permissions); !ok {
		return notGrantable(GrantCheckTarget, "app_id", appID, "permission", p)
	}
	return g.checkComposedScope(ctx, c, t.Scope, "app_id", appID)
}

// checkComposedScope 判定合成后的数据范围不宽于调用方：宽窄序不超过调用方，且 orgs 都在调用方的可见部门集合内
// （ORG + 空 orgs 什么都看不到，总是满足）。
func (g *GrantChecker) checkComposedScope(ctx context.Context, c *Caller, s ComposedScope, kv ...string) error {
	if s.Scope == DataScopeSelf || (len(s.Orgs) == 0 && s.Scope != DataScopeAll) {
		return nil
	}
	if scopeRank(s.Scope) > scopeRank(c.scope) {
		return notGrantable(GrantCheckTarget, kv...)
	}
	for _, id := range s.Orgs {
		ok, err := c.SeesDepartmentID(ctx, id)
		if err != nil {
			return err
		}
		if !ok {
			return notGrantable(GrantCheckTarget, append(kv, "department", id.String())...)
		}
	}
	return nil
}

// EffectiveAppPermissions 计算应用的有效权限：角色权限并集与 scopes 的交集（逐对求模式交集，去重后升序）。
// scopes 为空或含 * 表示不收窄。模式非法时返回错误。
func EffectiveAppPermissions(rolePermissions, scopes []string) ([]string, error) {
	roles, err := parsePatterns(rolePermissions)
	if err != nil {
		return nil, err
	}
	limits, err := parsePatterns(scopes)
	if err != nil {
		return nil, err
	}
	if len(limits) == 0 || slices.ContainsFunc(limits, func(p authz.Pattern) bool {
		return p.String() == authz.Wildcard
	}) {
		return sortedPatternStrings(roles), nil
	}
	var out []authz.Pattern
	for _, r := range roles {
		for _, s := range limits {
			if p, ok := intersectPattern(r, s); ok {
				out = append(out, p)
			}
		}
	}
	return sortedPatternStrings(out), nil
}

func parsePatterns(ss []string) ([]authz.Pattern, error) {
	out := make([]authz.Pattern, 0, len(ss))
	for _, s := range ss {
		p, err := authz.ParsePattern(s)
		if err != nil {
			return nil, fmt.Errorf("权限模式 %q: %w", s, err)
		}
		out = append(out, p)
	}
	return out, nil
}

// intersectPattern 返回两个模式的交集：逐段取更具体的一方，字面值不同则为空。
func intersectPattern(a, b authz.Pattern) (authz.Pattern, bool) {
	sa, sb := patternSegments(a), patternSegments(b)
	var segs [3]string
	for i := range segs {
		switch {
		case sa[i] == authz.Wildcard:
			segs[i] = sb[i]
		case sb[i] == authz.Wildcard, sa[i] == sb[i]:
			segs[i] = sa[i]
		default:
			return authz.Pattern{}, false
		}
	}
	p, err := authz.ParsePattern(segs[0] + ":" + segs[1] + ":" + segs[2])
	return p, err == nil
}

// patternSegments 返回模式的三段（* 展开为 *:*:*）。
func patternSegments(p authz.Pattern) [3]string {
	if p.String() == authz.Wildcard {
		return [3]string{authz.Wildcard, authz.Wildcard, authz.Wildcard}
	}
	var segs [3]string
	copy(segs[:], strings.SplitN(p.String(), ":", len(segs)))
	return segs
}

func sortedPatternStrings(ps []authz.Pattern) []string {
	out := make([]string, 0, len(ps))
	for _, p := range ps {
		out = append(out, p.String())
	}
	slices.Sort(out)
	return slices.Compact(out)
}
