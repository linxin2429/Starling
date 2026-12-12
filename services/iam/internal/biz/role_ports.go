package biz

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义角色、角色绑定的领域模型与仓储端口（设计文档第 8.2、9.4、9.5 节，T2）。

// 内置角色模板编码（data/catalog/role_templates.yaml，内置角色的 code 等于模板编码）。
const (
	// TemplatePlatformSuperAdmin 是平台超级管理员（padm），只由 iam bootstrap 产生，不能经任何 API 分配。
	TemplatePlatformSuperAdmin = "platform_super_admin"
	// TemplateTenantAdmin 是租户系统管理员；「有效系统管理员」指绑定该内置角色、state = active 且未删除的用户。
	TemplateTenantAdmin = "tenant_admin"
	// TemplateTenantSecurityAdmin 是租户安全管理员（三员之一）。
	TemplateTenantSecurityAdmin = "tenant_security_admin"
	// TemplateTenantAuditor 是租户审计管理员（三员之一）。
	TemplateTenantAuditor = "tenant_auditor"
)

// 角色约束（设计第 8.2 节）。
const (
	// MaxRolesPerTenant 是每个租户的角色数上限（含内置角色）。
	MaxRolesPerTenant = 500
	// MaxRolePermissions 是每个角色的权限模式上限。
	MaxRolePermissions = 500
	// MaxRoleCustomDepartments 是自定义数据范围的部门上限（与令牌 orgs 上限一致）。
	MaxRoleCustomDepartments = 50
	// MaxRolesPerSubject 是每个用户或应用绑定的角色上限。
	MaxRolesPerSubject = 50
)

// reservedRoleCodePrefixes 是保留给内置角色的编码前缀（自定义角色不得使用）。
var reservedRoleCodePrefixes = []string{"platform_", "tenant_"}

// IsReservedRoleCode 判断编码是否以内置角色的保留前缀开头（platform_、tenant_）。
func IsReservedRoleCode(code string) bool {
	return slices.ContainsFunc(reservedRoleCodePrefixes, func(p string) bool { return strings.HasPrefix(code, p) })
}

// SubjectType 是角色绑定的主体类型（role_binding.subject_type）。
type SubjectType string

// 角色绑定的主体类型。
const (
	SubjectUser SubjectType = "user"
	SubjectApp  SubjectType = "app"
)

// Role 是角色（role 表 + role_permission + role_department 的领域表示）。
type Role struct {
	ID          uuid.UUID
	TenantID    uuid.UUID
	Code        string
	DisplayName string
	Description string
	// TemplateCode 非空表示内置角色（引用平台模板），权限与数据范围由目录同步维护，不能经 API 改删。
	TemplateCode string
	DataScope    DataScope
	// Permissions 为权限模式（升序）。
	Permissions []string
	// CustomDepartmentIDs 为自定义数据范围的部门（升序，只在 DataScope 为 DataScopeCustom 时有意义；
	// 部门删除后记录可能残留，读取方按「部门不存在」忽略）。
	CustomDepartmentIDs []uuid.UUID
	Revision            int64
	CreatedAt           time.Time
	UpdatedAt           time.Time
	CreatedBy           string
	UpdatedBy           string
}

// Builtin 判断是否为内置角色。
func (r *Role) Builtin() bool { return r.TemplateCode != "" }

// Clone 返回深拷贝（审计的前后值需要独立对象）。
func (r *Role) Clone() *Role {
	c := *r
	c.Permissions = slices.Clone(r.Permissions)
	c.CustomDepartmentIDs = slices.Clone(r.CustomDepartmentIDs)
	return &c
}

// ScopeSpec 返回参与数据范围合成的部分。
func (r *Role) ScopeSpec() RoleScope {
	rs := RoleScope{Scope: r.DataScope}
	if r.DataScope == DataScopeCustom {
		rs.Departments = slices.Clone(r.CustomDepartmentIDs)
	}
	return rs
}

// HasTemplate 判断 roles 中是否有引用模板 template 的内置角色。
func HasTemplate(roles []*Role, template string) bool {
	return slices.ContainsFunc(roles, func(r *Role) bool { return r.TemplateCode == template })
}

// RolePatch 是 UpdateRole 可修改的字段；nil 表示不修改。Permissions / CustomDepartmentIDs 非 nil 时整体替换。
type RolePatch struct {
	DisplayName         *string
	Description         *string
	DataScope           *DataScope
	Permissions         *[]string
	CustomDepartmentIDs *[]uuid.UUID
}

// RoleRepo 是角色与角色绑定的仓储（data 实现）。全部方法必须在该租户的 Transactor 事务内调用。
// 锁语义（设计第 5.3 节）：UpdateRole / DeleteRole 先 Versions.LockTenant，再对角色行 LockUpdate 读取并校验 etag；
// AssignUserRoles、CreateUser（初始角色）、CreateApp / UpdateApp 对引用的角色行 LockKeyShare 读取（与 DeleteRole
// 的 FOR UPDATE 互斥，锁内不存在即 ErrRoleNotFound，不会留下悬空绑定）。读出的 Role 都带 Permissions 与
// CustomDepartmentIDs（批量读取各用一条查询补全，PG-41）。
type RoleRepo interface {
	// GetRole 按 ID 读取角色并按 lock 加行锁；不存在返回 ErrRoleNotFound（metadata role）。
	GetRole(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*Role, error)
	// GetRoles 批量读取现存角色并按 lock 加行锁（按 ID 升序取锁）；结果按 ID 升序，不存在的 ID 被省略，由调用方判定。
	GetRoles(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, lock LockMode) ([]*Role, error)
	// GetRolesByCodes 按编码批量读取现存角色（不加锁，结果按编码升序）：由令牌 roles 构造调用方的有效权限、
	// 登录签发时合成数据范围。
	GetRolesByCodes(ctx context.Context, tenantID uuid.UUID, codes []string) ([]*Role, error)
	// ListRoles 按条件分页列出角色。过滤字段：builtin（true / false）、code（前缀）、display_name（前缀）；
	// 排序字段：create_time、code，默认 create_time 降序。
	ListRoles(ctx context.Context, tenantID uuid.UUID, q listing.Query) ([]*Role, error)
	// CountRoles 返回与 ListRoles 相同过滤条件的总数；filter 为空时即租户角色总数（MaxRolesPerTenant 判定）。
	CountRoles(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition) (int64, error)
	// InsertRole 创建自定义角色及其权限与自定义部门：r 的全部字段由调用方填好（ID、Revision = 1、时间与操作者）。
	// 编码重复返回 ErrRoleCodeDuplicated（metadata code）。
	InsertRole(ctx context.Context, r *Role) error
	// UpdateRole 按 patch 更新角色（行字段、整体替换权限 / 自定义部门）并 revision + 1，返回更新后的角色。
	// 调用方须已 LockTenant 并对角色行 LockUpdate 读取、校验 etag 与非内置；修改权限、数据范围或自定义部门时
	// 还须以 RoleGranteeDepartments 的结果完成 CheckPermissions 与 CheckRoleDataScope。
	UpdateRole(ctx context.Context, tenantID, id uuid.UUID, patch RolePatch) (*Role, error)
	// DeleteRole 删除角色及其权限与自定义部门记录；调用方须已 LockTenant、LockUpdate 读取并确认 RoleInUse 为 false。
	DeleteRole(ctx context.Context, tenantID, id uuid.UUID) error
	// RoleInUse 判断角色是否仍被任何用户或应用绑定。
	RoleInUse(ctx context.Context, tenantID, roleID uuid.UUID) (bool, error)
	// RoleGranteeDepartments 返回已绑定该角色的主体所在部门（去重、按 ID 升序，一条查询）：未删除用户的
	// department_id，以及应用负责人（未删除用户）的 department_id；没有部门的主体不贡献。UpdateRole 在 LockTenant
	// 与角色行 LockUpdate 之后调用，作为 GrantChecker.CheckRoleDataScope 的被授予者部门：此时新增绑定的路径
	// （AssignUserRoles 以租户级锁串行；CreateUser、CreateApp、UpdateApp 对角色行 FOR KEY SHARE）都被阻塞，读取结果
	// 不会漏掉并发新增的被授予者。读取不锁用户行：并发调部门由 UpdateUser 的调用方按目标部门可见性单独判定，
	// 与先后串行执行的结果相同。
	RoleGranteeDepartments(ctx context.Context, tenantID, roleID uuid.UUID) ([]uuid.UUID, error)
	// SubjectRoles 返回主体当前绑定的角色（按编码升序，不加锁；调用方以主体行的锁或 LockTenant 串行）。
	SubjectRoles(ctx context.Context, tenantID uuid.UUID, subjectType SubjectType, subjectID uuid.UUID) ([]*Role, error)
	// SubjectRoleIDs 批量返回主体绑定的角色 ID（列表接口填充 roles 字段，一条查询）；没有绑定的主体不出现在结果中。
	SubjectRoleIDs(ctx context.Context, tenantID uuid.UUID, subjectType SubjectType, subjectIDs []uuid.UUID,
	) (map[uuid.UUID][]uuid.UUID, error)
	// InsertSubjectBindings 为新建的主体批量写入初始角色绑定（bindings 为主体 ID → 角色 ID；一条多值 INSERT，
	// 按主体 ID、角色 ID 升序生成行，PG-41）。只用于刚在同一事务内创建、尚无绑定的主体（CreateUser、BatchCreateUsers、
	// CreateApp、bootstrap 与 seed），不比较差异；角色列表为空的主体被跳过。调用方须已按锁顺序 LockKeyShare 读取
	// 全部角色并完成可授予性判定。
	InsertSubjectBindings(ctx context.Context, tenantID uuid.UUID, subjectType SubjectType,
		bindings map[uuid.UUID][]uuid.UUID) error
	// ReplaceSubjectRoles 以 roleIDs 全量替换已有主体的角色绑定（AssignUserRoles、UpdateApp），返回新增与移除的
	// 角色 ID（升序）。调用方须已按锁顺序 LockKeyShare 读取 roleIDs 对应的角色并完成可授予性判定。
	ReplaceSubjectRoles(ctx context.Context, tenantID uuid.UUID, subjectType SubjectType, subjectID uuid.UUID,
		roleIDs []uuid.UUID) (added, removed []uuid.UUID, err error)
	// DeleteSubjectBindings 删除主体的全部角色绑定（删除用户 / 应用），返回被移除的角色 ID（升序）。
	DeleteSubjectBindings(ctx context.Context, tenantID uuid.UUID, subjectType SubjectType, subjectID uuid.UUID,
	) ([]uuid.UUID, error)
}
