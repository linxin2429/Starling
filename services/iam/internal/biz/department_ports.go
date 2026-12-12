package biz

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义部门（组织树）的领域模型与仓储端口（设计文档第 5.1、8.2 节，T2）。
// 部门树用物化路径表达：path = /<根 id32>/…/<自身 id32>/（id32 为 32 位紧凑小写十六进制），子树查询改写为
// path >= p AND path < SubtreeUpperBound(p) 的区间条件（C 排序规则，'0' 是 '/' 的下一个字符）。

// 部门树约束（设计第 8.2 节）。
const (
	// MaxDepartmentDepth 是部门树的最大层级（根为 1）。
	MaxDepartmentDepth = 10
	// MaxDepartmentsPerTenant 是每个租户的部门数上限。
	MaxDepartmentsPerTenant = 5000
	// MaxExpandDepartments 是 ExpandDepartments 一次展开结果的上限（与每租户部门上限一致）。
	MaxExpandDepartments = 5000
)

// LockMode 是读取时对行加的锁（T2 的部门、角色、用户仓储共用）。全局锁顺序见设计第 5.3 节：
// tenant_setting → 被引用的 role / department → iam_user → session → app / app_access_key；
// 批量加锁时仓储按 ID 升序取锁，避免同类行之间死锁。锁只在调用方的 Transactor.InTx 事务内有效。
type LockMode int

// 行锁模式。
const (
	// LockNone 不加锁（READ COMMITTED 的普通读）。
	LockNone LockMode = iota
	// LockKeyShare 为 FOR KEY SHARE：被引用行（分配角色、创建用户引用的角色与部门），阻止并发删除与改主键，
	// 不阻止不改动唯一索引列的更新（改动唯一索引列的 UPDATE 取 FOR UPDATE 级行锁，会等待，例如部门改名或移动——
	// display_name、parent_id 属于 uk_department_tenant_id_parent_id_display_name）；被引用行在锁内不存在即返回
	// 对应的 *_NOT_FOUND。
	LockKeyShare
	// LockShare 为 FOR SHARE：只读复核且不修改该行（刷新令牌对 iam_user 的读取；引用另一个用户作为部门负责人、
	// 应用负责人时确认其未删除——用户为软删除，FOR KEY SHARE 不阻塞软删除的 UPDATE）。
	LockShare
	// LockUpdate 为 FOR UPDATE：改删目标行（UpdateRole、DeleteRole、DeleteDepartment、用户状态变更等）。
	LockUpdate
)

// DepartmentKind 是部门节点类型（department.kind）。
type DepartmentKind string

// 部门节点类型。P1 只接受 DepartmentKindDepartment，customer 为 B2B2C 预留。
const (
	DepartmentKindDepartment DepartmentKind = "department"
	DepartmentKindCustomer   DepartmentKind = "customer"
)

// Department 是部门（department 表的领域表示）。
type Department struct {
	ID       uuid.UUID
	TenantID uuid.UUID
	// ParentID 为上级部门；uuid.Nil 表示根部门。
	ParentID uuid.UUID
	Kind     DepartmentKind
	// DisplayName 为显示名，同一上级下唯一（1～64 个字符）。
	DisplayName string
	SortOrder   int32
	// LeaderUserID 为负责人；uuid.Nil 表示未指定（负责人被删除时清空）。
	LeaderUserID uuid.UUID
	// Path 为物化路径 /<根 id32>/…/<自身 id32>/。
	Path string
	// Depth 为层级，根为 1。
	Depth int
	// Revision 为乐观锁版本（etag）。
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
	CreatedBy string
	UpdatedBy string
}

// Clone 返回副本（审计的前后值需要独立对象）。
func (d *Department) Clone() *Department {
	c := *d
	return &c
}

// IsRoot 判断是否为根部门。
func (d *Department) IsRoot() bool { return d.ParentID == uuid.Nil }

// Contains 判断 other 是否在 d 的子树内（含 d 自身）。
func (d *Department) Contains(other *Department) bool {
	return other != nil && strings.HasPrefix(other.Path, d.Path)
}

// PathIDs 返回从根到自身的部门 ID（含自身）；路径格式非法时返回错误。
func (d *Department) PathIDs() ([]uuid.UUID, error) { return ParseDepartmentPath(d.Path) }

// AncestorIDs 返回从根到直接上级的部门 ID（不含自身，API 的 ancestors 字段）；路径格式非法时返回错误。
func (d *Department) AncestorIDs() ([]uuid.UUID, error) {
	ids, err := ParseDepartmentPath(d.Path)
	if err != nil {
		return nil, err
	}
	return ids[:len(ids)-1], nil
}

// DepartmentPathSegment 返回部门 ID 在物化路径中的段（32 位紧凑小写十六进制）。
func DepartmentPathSegment(id uuid.UUID) string { return hex.EncodeToString(id[:]) }

// ChildDepartmentPath 返回 parentPath 下 id 的物化路径；parentPath 为空表示根部门。
func ChildDepartmentPath(parentPath string, id uuid.UUID) string {
	if parentPath == "" {
		parentPath = "/"
	}
	return parentPath + DepartmentPathSegment(id) + "/"
}

// SubtreeUpperBound 返回子树区间查询的上界（不含）：把 path 末尾的 / 换成 0。
// 子树条件为 path >= p AND path < SubtreeUpperBound(p)（C 排序规则下 '/' < '0' < 'a'）。
func SubtreeUpperBound(path string) string {
	if path == "" {
		return ""
	}
	return path[:len(path)-1] + "0"
}

// ParseDepartmentPath 解析物化路径，返回从根到末端的部门 ID。
func ParseDepartmentPath(path string) ([]uuid.UUID, error) {
	if len(path) < 2 || path[0] != '/' || path[len(path)-1] != '/' {
		return nil, fmt.Errorf("部门路径 %q 格式非法", path)
	}
	segs := strings.Split(path[1:len(path)-1], "/")
	ids := make([]uuid.UUID, len(segs))
	for i, s := range segs {
		b, err := hex.DecodeString(s)
		if err != nil || len(b) != len(uuid.UUID{}) || s != strings.ToLower(s) {
			return nil, fmt.Errorf("部门路径 %q 第 %d 段非法", path, i+1)
		}
		copy(ids[i][:], b)
	}
	return ids, nil
}

// DepartmentPatch 是 UpdateDepartment 可修改的字段；nil 表示不修改。
type DepartmentPatch struct {
	DisplayName *string
	SortOrder   *int32
	// LeaderUserID 指向 uuid.Nil 表示清空负责人。
	LeaderUserID *uuid.UUID
}

// OrgScope 是调用方数据范围对部门与用户列表的可见性约束（由 Caller.OrgScope 生成，data 翻译为 SQL 条件）。
// 各字段为 OR 关系；全部为空时什么都看不到（fail closed，见 MatchesNothing）。
//
//   - 部门：All，或 path 落在 SubtreeRoots 任一部门的子树区间内（data 以根部门 ID 关联 department 取 path，
//     不展开），或 id ∈ Departments，或 created_by = CreatedBy；
//   - 用户：All，或 department_id 所在部门落在 SubtreeRoots 子树内，或 department_id ∈ Departments，
//     或 created_by = CreatedBy。
type OrgScope struct {
	// All 为 true 时不过滤。
	All bool
	// SubtreeRoots 为「本部门及下级」的根部门。
	SubtreeRoots []uuid.UUID
	// Departments 为精确可见的部门（本部门、自定义部门，不含下级）。
	Departments []uuid.UUID
	// CreatedBy 非空时为「仅本人」：created_by 等于该值（PG-15 格式，如 user:<id>）。
	CreatedBy string
}

// MatchesNothing 判断约束是否不允许看到任何数据（列表可直接返回空结果）。
func (s OrgScope) MatchesNothing() bool {
	return !s.All && len(s.SubtreeRoots) == 0 && len(s.Departments) == 0 && s.CreatedBy == ""
}

// DepartmentExpander 展开部门子树（Caller 惰性计算可见部门集合使用，DepartmentRepo 满足该接口）。
type DepartmentExpander interface {
	// ExpandSubtrees 返回 ids 中现存部门的整棵子树的部门 ID（含自身、去重、按 ID 升序）；不存在的 ID 被忽略。
	// 结果超过 limit 时返回 ErrDepartmentTreeInvalid（metadata limit）。用区间条件查询，必须在该租户的事务内调用；
	// 需要「结果与 org_tree_version 同一快照」时在 Transactor.InSnapshot 内调用（ExpandDepartments）。
	ExpandSubtrees(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, limit int) ([]uuid.UUID, error)
}

// DepartmentRepo 是部门仓储（data 实现）。全部方法必须在该租户的 Transactor 事务内调用；
// 结构性变更（创建、移动、删除）的事务须先 Versions.LockTenant（租户级串行，防止并发移动成环与超量），
// 再按需对部门行加锁，最后 Versions.BumpOrgTree。etag 校验由 biz 在 LockUpdate 读取后比较 Revision 完成。
//
// 负责人引用：设置新的负责人（CreateDepartment 指定负责人、UpdateDepartment 把负责人改为另一个非空用户）的事务
// 先 Versions.LockTenant，再对部门行 LockUpdate，最后对新负责人 UserRepo.GetUser(LockShare) 确认其未删除；负责人
// 不变或清空时不锁用户行、也不需要租户级锁。由此与 DeleteUser（租户级锁 → ClearLeader → 用户行）串行，既不会
// 反向等待死锁，也不会留下指向已删除用户的负责人。
type DepartmentRepo interface {
	DepartmentExpander

	// GetDepartment 按 ID 读取部门并按 lock 加行锁；不存在返回 ErrDepartmentNotFound（metadata department_id）。
	GetDepartment(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*Department, error)
	// GetDepartments 批量读取现存部门并按 lock 加行锁（按 ID 升序取锁）；结果按 ID 升序，不存在的 ID 被省略，
	// 由调用方判定缺失（CreateUser / BatchCreateUsers 的目标部门、角色的自定义部门、数据范围合成）。
	GetDepartments(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, lock LockMode) ([]*Department, error)
	// ListDepartments 按条件分页列出部门。过滤字段（API 字段名）：parent（部门 ID 字符串，空串表示根部门；只支持
	// = 与 !=，parent != X 包含根部门）、display_name（支持前缀）、kind（department / customer）；排序字段：depth、
	// sort_order、display_name、create_time，默认 depth, sort_order, display_name。scope 为调用方可见性约束
	// （先校验过滤与排序，MatchesNothing 时再直接返回空，非法参数对任何调用方都报错）。
	ListDepartments(ctx context.Context, tenantID uuid.UUID, q listing.Query, scope OrgScope) ([]*Department, error)
	// CountDepartments 返回与 ListDepartments 相同条件（不含分页）的总数。
	CountDepartments(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
		scope OrgScope) (int64, error)
	// CountTenantDepartments 返回租户的部门总数（创建前判定 MaxDepartmentsPerTenant，须在 LockTenant 之后调用）。
	CountTenantDepartments(ctx context.Context, tenantID uuid.UUID) (int, error)
	// SubtreeMaxDepth 返回以 path 为根的子树（含根）中最深部门的层级（区间查询，用于移动时判定层级上限）；
	// 子树不存在时返回 0。
	SubtreeMaxDepth(ctx context.Context, tenantID uuid.UUID, path string) (int, error)
	// InsertDepartment 创建部门：d 的全部字段由调用方填好（ID、Path、Depth、Revision = 1、时间与操作者）。
	// 同级重名返回 ErrDepartmentNameDuplicated（metadata display_name）。
	InsertDepartment(ctx context.Context, d *Department) error
	// UpdateDepartment 按 patch 更新部门并 revision + 1，返回更新后的部门；调用方须已 LockUpdate 读取并校验 etag。
	// 同级重名返回 ErrDepartmentNameDuplicated；部门不存在返回 ErrDepartmentNotFound。
	UpdateDepartment(ctx context.Context, tenantID, id uuid.UUID, patch DepartmentPatch) (*Department, error)
	// MoveDepartment 把部门 id 移到 newParentID 之下：改写其 parent_id（revision + 1），并把整棵子树（含自身）
	// path 的前缀 oldPath 替换为 newPath、depth 加 depthDelta（一条 UPDATE，区间条件），返回更新后的部门。
	// 调用方须已 LockTenant、校验不成环与层级上限；新上级下重名返回不带 metadata 的 ErrDepartmentNameDuplicated
	// （冲突的必是被移动部门的显示名，metadata display_name 由 biz 补充）。
	MoveDepartment(ctx context.Context, tenantID, id, newParentID uuid.UUID, oldPath, newPath string,
		depthDelta int) (*Department, error)
	// DeleteDepartment 物理删除部门行；调用方须已 LockTenant、LockUpdate 读取并确认无下级、无成员。
	// 部门不存在返回 ErrDepartmentNotFound。
	DeleteDepartment(ctx context.Context, tenantID, id uuid.UUID) error
	// DeleteRoleDepartmentRefs 删除引用该部门的 role_department 行（角色自定义数据范围中的该部门），同一语句对受影响
	// 角色 revision + 1 并更新 updated_at / updated_by（CustomDepartmentIDs 属于角色的表示，etag 随之失效），返回其
	// 编码（去重、升序）。DeleteDepartment 用例在 LockTenant、LockUpdate 读取部门并确认可删除之后、DeleteDepartment
	// 之前调用；结果非空时由用例以 PermReasonRoleDataScopeChanged 递增 perm_version（受影响角色的数据范围缩小），
	// 并按编码读取这些角色、为每个角色写一条审计（级联变更每个资源一条，ADR-0028）。
	// 锁：角色行的更新取 FOR NO KEY UPDATE，与引用角色的 FOR KEY SHARE 不互斥；UpdateRole / DeleteRole 先取租户级锁，
	// 与本调用串行，不会形成角色行与部门行的反向等待。
	DeleteRoleDepartmentRefs(ctx context.Context, tenantID, departmentID uuid.UUID) ([]string, error)
	// HasChildren 判断部门是否有下级部门。
	HasChildren(ctx context.Context, tenantID, id uuid.UUID) (bool, error)
	// HasMembers 判断部门是否有未删除的用户（iam_user.department_id）。
	HasMembers(ctx context.Context, tenantID, id uuid.UUID) (bool, error)
	// ClearLeader 清空以 userID 为负责人的部门的 leader_user_id（revision + 1），返回被修改的部门（修改后的值，
	// 供逐个审计）。DeleteUser 在 Versions.LockTenant 之后、对 iam_user 取任何行锁之前调用（锁顺序
	// tenant_setting → department → iam_user），随后才 GetUser(LockUpdate) 校验 etag 与保护规则，校验失败时整个
	// 事务回滚、清空随之撤销（可先不加锁读取用户做前置判定，锁内复核 Revision）。设置负责人的路径同样持有租户级锁
	// （见 DepartmentRepo 的锁语义），因此 ClearLeader 之后不会再出现指向该用户的新引用。
	ClearLeader(ctx context.Context, tenantID, userID uuid.UUID) ([]*Department, error)
}
