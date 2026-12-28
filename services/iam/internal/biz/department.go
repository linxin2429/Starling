package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件实现部门（组织树）的用例（设计文档第 5.3、8.2、9.4 节，T2）：按 ID 读取与列表按调用方数据范围过滤，
// 创建 / 移动 / 删除在租户级锁下串行并递增 org_tree_version，ExpandDepartments 在只读快照中展开子树。

const (
	// MaxExpandInputs 是 ExpandDepartments 一次请求的部门数上限（设计第 9.2 节）。
	MaxExpandInputs = 100
	// maxDepartmentNameLen 是部门显示名的最大字符数。
	maxDepartmentNameLen = 64

	deptAuditEntity  = "department"
	deptResourceType = "iam.iot/Department"
)

// DepartmentInput 是 CreateDepartment 的输入。
type DepartmentInput struct {
	// ParentID 为上级部门；uuid.Nil 表示创建根部门（要求调用方数据范围为 ALL）。
	ParentID uuid.UUID
	// Kind 为节点类型；空值按 DepartmentKindDepartment 处理，P1 只接受 DepartmentKindDepartment。
	Kind        DepartmentKind
	DisplayName string
	SortOrder   int32
	// LeaderUserID 为负责人；uuid.Nil 表示不指定。
	LeaderUserID uuid.UUID
}

// RoleCustomDepartments 是删除部门时连带修改的角色的审计值（资源类型 iam.iot/Role）。只含这次变更涉及的字段：
// DeleteRoleDepartmentRefs 只返回角色编码，变更前角色的完整表示（如更新时间）无法取得，前值由变更后的值加回
// 被删除的部门、revision 减 1 得到。
type RoleCustomDepartments struct {
	ID   uuid.UUID
	Code string
	// DepartmentIDs 为自定义数据范围的部门（升序）。
	DepartmentIDs []uuid.UUID
	Revision      int64
}

// DepartmentPage 是 ListDepartments 的结果。
type DepartmentPage struct {
	Departments []*Department
	// TotalSize 为满足过滤条件且对调用方可见的总数。
	TotalSize int64
}

// DepartmentDeps 是部门用例的依赖。
type DepartmentDeps struct {
	Tx          Transactor
	Callers     *CallerResolver
	Departments DepartmentRepo
	// Roles 供删除部门后读取连带修改的角色（逐个审计）。
	Roles RoleRepo
	Users UserRepo
	// VersionRepo 供 ExpandDepartments 读取 org_tree_version（与展开结果同一快照）。
	VersionRepo VersionRepo
	Versions    *Versions
	Events      EventPublisher
	Auditor     Auditor
	Clock       Clock
	IDs         IDGenerator
}

// DepartmentUsecase 实现 DepartmentService 与 InternalService.ExpandDepartments 的业务规则。可并发使用。
type DepartmentUsecase struct {
	d DepartmentDeps
}

// NewDepartmentUsecase 创建部门用例。
func NewDepartmentUsecase(d DepartmentDeps) *DepartmentUsecase { return &DepartmentUsecase{d: d} }

// deptResourceName 返回审计的资源名 departments/<id>。
func deptResourceName(id uuid.UUID) string { return "departments/" + id.String() }

// deptNotFound 返回带 department_id 的 ErrDepartmentNotFound。
func deptNotFound(id uuid.UUID) error {
	return ErrDepartmentNotFound.WithMetadata("department_id", id.String())
}

// deptTreeInvalid 返回带 limit 的 ErrDepartmentTreeInvalid；message 为具体原因（中文默认文案）。
func deptTreeInvalid(limit, message string) error {
	return ErrDepartmentTreeInvalid.WithMetadata("limit", limit).WithMessage(message)
}

// deptRequireRootScope 判定在根位置创建或移动部门：根部门只对数据范围为 ALL 的调用方可见（含 padm）。
func deptRequireRootScope(c *Caller) error {
	if c.DataScope() != DataScopeAll {
		return notGrantable(GrantCheckDataScope)
	}
	return nil
}

// checkRevision 比较 etag 期望的 revision（部门、角色、用户共用）；expected 为 0 表示不校验，不匹配返回 ErrConflict。
func checkRevision(expected, actual int64) error {
	if expected != 0 && expected != actual {
		return ErrConflict
	}
	return nil
}

// validateDepartmentName 校验显示名：非空白、不超过 64 个字符。
func validateDepartmentName(name string) error {
	if strings.TrimSpace(name) == "" {
		return InvalidField("department.display_name", "不能为空")
	}
	if utf8.RuneCountInString(name) > maxDepartmentNameLen {
		return InvalidField("department.display_name", "不能超过 64 个字符")
	}
	return nil
}

// validateDepartmentInput 校验创建输入并补全默认值。
func validateDepartmentInput(in *DepartmentInput) error {
	if err := validateDepartmentName(in.DisplayName); err != nil {
		return err
	}
	switch in.Kind {
	case "":
		in.Kind = DepartmentKindDepartment
	case DepartmentKindDepartment:
	default:
		return InvalidField("department.kind", "当前只支持 KIND_DEPARTMENT")
	}
	if in.SortOrder < 0 {
		return InvalidField("department.sort_order", "不能为负数")
	}
	return nil
}

// validateDepartmentPatch 校验更新补丁中出现的字段（update_mask 显式包含而值为零的显示名同样拒绝）。
func validateDepartmentPatch(p DepartmentPatch) error {
	if p.DisplayName != nil {
		if err := validateDepartmentName(*p.DisplayName); err != nil {
			return err
		}
	}
	if p.SortOrder != nil && *p.SortOrder < 0 {
		return InvalidField("department.sort_order", "不能为负数")
	}
	return nil
}

// deptEffectivePatch 去掉与当前值相同的字段；全部相同时返回 false（幂等无操作）。
func deptEffectivePatch(cur *Department, p DepartmentPatch) (DepartmentPatch, bool) {
	var out DepartmentPatch
	if p.DisplayName != nil && *p.DisplayName != cur.DisplayName {
		out.DisplayName = p.DisplayName
	}
	if p.SortOrder != nil && *p.SortOrder != cur.SortOrder {
		out.SortOrder = p.SortOrder
	}
	if p.LeaderUserID != nil && *p.LeaderUserID != cur.LeaderUserID {
		out.LeaderUserID = p.LeaderUserID
	}
	return out, out.DisplayName != nil || out.SortOrder != nil || out.LeaderUserID != nil
}

// visibleDepartment 读取部门并按 lock 加锁；不存在或对调用方不可见时返回 DEPARTMENT_NOT_FOUND（BOLA）。
func (uc *DepartmentUsecase) visibleDepartment(ctx context.Context, c *Caller, id uuid.UUID, lock LockMode,
) (*Department, error) {
	d, err := uc.d.Departments.GetDepartment(ctx, c.TenantID(), id, lock)
	if err != nil {
		return nil, err
	}
	if !c.SeesDepartment(d) {
		return nil, deptNotFound(id)
	}
	return d, nil
}

// lockTarget 对要修改的部门 FOR UPDATE 读取，校验可见性与 etag。
func (uc *DepartmentUsecase) lockTarget(ctx context.Context, c *Caller, id uuid.UUID, expectedRevision int64,
) (*Department, error) {
	cur, err := uc.visibleDepartment(ctx, c, id, LockUpdate)
	if err != nil {
		return nil, err
	}
	if err := checkRevision(expectedRevision, cur.Revision); err != nil {
		return nil, err
	}
	return cur, nil
}

// placement 返回新位置（上级 parentID 之下）的上级路径与层级：parentID 为 uuid.Nil 时为根位置（要求 ALL）；
// 否则上级 FOR KEY SHARE 读取且须对调用方可见。
func (uc *DepartmentUsecase) placement(ctx context.Context, c *Caller, parentID uuid.UUID,
) (parent *Department, depth int, err error) {
	if parentID == uuid.Nil {
		return nil, 1, deptRequireRootScope(c)
	}
	parent, err = uc.visibleDepartment(ctx, c, parentID, LockKeyShare)
	if err != nil {
		return nil, 0, err
	}
	return parent, parent.Depth + 1, nil
}

// lockLeader 按负责人引用协议确认新负责人：调用方须已 LockTenant 并锁定部门相关行；对用户 LockShare 读取
// （未删除），且负责人须在调用方数据范围内，否则返回 USER_NOT_FOUND。
func (uc *DepartmentUsecase) lockLeader(ctx context.Context, c *Caller, userID uuid.UUID) error {
	u, err := uc.d.Users.GetUser(ctx, c.TenantID(), userID, LockShare)
	if err != nil {
		return err
	}
	return requireVisible(ctx, c, u)
}

// audit 写一条部门审计。
func (uc *DepartmentUsecase) audit(ctx context.Context, tenantID, id uuid.UUID, action string, oldValue, newValue any,
) error {
	return uc.d.Auditor.Record(ctx, AuditEntry{
		TenantID: tenantID, Entity: deptAuditEntity, Action: action, ResourceType: deptResourceType,
		ResourceName: deptResourceName(id), Old: oldValue, New: newValue,
	})
}

// GetDepartment 按 ID 读取对调用方可见的部门。
func (uc *DepartmentUsecase) GetDepartment(ctx context.Context, id uuid.UUID) (*Department, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	var out *Department
	err = uc.d.Tx.InSnapshot(ctx, c.TenantID(), func(ctx context.Context) error {
		out, err = uc.visibleDepartment(ctx, c, id, LockNone)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListDepartments 按调用方数据范围列出部门，并返回同一快照中的总数。
func (uc *DepartmentUsecase) ListDepartments(ctx context.Context, q listing.Query) (*DepartmentPage, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	scope := c.OrgScope()
	out := &DepartmentPage{}
	err = uc.d.Tx.InSnapshot(ctx, c.TenantID(), func(ctx context.Context) error {
		rows, err := uc.d.Departments.ListDepartments(ctx, c.TenantID(), q, scope)
		if err != nil {
			return err
		}
		total, err := uc.d.Departments.CountDepartments(ctx, c.TenantID(), q.Filter, scope)
		if err != nil {
			return err
		}
		out.Departments, out.TotalSize = rows, total
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CreateDepartment 创建部门。锁顺序：tenant_setting → 上级部门（FOR KEY SHARE）→ 负责人（FOR SHARE）。
// 上级须对调用方可见，且新部门须落在调用方数据范围内（不能在自己看不见的位置建部门）；根部门要求 ALL。
func (uc *DepartmentUsecase) CreateDepartment(ctx context.Context, in DepartmentInput) (*Department, error) {
	if err := validateDepartmentInput(&in); err != nil {
		return nil, err
	}
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	if in.ParentID == uuid.Nil {
		if err := deptRequireRootScope(c); err != nil {
			return nil, err
		}
	}
	var out *Department
	err = uc.d.Tx.InTx(ctx, c.TenantID(), func(ctx context.Context) error {
		out, err = uc.create(ctx, c, in)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (uc *DepartmentUsecase) create(ctx context.Context, c *Caller, in DepartmentInput) (*Department, error) {
	tenantID := c.TenantID()
	if _, err := uc.d.Versions.LockTenant(ctx, tenantID); err != nil {
		return nil, err
	}
	parent, depth, err := uc.placement(ctx, c, in.ParentID)
	if err != nil {
		return nil, err
	}
	parentPath := ""
	if parent != nil {
		parentPath = parent.Path
	}
	id := uc.d.IDs.New()
	now, by := uc.d.Clock.Now(), CreatedBy(ctx)
	d := &Department{
		ID: id, TenantID: tenantID, ParentID: in.ParentID, Kind: in.Kind, DisplayName: in.DisplayName,
		SortOrder: in.SortOrder, LeaderUserID: in.LeaderUserID, Path: ChildDepartmentPath(parentPath, id),
		Depth: depth, Revision: 1, CreatedAt: now, UpdatedAt: now, CreatedBy: by, UpdatedBy: by,
	}
	if !c.SeesDepartment(d) {
		return nil, notGrantable(GrantCheckDataScope, "department", in.ParentID.String())
	}
	if depth > MaxDepartmentDepth {
		return nil, deptTreeInvalid(strconv.Itoa(MaxDepartmentDepth), "部门层级不能超过 10 层")
	}
	n, err := uc.d.Departments.CountTenantDepartments(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	if n >= MaxDepartmentsPerTenant {
		return nil, deptTreeInvalid(strconv.Itoa(MaxDepartmentsPerTenant), "租户的部门数已达上限 5000")
	}
	if in.LeaderUserID != uuid.Nil {
		if err := uc.lockLeader(ctx, c, in.LeaderUserID); err != nil {
			return nil, err
		}
	}
	if err := uc.d.Departments.InsertDepartment(ctx, d); err != nil {
		return nil, err
	}
	if err := uc.bumpTree(ctx, tenantID); err != nil {
		return nil, err
	}
	return d, uc.audit(ctx, tenantID, id, "created", nil, d)
}

// UpdateDepartment 修改显示名、排序号与负责人（不改变树结构，不递增版本）。expectedRevision 为 0 表示不校验 etag。
// 把负责人设为非空用户时按负责人引用协议先取租户级锁：tenant_setting → 部门（FOR UPDATE）→ 负责人（FOR SHARE）；
// 其余情况只锁部门行。字段与当前值相同时为幂等无操作（不递增 revision、不写审计）。
func (uc *DepartmentUsecase) UpdateDepartment(ctx context.Context, id uuid.UUID, patch DepartmentPatch,
	expectedRevision int64,
) (*Department, error) {
	if err := validateDepartmentPatch(patch); err != nil {
		return nil, err
	}
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	var out *Department
	err = uc.d.Tx.InTx(ctx, c.TenantID(), func(ctx context.Context) error {
		out, err = uc.update(ctx, c, id, patch, expectedRevision)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (uc *DepartmentUsecase) update(ctx context.Context, c *Caller, id uuid.UUID, patch DepartmentPatch,
	expectedRevision int64,
) (*Department, error) {
	tenantID := c.TenantID()
	if patch.LeaderUserID != nil && *patch.LeaderUserID != uuid.Nil {
		if _, err := uc.d.Versions.LockTenant(ctx, tenantID); err != nil {
			return nil, err
		}
	}
	cur, err := uc.lockTarget(ctx, c, id, expectedRevision)
	if err != nil {
		return nil, err
	}
	eff, changed := deptEffectivePatch(cur, patch)
	if !changed {
		return cur, nil
	}
	if eff.LeaderUserID != nil && *eff.LeaderUserID != uuid.Nil {
		if err := uc.lockLeader(ctx, c, *eff.LeaderUserID); err != nil {
			return nil, err
		}
	}
	updated, err := uc.d.Departments.UpdateDepartment(ctx, tenantID, id, eff)
	if err != nil {
		return nil, err
	}
	return updated, uc.audit(ctx, tenantID, id, "updated", cur, updated)
}

// MoveDepartment 把部门连同子树移到 newParentID 之下（uuid.Nil 表示移为根部门，要求 ALL）。
// 锁顺序：tenant_setting → 被移动的部门（FOR UPDATE）→ 新上级（FOR KEY SHARE）；两者都须对调用方可见
// （第 9.4 节第 4 条）。新上级不能是自身或其下级，移动后子树层级不超过 10。上级不变时为幂等无操作。
func (uc *DepartmentUsecase) MoveDepartment(ctx context.Context, id, newParentID uuid.UUID, expectedRevision int64,
) (*Department, error) {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return nil, err
	}
	var out *Department
	err = uc.d.Tx.InTx(ctx, c.TenantID(), func(ctx context.Context) error {
		out, err = uc.move(ctx, c, id, newParentID, expectedRevision)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (uc *DepartmentUsecase) move(ctx context.Context, c *Caller, id, newParentID uuid.UUID, expectedRevision int64,
) (*Department, error) {
	tenantID := c.TenantID()
	if _, err := uc.d.Versions.LockTenant(ctx, tenantID); err != nil {
		return nil, err
	}
	cur, err := uc.lockTarget(ctx, c, id, expectedRevision)
	if err != nil {
		return nil, err
	}
	if newParentID == cur.ParentID {
		return cur, nil
	}
	parent, depth, err := uc.placement(ctx, c, newParentID)
	if err != nil {
		return nil, err
	}
	parentPath := ""
	if parent != nil {
		if cur.Contains(parent) {
			return nil, deptTreeInvalid("cycle", "不能移动到自身或其下级部门之下")
		}
		parentPath = parent.Path
	}
	maxDepth, err := uc.d.Departments.SubtreeMaxDepth(ctx, tenantID, cur.Path)
	if err != nil {
		return nil, err
	}
	delta := depth - cur.Depth
	if maxDepth+delta > MaxDepartmentDepth {
		return nil, deptTreeInvalid(strconv.Itoa(MaxDepartmentDepth), "移动后部门层级不能超过 10 层")
	}
	moved, err := uc.d.Departments.MoveDepartment(ctx, tenantID, id, newParentID, cur.Path,
		ChildDepartmentPath(parentPath, id), delta)
	if errors.Is(err, ErrDepartmentNameDuplicated) {
		return nil, ErrDepartmentNameDuplicated.WithMetadata("display_name", cur.DisplayName)
	}
	if err != nil {
		return nil, err
	}
	if err := uc.bumpTree(ctx, tenantID); err != nil {
		return nil, err
	}
	return moved, uc.audit(ctx, tenantID, id, "moved", cur, moved)
}

// DeleteDepartment 删除没有下级与成员的部门。锁顺序：tenant_setting → 部门（FOR UPDATE）→ 引用它的角色
// （FOR NO KEY UPDATE，DeleteRoleDepartmentRefs）。被角色自定义数据范围引用时移除引用并递增 perm_version
// （ROLE_DATA_SCOPE_CHANGED，角色编码随事件）；随后递增 org_tree_version、发布 department.deleted，为部门与
// 每个受影响的角色各写一条审计。
func (uc *DepartmentUsecase) DeleteDepartment(ctx context.Context, id uuid.UUID, expectedRevision int64) error {
	c, err := uc.d.Callers.Resolve(ctx)
	if err != nil {
		return err
	}
	return uc.d.Tx.InTx(ctx, c.TenantID(), func(ctx context.Context) error {
		return uc.delete(ctx, c, id, expectedRevision)
	})
}

func (uc *DepartmentUsecase) delete(ctx context.Context, c *Caller, id uuid.UUID, expectedRevision int64) error {
	tenantID := c.TenantID()
	if _, err := uc.d.Versions.LockTenant(ctx, tenantID); err != nil {
		return err
	}
	cur, err := uc.lockTarget(ctx, c, id, expectedRevision)
	if err != nil {
		return err
	}
	if err := uc.checkEmpty(ctx, tenantID, id); err != nil {
		return err
	}
	roles, err := uc.removeRoleRefs(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if err := uc.d.Departments.DeleteDepartment(ctx, tenantID, id); err != nil {
		return err
	}
	if err := uc.bumpTree(ctx, tenantID); err != nil {
		return err
	}
	err = uc.d.Events.Publish(ctx, Event{
		TenantID: tenantID, AggregateID: id.String(), AggregateVersion: cur.Revision,
		Payload: DepartmentDeleted{DepartmentID: id, ParentDepartmentID: cur.ParentID},
	})
	if err != nil {
		return err
	}
	if err := uc.audit(ctx, tenantID, id, "deleted", cur, nil); err != nil {
		return err
	}
	return uc.auditRoleRefs(ctx, tenantID, id, roles)
}

// removeRoleRefs 移除角色自定义数据范围对部门的引用；有角色受影响时以 ROLE_DATA_SCOPE_CHANGED 递增 perm_version
// （角色编码随事件），并在同一事务内读取这些角色修改后的值（编码升序），供逐个审计。
func (uc *DepartmentUsecase) removeRoleRefs(ctx context.Context, tenantID, id uuid.UUID) ([]*Role, error) {
	codes, err := uc.d.Departments.DeleteRoleDepartmentRefs(ctx, tenantID, id)
	if err != nil {
		return nil, err
	}
	if len(codes) == 0 {
		return nil, nil
	}
	if _, err := uc.d.Versions.BumpPerm(ctx, tenantID, PermReasonRoleDataScopeChanged, codes); err != nil {
		return nil, err
	}
	roles, err := uc.d.Roles.GetRolesByCodes(ctx, tenantID, codes)
	if err != nil {
		return nil, err
	}
	if len(roles) != len(codes) {
		return nil, fmt.Errorf("读取移除部门引用的角色：期望 %d 个，读到 %d 个", len(codes), len(roles))
	}
	return roles, nil
}

// auditRoleRefs 为每个移除了部门引用的角色写一条 updated 审计（级联变更每个资源一条，ADR-0028）。
func (uc *DepartmentUsecase) auditRoleRefs(ctx context.Context, tenantID, departmentID uuid.UUID, roles []*Role) error {
	for _, r := range roles {
		before := sortedUnique(append(slices.Clone(r.CustomDepartmentIDs), departmentID))
		oldValue := &RoleCustomDepartments{ID: r.ID, Code: r.Code, DepartmentIDs: before, Revision: r.Revision - 1}
		newValue := &RoleCustomDepartments{
			ID: r.ID, Code: r.Code, DepartmentIDs: slices.Clone(r.CustomDepartmentIDs), Revision: r.Revision,
		}
		err := uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: tenantID, Entity: roleAuditEntity, Action: "updated", ResourceType: roleResourceType,
			ResourceName: roleResourcePrefix + r.ID.String(), Old: oldValue, New: newValue,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// checkEmpty 判定部门没有下级部门与未删除的成员，否则返回 DEPARTMENT_NOT_EMPTY。
func (uc *DepartmentUsecase) checkEmpty(ctx context.Context, tenantID, id uuid.UUID) error {
	children, err := uc.d.Departments.HasChildren(ctx, tenantID, id)
	if err != nil {
		return err
	}
	if !children {
		members, err := uc.d.Departments.HasMembers(ctx, tenantID, id)
		if err != nil {
			return err
		}
		if !members {
			return nil
		}
	}
	return ErrDepartmentNotEmpty.WithMetadata("department_id", id.String())
}

// ExpandDepartments 在租户 tenantID 的只读快照中展开 ids 的子树（含自身、去重、升序，不存在的部门被忽略），
// 并返回同一快照中的 org_tree_version（设计第 5.3、9.2 节）。调用方白名单由 server 的鉴权包装器判定。
func (uc *DepartmentUsecase) ExpandDepartments(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID,
) ([]uuid.UUID, int64, error) {
	if len(ids) == 0 || len(ids) > MaxExpandInputs {
		return nil, 0, InvalidField("department_ids", "数量须为 1～100")
	}
	var (
		out     []uuid.UUID
		version int64
	)
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		s, err := uc.d.VersionRepo.GetTenantSetting(ctx, tenantID)
		if err != nil {
			return err
		}
		expanded, err := uc.d.Departments.ExpandSubtrees(ctx, tenantID, ids, MaxExpandDepartments)
		if err != nil {
			return err
		}
		out, version = expanded, s.OrgTreeVersion
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return out, version, nil
}

// bumpTree 组织变化可能让冻结范围内的设备进出可见集。即使删除同时清理了角色，也只在此处推进一次授权代次。
func (uc *DepartmentUsecase) bumpTree(ctx context.Context, tenantID uuid.UUID) error {
	if _, err := uc.d.Versions.BumpOrgTree(ctx, tenantID); err != nil {
		return err
	}
	return uc.d.Versions.invalidateShared(ctx, uc.d.Auditor, tenantID, "department_tree_changed")
}
