package data

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// roleColumns 是读取角色与 RETURNING 共用的列。
var roleColumns = []string{
	"id", "tenant_id", "code", "display_name", "description", "template_code", "data_scope", "revision",
	"created_at", "updated_at", "created_by", "updated_by",
}

// roleChildColumns 是 role_permission / role_department 写入的公共列（另加各自的值列）。
var roleChildColumns = []string{"id", "tenant_id", "role_id", "created_at", "updated_at", "created_by", "updated_by"}

// roleFilterColumns 是 ListRoles / CountRoles 的过滤白名单；builtin 映射为布尔表达式（PG-39）。
var roleFilterColumns = map[string]db.FilterColumn{
	"builtin":      {Name: "(template_code IS NOT NULL)", Kind: db.ColBool},
	"code":         {Name: "code", Kind: db.ColText},
	"display_name": {Name: "display_name", Kind: db.ColText},
}

// roleOrderColumns 是 ListRoles 的排序白名单。
// code 按字节序排序，与 GetRolesByCodes、SubjectRoles 一致，不受数据库默认排序规则影响。
var roleOrderColumns = map[string]db.FilterColumn{
	"create_time": {Name: "created_at"},
	"code":        {Name: `code COLLATE "C"`},
}

// roleDefaultOrder 是 ListRoles 的默认排序（create_time 降序）。
var roleDefaultOrder = []listing.OrderField{{Field: "create_time", Desc: true}}

// RoleRepo 实现 biz.RoleRepo（role、role_permission、role_department、role_binding）。
type RoleRepo struct{ d *Data }

var _ biz.RoleRepo = (*RoleRepo)(nil)

// NewRoleRepo 创建角色仓储。
func NewRoleRepo(d *Data) *RoleRepo { return &RoleRepo{d: d} }

// selectRoles 返回读取角色行的查询起点，按 lock 追加锁子句。
func selectRoles(tx *gorm.DB, lock biz.LockMode) (*gorm.DB, error) {
	return withLock(tx.Select(roleColumns), lock)
}

// roleFromModel 把行转换为领域对象（权限与自定义部门由 withRoleDetails 补全）。
func roleFromModel(row *roleModel) (*biz.Role, error) {
	scope, ok := biz.ParseDataScope(row.DataScope)
	if !ok {
		return nil, fmt.Errorf("角色 %s 的数据范围 %q 非法", row.ID, row.DataScope)
	}
	return &biz.Role{
		ID: row.ID, TenantID: row.TenantID, Code: row.Code, DisplayName: row.DisplayName,
		Description: row.Description, TemplateCode: deref(row.TemplateCode), DataScope: scope, Revision: row.Revision,
		CreatedAt: row.CreatedAt.UTC(), UpdatedAt: row.UpdatedAt.UTC(), CreatedBy: row.CreatedBy,
		UpdatedBy: row.UpdatedBy,
	}, nil
}

// withRoleDetails 把行转换为领域对象，并各用一条查询补全全部角色的权限与自定义部门（PG-41）。
func withRoleDetails(tx *gorm.DB, tenantID uuid.UUID, rows []roleModel) ([]*biz.Role, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	out := make([]*biz.Role, len(rows))
	idx := make(map[uuid.UUID]*biz.Role, len(rows))
	ids := make([]uuid.UUID, len(rows))
	for i := range rows {
		role, err := roleFromModel(&rows[i])
		if err != nil {
			return nil, err
		}
		out[i], idx[role.ID], ids[i] = role, role, role.ID
	}
	var perms []rolePermissionModel
	err := tx.Select("role_id", "permission").Where("tenant_id = ? AND role_id = ANY(?)", tenantID, db.Array(ids)).
		Order(`role_id, permission COLLATE "C"`).Find(&perms).Error
	if err != nil {
		return nil, wrap("读取角色权限", err)
	}
	for i := range perms {
		role := idx[perms[i].RoleID]
		role.Permissions = append(role.Permissions, perms[i].Permission)
	}
	var depts []roleDepartmentModel
	err = tx.Select("role_id", "department_id").Where("tenant_id = ? AND role_id = ANY(?)", tenantID, db.Array(ids)).
		Order("role_id, department_id").Find(&depts).Error
	if err != nil {
		return nil, wrap("读取角色自定义部门", err)
	}
	for i := range depts {
		role := idx[depts[i].RoleID]
		role.CustomDepartmentIDs = append(role.CustomDepartmentIDs, depts[i].DepartmentID)
	}
	return out, nil
}

// GetRole 实现 biz.RoleRepo。
func (r *RoleRepo) GetRole(ctx context.Context, tenantID, id uuid.UUID, lock biz.LockMode) (*biz.Role, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := selectRoles(tx, lock)
	if err != nil {
		return nil, err
	}
	var row roleModel
	err = q.Where("tenant_id = ? AND id = ?", tenantID, id).Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrRoleNotFound.WithMetadata("role", id.String())
	}
	if err != nil {
		return nil, wrap("读取角色", err)
	}
	roles, err := withRoleDetails(tx, tenantID, []roleModel{row})
	if err != nil {
		return nil, err
	}
	return roles[0], nil
}

// GetRoles 实现 biz.RoleRepo：按 ID 升序读取（行锁也按该顺序获取）。
func (r *RoleRepo) GetRoles(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID, lock biz.LockMode,
) ([]*biz.Role, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	q, err := selectRoles(tx, lock)
	if err != nil {
		return nil, err
	}
	var rows []roleModel
	err = q.Where("tenant_id = ? AND id = ANY(?)", tenantID, db.Array(ids)).Order("id").Find(&rows).Error
	if err != nil {
		return nil, wrap("批量读取角色", err)
	}
	return withRoleDetails(tx, tenantID, rows)
}

// GetRolesByCodes 实现 biz.RoleRepo。
func (r *RoleRepo) GetRolesByCodes(ctx context.Context, tenantID uuid.UUID, codes []string) ([]*biz.Role, error) {
	if len(codes) == 0 {
		return nil, nil
	}
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []roleModel
	err = tx.Select(roleColumns).Where("tenant_id = ? AND code = ANY(?)", tenantID, db.Array(codes)).
		Order(`code COLLATE "C"`).Find(&rows).Error
	if err != nil {
		return nil, wrap("按编码读取角色", err)
	}
	return withRoleDetails(tx, tenantID, rows)
}

// filteredRoles 返回按 filter 过滤的角色查询。
func filteredRoles(tx *gorm.DB, tenantID uuid.UUID, filter []listing.FilterCondition) (*gorm.DB, error) {
	return db.ApplyFilter(tx.Model(&roleModel{}).Where("tenant_id = ?", tenantID), filter, roleFilterColumns)
}

// ListRoles 实现 biz.RoleRepo。
func (r *RoleRepo) ListRoles(ctx context.Context, tenantID uuid.UUID, q listing.Query) ([]*biz.Role, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	query, err := filteredRoles(tx, tenantID, q.Filter)
	if err != nil {
		return nil, err
	}
	query, err = db.ApplyOrder(query, q.OrderBy, roleOrderColumns, roleDefaultOrder, "id")
	if err != nil {
		return nil, err
	}
	var rows []roleModel
	if err := db.ApplyPage(query.Select(roleColumns), q.Page).Find(&rows).Error; err != nil {
		return nil, wrap("列出角色", err)
	}
	return withRoleDetails(tx, tenantID, rows)
}

// CountRoles 实现 biz.RoleRepo。
func (r *RoleRepo) CountRoles(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition,
) (int64, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return 0, err
	}
	query, err := filteredRoles(tx, tenantID, filter)
	if err != nil {
		return 0, err
	}
	var n int64
	if err := query.Count(&n).Error; err != nil {
		return 0, wrap("统计角色", err)
	}
	return n, nil
}

// InsertRole 实现 biz.RoleRepo。
func (r *RoleRepo) InsertRole(ctx context.Context, role *biz.Role) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	var template *string
	if role.TemplateCode != "" {
		template = &role.TemplateCode
	}
	err = tx.Select(roleColumns).Create(&roleModel{
		ID: role.ID, TenantID: role.TenantID, Code: role.Code, DisplayName: role.DisplayName,
		Description: role.Description, TemplateCode: template, DataScope: role.DataScope.String(),
		Revision: role.Revision, CreatedAt: role.CreatedAt, UpdatedAt: role.UpdatedAt, CreatedBy: role.CreatedBy,
		UpdatedBy: role.UpdatedBy,
	}).Error
	if db.IsUniqueViolation(err, constraintRoleCode) {
		return biz.ErrRoleCodeDuplicated.WithMetadata("code", role.Code)
	}
	if err != nil {
		return wrap("创建角色", err)
	}
	stamp := roleStamp{at: role.CreatedAt, by: role.CreatedBy}
	perms := roleSortedSet(role.Permissions, strings.Compare)
	if err := r.insertPermissions(tx, role.TenantID, role.ID, perms, stamp); err != nil {
		return err
	}
	depts := roleSortedSet(role.CustomDepartmentIDs, compareID)
	return r.insertDepartments(tx, role.TenantID, role.ID, depts, stamp)
}

// roleStamp 是子表写入的时间与操作者。
type roleStamp struct {
	at time.Time
	by string
}

// insertPermissions 以一条多值 INSERT 写入角色权限（PG-41）。
func (r *RoleRepo) insertPermissions(tx *gorm.DB, tenantID, roleID uuid.UUID, perms []string, s roleStamp) error {
	if len(perms) == 0 {
		return nil
	}
	rows := make([]rolePermissionModel, len(perms))
	for i, p := range perms {
		rows[i] = rolePermissionModel{
			ID: r.d.ids.New(), TenantID: tenantID, RoleID: roleID, Permission: p,
			CreatedAt: s.at, UpdatedAt: s.at, CreatedBy: s.by, UpdatedBy: s.by,
		}
	}
	res := tx.Select(append(slices.Clone(roleChildColumns), "permission")).Create(&rows)
	return roleCheckInserted("写入角色权限", res, len(rows))
}

// insertDepartments 以一条多值 INSERT 写入角色的自定义部门（PG-41）。
func (r *RoleRepo) insertDepartments(tx *gorm.DB, tenantID, roleID uuid.UUID, depts []uuid.UUID, s roleStamp) error {
	if len(depts) == 0 {
		return nil
	}
	rows := make([]roleDepartmentModel, len(depts))
	for i, d := range depts {
		rows[i] = roleDepartmentModel{
			ID: r.d.ids.New(), TenantID: tenantID, RoleID: roleID, DepartmentID: d,
			CreatedAt: s.at, UpdatedAt: s.at, CreatedBy: s.by, UpdatedBy: s.by,
		}
	}
	res := tx.Select(append(slices.Clone(roleChildColumns), "department_id")).Create(&rows)
	return roleCheckInserted("写入角色自定义部门", res, len(rows))
}

// roleCheckInserted 检查多值 INSERT 的错误与写入行数。
func roleCheckInserted(op string, res *gorm.DB, want int) error {
	if res.Error != nil {
		return wrap(op, res.Error)
	}
	if int(res.RowsAffected) != want {
		return fmt.Errorf("%s：期望 %d 行，实际 %d 行", op, want, res.RowsAffected)
	}
	return nil
}

// UpdateRole 实现 biz.RoleRepo：权限与自定义部门按差集增删，未变化的记录保留原创建信息。
func (r *RoleRepo) UpdateRole(ctx context.Context, tenantID, id uuid.UUID, patch biz.RolePatch) (*biz.Role, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	stamp := roleStamp{at: r.d.now(), by: biz.CreatedBy(ctx)}
	updates := map[string]any{"revision": gorm.Expr("revision + 1"), "updated_at": stamp.at, "updated_by": stamp.by}
	if patch.DisplayName != nil {
		updates["display_name"] = *patch.DisplayName
	}
	if patch.Description != nil {
		updates["description"] = *patch.Description
	}
	if patch.DataScope != nil {
		updates["data_scope"] = patch.DataScope.String()
	}
	var rows []roleModel
	res := tx.Model(&rows).Clauses(returning(roleColumns...)).Where("tenant_id = ? AND id = ?", tenantID, id).
		Updates(updates)
	if res.Error != nil {
		return nil, wrap("更新角色", res.Error)
	}
	if len(rows) == 0 {
		return nil, biz.ErrRoleNotFound.WithMetadata("role", id.String())
	}
	roles, err := withRoleDetails(tx, tenantID, rows)
	if err != nil {
		return nil, err
	}
	role := roles[0]
	if patch.Permissions != nil {
		added, removed := roleDiffSet(role.Permissions, *patch.Permissions, strings.Compare)
		if err := deleteRoleChildren(tx, &rolePermissionModel{}, tenantID, id, "permission", removed,
			"删除角色权限"); err != nil {
			return nil, err
		}
		if err := r.insertPermissions(tx, tenantID, id, added, stamp); err != nil {
			return nil, err
		}
		role.Permissions = roleSortedSet(*patch.Permissions, strings.Compare)
	}
	if patch.CustomDepartmentIDs != nil {
		added, removed := roleDiffSet(role.CustomDepartmentIDs, *patch.CustomDepartmentIDs, compareID)
		if err := deleteRoleChildren(tx, &roleDepartmentModel{}, tenantID, id, "department_id", removed,
			"删除角色自定义部门"); err != nil {
			return nil, err
		}
		if err := r.insertDepartments(tx, tenantID, id, added, stamp); err != nil {
			return nil, err
		}
		role.CustomDepartmentIDs = roleSortedSet(*patch.CustomDepartmentIDs, compareID)
	}
	return role, nil
}

// deleteRoleChildren 删除角色子表（model）中 column 取值在 values 中的记录。
func deleteRoleChildren[T any](tx *gorm.DB, model any, tenantID, roleID uuid.UUID, column string, values []T,
	op string,
) error {
	if len(values) == 0 {
		return nil
	}
	err := tx.Where("tenant_id = ? AND role_id = ? AND "+column+" = ANY(?)", tenantID, roleID, db.Array(values)).
		Delete(model).Error
	return wrap(op, err)
}

// DeleteRole 实现 biz.RoleRepo。
func (r *RoleRepo) DeleteRole(ctx context.Context, tenantID, id uuid.UUID) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	res := tx.Where("tenant_id = ? AND id = ?", tenantID, id).Delete(&roleModel{})
	if res.Error != nil {
		return wrap("删除角色", res.Error)
	}
	if res.RowsAffected == 0 {
		return biz.ErrRoleNotFound.WithMetadata("role", id.String())
	}
	if err := tx.Where("tenant_id = ? AND role_id = ?", tenantID, id).Delete(&rolePermissionModel{}).Error; err != nil {
		return wrap("删除角色权限", err)
	}
	err = tx.Where("tenant_id = ? AND role_id = ?", tenantID, id).Delete(&roleDepartmentModel{}).Error
	return wrap("删除角色自定义部门", err)
}

// compareID 按字节比较 UUID（与 PostgreSQL uuid 的排序一致）。
func compareID(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) }

// roleSortedSet 返回去重后的升序副本；空集合返回 nil（与读取结果一致）。
func roleSortedSet[T any](s []T, cmp func(a, b T) int) []T {
	if len(s) == 0 {
		return nil
	}
	out := slices.Clone(s)
	slices.SortFunc(out, cmp)
	return slices.CompactFunc(out, func(a, b T) bool { return cmp(a, b) == 0 })
}

// roleDiffSet 返回 want 相对 have 新增与移除的元素（均去重、升序）。
func roleDiffSet[T any](have, want []T, cmp func(a, b T) int) (added, removed []T) {
	h, w := roleSortedSet(have, cmp), roleSortedSet(want, cmp)
	i, j := 0, 0
	for i < len(h) || j < len(w) {
		switch {
		case j == len(w) || (i < len(h) && cmp(h[i], w[j]) < 0):
			removed = append(removed, h[i])
			i++
		case i == len(h) || cmp(h[i], w[j]) > 0:
			added = append(added, w[j])
			j++
		default:
			i++
			j++
		}
	}
	return added, removed
}
