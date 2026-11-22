package data

import (
	"context"
	"database/sql"
	"slices"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// roleBindingColumns 是写入 role_binding 的列。
var roleBindingColumns = []string{
	"id", "tenant_id", "subject_type", "subject_id", "role_id", "created_at", "updated_at", "created_by", "updated_by",
}

// roleGranteeDepartmentsSQL 读取绑定了角色的未删除用户、以及绑定了角色的应用的负责人（未删除用户）的部门。
// 两类主体先在子查询中合并为用户 ID 集合，再按 iam_user 主键读取部门；去重、升序，无部门的用户不贡献。
const roleGranteeDepartmentsSQL = `SELECT u.department_id
FROM iam_user u
WHERE u.tenant_id = @tenant AND u.deleted_at IS NULL AND u.department_id IS NOT NULL
  AND u.id IN (
    SELECT b.subject_id FROM role_binding b
    WHERE b.tenant_id = @tenant AND b.role_id = @role AND b.subject_type = 'user'
    UNION
    SELECT a.owner_user_id FROM role_binding b
    JOIN app a ON a.tenant_id = b.tenant_id AND a.id = b.subject_id
    WHERE b.tenant_id = @tenant AND b.role_id = @role AND b.subject_type = 'app')
GROUP BY u.department_id
ORDER BY u.department_id`

// RoleInUse 实现 biz.RoleRepo（idx_role_binding_tenant_id_role_id）。
func (r *RoleRepo) RoleInUse(ctx context.Context, tenantID, roleID uuid.UUID) (bool, error) {
	return existsQuery(ctx, r.d, "判断角色是否被绑定", "SELECT 1 FROM role_binding WHERE tenant_id = ? AND role_id = ?",
		tenantID, roleID)
}

// RoleGranteeDepartments 实现 biz.RoleRepo。
func (r *RoleRepo) RoleGranteeDepartments(ctx context.Context, tenantID, roleID uuid.UUID) ([]uuid.UUID, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var ids []uuid.UUID
	err = tx.Raw(roleGranteeDepartmentsSQL, sql.Named("tenant", tenantID), sql.Named("role", roleID)).Scan(&ids).Error
	if err != nil {
		return nil, wrap("读取角色被授予者的部门", err)
	}
	return ids, nil
}

// subjectBindings 返回主体绑定的查询条件。
func subjectBindings(tx *gorm.DB, tenantID uuid.UUID, subjectType biz.SubjectType, subjectID uuid.UUID) *gorm.DB {
	return tx.Where("tenant_id = ? AND subject_type = ? AND subject_id = ?", tenantID, string(subjectType), subjectID)
}

// SubjectRoles 实现 biz.RoleRepo。
func (r *RoleRepo) SubjectRoles(ctx context.Context, tenantID uuid.UUID, subjectType biz.SubjectType,
	subjectID uuid.UUID,
) ([]*biz.Role, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []roleModel
	err = tx.Select(roleColumns).
		Where(`tenant_id = ? AND id IN (SELECT role_id FROM role_binding
WHERE tenant_id = ? AND subject_type = ? AND subject_id = ?)`, tenantID, tenantID, string(subjectType), subjectID).
		Order(`code COLLATE "C"`).Find(&rows).Error
	if err != nil {
		return nil, wrap("读取主体的角色", err)
	}
	return withRoleDetails(tx, tenantID, rows)
}

// SubjectRoleIDs 实现 biz.RoleRepo：每个主体的角色 ID 按升序排列。
func (r *RoleRepo) SubjectRoleIDs(ctx context.Context, tenantID uuid.UUID, subjectType biz.SubjectType,
	subjectIDs []uuid.UUID,
) (map[uuid.UUID][]uuid.UUID, error) {
	out := make(map[uuid.UUID][]uuid.UUID)
	if len(subjectIDs) == 0 {
		return out, nil
	}
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []roleBindingModel
	err = tx.Select("subject_id", "role_id").
		Where("tenant_id = ? AND subject_type = ? AND subject_id = ANY(?)", tenantID, string(subjectType),
			db.Array(subjectIDs)).
		Order("subject_id, role_id").Find(&rows).Error
	if err != nil {
		return nil, wrap("批量读取主体的角色", err)
	}
	for i := range rows {
		out[rows[i].SubjectID] = append(out[rows[i].SubjectID], rows[i].RoleID)
	}
	return out, nil
}

// insertBindings 以一条多值 INSERT 写入 pairs（主体 ID 与角色 ID 成对，已按需排序，PG-41）。
func (r *RoleRepo) insertBindings(ctx context.Context, tx *gorm.DB, tenantID uuid.UUID, subjectType biz.SubjectType,
	pairs [][2]uuid.UUID,
) error {
	if len(pairs) == 0 {
		return nil
	}
	now, actor := r.d.now(), biz.CreatedBy(ctx)
	rows := make([]roleBindingModel, len(pairs))
	for i, p := range pairs {
		rows[i] = roleBindingModel{
			ID: r.d.ids.New(), TenantID: tenantID, SubjectType: string(subjectType), SubjectID: p[0], RoleID: p[1],
			CreatedAt: now, UpdatedAt: now, CreatedBy: actor, UpdatedBy: actor,
		}
	}
	return roleCheckInserted("写入角色绑定", tx.Select(roleBindingColumns).Create(&rows), len(rows))
}

// InsertSubjectBindings 实现 biz.RoleRepo。
func (r *RoleRepo) InsertSubjectBindings(ctx context.Context, tenantID uuid.UUID, subjectType biz.SubjectType,
	bindings map[uuid.UUID][]uuid.UUID,
) error {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return err
	}
	subjects := make([]uuid.UUID, 0, len(bindings))
	for s := range bindings {
		subjects = append(subjects, s)
	}
	slices.SortFunc(subjects, compareID)
	var pairs [][2]uuid.UUID
	for _, s := range subjects {
		for _, roleID := range roleSortedSet(bindings[s], compareID) {
			pairs = append(pairs, [2]uuid.UUID{s, roleID})
		}
	}
	return r.insertBindings(ctx, tx, tenantID, subjectType, pairs)
}

// ReplaceSubjectRoles 实现 biz.RoleRepo：与现有绑定求差集，只删除移除的、只插入新增的。
func (r *RoleRepo) ReplaceSubjectRoles(ctx context.Context, tenantID uuid.UUID, subjectType biz.SubjectType,
	subjectID uuid.UUID, roleIDs []uuid.UUID,
) (added, removed []uuid.UUID, err error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, nil, err
	}
	var current []uuid.UUID
	err = subjectBindings(tx, tenantID, subjectType, subjectID).Model(&roleBindingModel{}).Pluck("role_id", &current).
		Error
	if err != nil {
		return nil, nil, wrap("读取主体的角色绑定", err)
	}
	added, removed = roleDiffSet(current, roleIDs, compareID)
	if len(removed) > 0 {
		err = subjectBindings(tx, tenantID, subjectType, subjectID).Where("role_id = ANY(?)", db.Array(removed)).
			Delete(&roleBindingModel{}).Error
		if err != nil {
			return nil, nil, wrap("删除角色绑定", err)
		}
	}
	pairs := make([][2]uuid.UUID, len(added))
	for i, roleID := range added {
		pairs[i] = [2]uuid.UUID{subjectID, roleID}
	}
	if err := r.insertBindings(ctx, tx, tenantID, subjectType, pairs); err != nil {
		return nil, nil, err
	}
	return added, removed, nil
}

// DeleteSubjectBindings 实现 biz.RoleRepo。
func (r *RoleRepo) DeleteSubjectBindings(ctx context.Context, tenantID uuid.UUID, subjectType biz.SubjectType,
	subjectID uuid.UUID,
) ([]uuid.UUID, error) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	var rows []roleBindingModel
	err = subjectBindings(tx, tenantID, subjectType, subjectID).Clauses(returning("role_id")).Delete(&rows).Error
	if err != nil {
		return nil, wrap("删除主体的角色绑定", err)
	}
	if len(rows) == 0 {
		return nil, nil
	}
	ids := make([]uuid.UUID, len(rows))
	for i := range rows {
		ids[i] = rows[i].RoleID
	}
	slices.SortFunc(ids, compareID)
	return ids, nil
}
