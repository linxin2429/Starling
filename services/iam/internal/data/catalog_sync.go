package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// constraintRoleCode 是角色编码的唯一约束。
const constraintRoleCode = "uk_role_tenant_id_code"

// BuiltinRoleRepo 实现 biz.BuiltinRoleRepo（平台目录同步、创建租户与引导共用）。
type BuiltinRoleRepo struct{ d *Data }

var _ biz.BuiltinRoleRepo = (*BuiltinRoleRepo)(nil)

// NewBuiltinRoleRepo 创建内置角色仓储。
func NewBuiltinRoleRepo(d *Data) *BuiltinRoleRepo { return &BuiltinRoleRepo{d: d} }

// ListBuiltinRoles 实现 biz.BuiltinRoleRepo。
func (r *BuiltinRoleRepo) ListBuiltinRoles(ctx context.Context, tenantID uuid.UUID) ([]biz.BuiltinRole, error) {
	var rows []roleModel
	err := r.d.conn(ctx).Select("id", "code", "template_code", "data_scope").
		Where("tenant_id = ? AND template_code IS NOT NULL", tenantID).Order("code").Find(&rows).Error
	if err != nil {
		return nil, wrap("读取内置角色", err)
	}
	out := make([]biz.BuiltinRole, 0, len(rows))
	for i := range rows {
		row := &rows[i]
		scope, _ := biz.ParseDataScope(row.DataScope)
		out = append(out, biz.BuiltinRole{
			ID: row.ID, Code: row.Code, TemplateCode: deref(row.TemplateCode), DataScope: scope,
		})
	}
	return out, nil
}

// InsertBuiltinRole 实现 biz.BuiltinRoleRepo。
func (r *BuiltinRoleRepo) InsertBuiltinRole(ctx context.Context, tenantID uuid.UUID, nr biz.NewBuiltinRole) error {
	code, now, actor := nr.Code, r.d.now(), biz.CreatedBy(ctx)
	err := r.d.conn(ctx).Select("id", "tenant_id", "code", "display_name", "description", "template_code",
		"data_scope", "created_at", "updated_at", "created_by", "updated_by").
		Create(&roleModel{
			ID: nr.ID, TenantID: tenantID, Code: nr.Code, DisplayName: nr.DisplayName, Description: nr.Description,
			TemplateCode: &code, DataScope: nr.DataScope.String(), CreatedAt: now, UpdatedAt: now,
			CreatedBy: actor, UpdatedBy: actor,
		}).Error
	if db.IsUniqueViolation(err, constraintRoleCode) {
		return biz.ErrRoleCodeDuplicated.WithMetadata("code", nr.Code)
	}
	return wrap("创建内置角色", err)
}

// UpdateBuiltinRole 实现 biz.BuiltinRoleRepo。
func (r *BuiltinRoleRepo) UpdateBuiltinRole(ctx context.Context, tenantID, roleID uuid.UUID, displayName,
	description string, scope biz.DataScope,
) error {
	err := r.d.conn(ctx).Model(&roleModel{}).Where("tenant_id = ? AND id = ?", tenantID, roleID).
		Updates(map[string]any{
			"display_name": displayName, "description": description, "data_scope": scope.String(),
			"revision": gorm.Expr("revision + 1"), "updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
		}).Error
	return wrap("更新内置角色", err)
}

// ReplaceRolePermissions 实现 biz.BuiltinRoleRepo：删除后一条多值 INSERT 批量写入
// （COPY FROM 不支持启用了 RLS 的表）。
func (r *BuiltinRoleRepo) ReplaceRolePermissions(ctx context.Context, tenantID, roleID uuid.UUID,
	perms []string,
) error {
	err := r.d.conn(ctx).Where("tenant_id = ? AND role_id = ?", tenantID, roleID).Delete(&rolePermissionModel{}).Error
	if err != nil {
		return wrap("删除角色权限", err)
	}
	if len(perms) == 0 {
		return nil
	}
	now, actor := r.d.now(), biz.CreatedBy(ctx)
	rows := make([]rolePermissionModel, len(perms))
	for i, p := range perms {
		rows[i] = rolePermissionModel{
			ID: r.d.ids.New(), TenantID: tenantID, RoleID: roleID, Permission: p,
			CreatedAt: now, UpdatedAt: now, CreatedBy: actor, UpdatedBy: actor,
		}
	}
	res := r.d.conn(ctx).Select("id", "tenant_id", "role_id", "permission", "created_at", "updated_at",
		"created_by", "updated_by").Create(&rows)
	if res.Error != nil {
		return wrap("写入角色权限", res.Error)
	}
	if int(res.RowsAffected) != len(perms) {
		return fmt.Errorf("写入角色权限：期望 %d 行，实际 %d 行", len(perms), res.RowsAffected)
	}
	return nil
}

// SetCatalogVersion 实现 biz.BuiltinRoleRepo。
func (r *BuiltinRoleRepo) SetCatalogVersion(ctx context.Context, tenantID uuid.UUID, version int) error {
	err := r.d.conn(ctx).Model(&tenantSettingModel{}).Where("tenant_id = ?", tenantID).
		Updates(map[string]any{
			"catalog_version": toInt32(version), "updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
		}).Error
	return wrap("记录目录版本", err)
}

// deref 返回指针指向的值，nil 时返回零值。
func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}
