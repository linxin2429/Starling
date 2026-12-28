package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// VersionRepo 实现 biz.VersionRepo 与 biz.RolePermissionReader。
type VersionRepo struct{ d *Data }

var (
	_ biz.VersionRepo          = (*VersionRepo)(nil)
	_ biz.RolePermissionReader = (*VersionRepo)(nil)
)

// NewVersionRepo 创建版本仓储。
func NewVersionRepo(d *Data) *VersionRepo { return &VersionRepo{d: d} }

func settingFrom(row *tenantSettingModel) *biz.TenantSetting {
	return &biz.TenantSetting{
		TenantID: row.TenantID, PermVersion: row.PermVersion, OrgTreeVersion: row.OrgTreeVersion,
		CatalogVersion: int(row.CatalogVersion), GrantEpoch: row.GrantEpoch,
	}
}

// getSetting 读取租户的三类版本；lock 为 true 时加 FOR UPDATE（同一租户的版本变更串行化）。op 为错误说明。
func (r *VersionRepo) getSetting(ctx context.Context, tenantID uuid.UUID, lock bool, op string,
) (*biz.TenantSetting, error) {
	q := r.d.conn(ctx).Select(versionColumns).Where("tenant_id = ?", tenantID)
	if lock {
		q = q.Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate})
	}
	var row tenantSettingModel
	err := q.Take(&row).Error
	if isNotFound(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	if err != nil {
		return nil, wrap(op, err)
	}
	return settingFrom(&row), nil
}

// bump 把 tenant_setting 的 column 加 1 并返回递增后的版本。op 为错误说明。
func (r *VersionRepo) bump(ctx context.Context, tenantID uuid.UUID, column, op string) (*biz.TenantSetting, error) {
	var row tenantSettingModel
	res := r.d.conn(ctx).Model(&row).Clauses(returning(versionColumns...)).Where("tenant_id = ?", tenantID).
		Updates(map[string]any{
			column: gorm.Expr(column + " + 1"), "updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
		})
	if res.Error != nil {
		return nil, wrap(op, res.Error)
	}
	if res.RowsAffected == 0 {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	return settingFrom(&row), nil
}

// LockTenantSetting 实现 biz.VersionRepo。
func (r *VersionRepo) LockTenantSetting(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	return r.getSetting(ctx, tenantID, true, "锁定租户设置")
}

// GetTenantSetting 实现 biz.VersionRepo。
func (r *VersionRepo) GetTenantSetting(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	return r.getSetting(ctx, tenantID, false, "读取租户设置")
}

// BumpPermVersion 实现 biz.VersionRepo。
func (r *VersionRepo) BumpPermVersion(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	return r.bump(ctx, tenantID, "perm_version", "递增权限版本")
}

// BumpOrgTreeVersion 实现 biz.VersionRepo。
func (r *VersionRepo) BumpOrgTreeVersion(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	return r.bump(ctx, tenantID, "org_tree_version", "递增部门树版本")
}

// BumpUserAuthzVersion 实现 biz.VersionRepo。
func (r *VersionRepo) BumpUserAuthzVersion(ctx context.Context, tenantID, userID uuid.UUID) (int64, error) {
	var row userAuthzRef
	res := r.d.conn(ctx).Model(&row).Clauses(returning("authz_version")).
		Where("tenant_id = ? AND id = ? AND deleted_at IS NULL", tenantID, userID).
		Updates(map[string]any{
			"authz_version": gorm.Expr("authz_version + 1"), "updated_at": r.d.now(), "updated_by": biz.CreatedBy(ctx),
		})
	if res.Error != nil {
		return 0, wrap("递增用户授权版本", res.Error)
	}
	if res.RowsAffected == 0 {
		return 0, biz.ErrUserNotFound.WithMetadata("user_id", userID.String())
	}
	return row.AuthzVersion, nil
}

// RolePermissionsByCode 实现 biz.RolePermissionReader。
func (r *VersionRepo) RolePermissionsByCode(ctx context.Context, tenantID uuid.UUID, code string) ([]string, error) {
	var role roleModel
	err := r.d.conn(ctx).Select("id").Where("tenant_id = ? AND code = ?", tenantID, code).Take(&role).Error
	if isNotFound(err) {
		return nil, biz.ErrRoleNotFound.WithMetadata("role", code)
	}
	if err != nil {
		return nil, wrap("读取角色", err)
	}
	var perms []string
	err = r.d.conn(ctx).Model(&rolePermissionModel{}).Where("tenant_id = ? AND role_id = ?", tenantID, role.ID).
		Order("permission").Pluck("permission", &perms).Error
	if err != nil {
		return nil, wrap("读取角色权限", err)
	}
	return perms, nil
}
