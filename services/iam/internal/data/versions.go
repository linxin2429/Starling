package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/sqlcgen"
)

// VersionRepo 实现 biz.VersionRepo 与 biz.RolePermissionReader。
type VersionRepo struct{ d *Data }

var (
	_ biz.VersionRepo          = (*VersionRepo)(nil)
	_ biz.RolePermissionReader = (*VersionRepo)(nil)
)

// NewVersionRepo 创建版本仓储。
func NewVersionRepo(d *Data) *VersionRepo { return &VersionRepo{d: d} }

func settingFrom(tenantID uuid.UUID, perm, org int64, catalog int32) *biz.TenantSetting {
	return &biz.TenantSetting{TenantID: tenantID, PermVersion: perm, OrgTreeVersion: org, CatalogVersion: int(catalog)}
}

// LockTenantSetting 实现 biz.VersionRepo。
func (r *VersionRepo) LockTenantSetting(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	row, err := r.d.q.LockTenantSetting(ctx, tenantID)
	if isNoRows(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	if err != nil {
		return nil, wrap("锁定租户设置", err)
	}
	return settingFrom(row.TenantID, row.PermVersion, row.OrgTreeVersion, row.CatalogVersion), nil
}

// GetTenantSetting 实现 biz.VersionRepo。
func (r *VersionRepo) GetTenantSetting(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	row, err := r.d.q.GetTenantSetting(ctx, tenantID)
	if isNoRows(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	if err != nil {
		return nil, wrap("读取租户设置", err)
	}
	return settingFrom(row.TenantID, row.PermVersion, row.OrgTreeVersion, row.CatalogVersion), nil
}

// BumpPermVersion 实现 biz.VersionRepo。
func (r *VersionRepo) BumpPermVersion(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	row, err := r.d.q.BumpPermVersion(ctx, sqlcgen.BumpPermVersionParams{
		TenantID: tenantID, UpdatedAt: r.d.now(), UpdatedBy: biz.CreatedBy(ctx),
	})
	if isNoRows(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	if err != nil {
		return nil, wrap("递增权限版本", err)
	}
	return settingFrom(row.TenantID, row.PermVersion, row.OrgTreeVersion, row.CatalogVersion), nil
}

// BumpOrgTreeVersion 实现 biz.VersionRepo。
func (r *VersionRepo) BumpOrgTreeVersion(ctx context.Context, tenantID uuid.UUID) (*biz.TenantSetting, error) {
	row, err := r.d.q.BumpOrgTreeVersion(ctx, sqlcgen.BumpOrgTreeVersionParams{
		TenantID: tenantID, UpdatedAt: r.d.now(), UpdatedBy: biz.CreatedBy(ctx),
	})
	if isNoRows(err) {
		return nil, biz.ErrTenantNotFound.WithMetadata("tenant_id", tenantID.String())
	}
	if err != nil {
		return nil, wrap("递增部门树版本", err)
	}
	return settingFrom(row.TenantID, row.PermVersion, row.OrgTreeVersion, row.CatalogVersion), nil
}

// BumpUserAuthzVersion 实现 biz.VersionRepo。
func (r *VersionRepo) BumpUserAuthzVersion(ctx context.Context, tenantID, userID uuid.UUID) (int64, error) {
	v, err := r.d.q.BumpUserAuthzVersion(ctx, sqlcgen.BumpUserAuthzVersionParams{
		TenantID: tenantID, ID: userID, UpdatedAt: r.d.now(), UpdatedBy: biz.CreatedBy(ctx),
	})
	if isNoRows(err) {
		return 0, biz.ErrUserNotFound.WithMetadata("user_id", userID.String())
	}
	if err != nil {
		return 0, wrap("递增用户授权版本", err)
	}
	return v, nil
}

// RolePermissionsByCode 实现 biz.RolePermissionReader。
func (r *VersionRepo) RolePermissionsByCode(ctx context.Context, tenantID uuid.UUID, code string) ([]string, error) {
	roleID, err := r.d.q.GetRoleIDByCode(ctx, sqlcgen.GetRoleIDByCodeParams{TenantID: tenantID, Code: code})
	if isNoRows(err) {
		return nil, biz.ErrRoleNotFound.WithMetadata("role", code)
	}
	if err != nil {
		return nil, wrap("读取角色", err)
	}
	perms, err := r.d.q.ListRolePermissions(ctx, sqlcgen.ListRolePermissionsParams{TenantID: tenantID, RoleID: roleID})
	if err != nil {
		return nil, wrap("读取角色权限", err)
	}
	return perms, nil
}
