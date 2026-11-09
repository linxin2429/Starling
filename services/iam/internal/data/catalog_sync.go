package data

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/sqlcgen"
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
	rows, err := r.d.q.ListBuiltinRoles(ctx, tenantID)
	if err != nil {
		return nil, wrap("读取内置角色", err)
	}
	out := make([]biz.BuiltinRole, 0, len(rows))
	for _, row := range rows {
		scope, _ := biz.ParseDataScope(row.DataScope)
		out = append(out, biz.BuiltinRole{
			ID: row.ID, Code: row.Code, TemplateCode: deref(row.TemplateCode), DataScope: scope,
		})
	}
	return out, nil
}

// InsertBuiltinRole 实现 biz.BuiltinRoleRepo。
func (r *BuiltinRoleRepo) InsertBuiltinRole(ctx context.Context, tenantID uuid.UUID, nr biz.NewBuiltinRole) error {
	code := nr.Code
	err := r.d.q.InsertRole(ctx, sqlcgen.InsertRoleParams{
		ID: nr.ID, TenantID: tenantID, Code: nr.Code, DisplayName: nr.DisplayName, Description: nr.Description,
		TemplateCode: &code, DataScope: nr.DataScope.String(), Now: r.d.now(), Actor: biz.CreatedBy(ctx),
	})
	if db.IsUniqueViolation(err, constraintRoleCode) {
		return biz.ErrRoleCodeDuplicated.WithMetadata("code", nr.Code)
	}
	return wrap("创建内置角色", err)
}

// UpdateBuiltinRole 实现 biz.BuiltinRoleRepo。
func (r *BuiltinRoleRepo) UpdateBuiltinRole(ctx context.Context, tenantID, roleID uuid.UUID, displayName,
	description string, scope biz.DataScope,
) error {
	return wrap("更新内置角色", r.d.q.UpdateBuiltinRole(ctx, sqlcgen.UpdateBuiltinRoleParams{
		TenantID: tenantID, ID: roleID, DisplayName: displayName, Description: description,
		DataScope: scope.String(), UpdatedAt: r.d.now(), UpdatedBy: biz.CreatedBy(ctx),
	}))
}

// ReplaceRolePermissions 实现 biz.BuiltinRoleRepo：删除后一条语句批量写入。
func (r *BuiltinRoleRepo) ReplaceRolePermissions(ctx context.Context, tenantID, roleID uuid.UUID,
	perms []string,
) error {
	err := r.d.q.DeleteRolePermissions(ctx, sqlcgen.DeleteRolePermissionsParams{TenantID: tenantID, RoleID: roleID})
	if err != nil {
		return wrap("删除角色权限", err)
	}
	if len(perms) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(perms))
	for i := range perms {
		ids[i] = r.d.ids.New()
	}
	n, err := r.d.q.InsertRolePermissions(ctx, sqlcgen.InsertRolePermissionsParams{
		TenantID: tenantID, RoleID: roleID, Now: r.d.now(), Actor: biz.CreatedBy(ctx), Ids: ids, Permissions: perms,
	})
	if err != nil {
		return wrap("写入角色权限", err)
	}
	if int(n) != len(perms) {
		return fmt.Errorf("写入角色权限：期望 %d 行，实际 %d 行", len(perms), n)
	}
	return nil
}

// SetCatalogVersion 实现 biz.BuiltinRoleRepo。
func (r *BuiltinRoleRepo) SetCatalogVersion(ctx context.Context, tenantID uuid.UUID, version int) error {
	return wrap("记录目录版本", r.d.q.SetCatalogVersion(ctx, sqlcgen.SetCatalogVersionParams{
		TenantID: tenantID, CatalogVersion: toInt32(version), UpdatedAt: r.d.now(), UpdatedBy: biz.CreatedBy(ctx),
	}))
}

// deref 返回指针指向的值，nil 时返回零值。
func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}
