package biz

import (
	"context"

	"github.com/google/uuid"
)

// RolePermissionReader 按角色编码读取权限（data 实现，必须在租户事务内调用）。
type RolePermissionReader interface {
	// RolePermissionsByCode 返回角色的权限模式；角色不存在时返回 ErrRoleNotFound。
	RolePermissionsByCode(ctx context.Context, tenantID uuid.UUID, code string) ([]string, error)
}

// RoleResolver 实现 InternalService.ResolveRolePermissions 与 iam 自身的本地 RoleProvider（API-122）。
type RoleResolver struct {
	tx       Transactor
	roles    RolePermissionReader
	versions VersionRepo
}

// NewRoleResolver 创建角色权限解析。
func NewRoleResolver(tx Transactor, roles RolePermissionReader, versions VersionRepo) *RoleResolver {
	return &RoleResolver{tx: tx, roles: roles, versions: versions}
}

// Resolve 在同一只读快照（REPEATABLE READ）中读取角色的权限与租户当前权限版本，
// 不会出现「旧权限 + 新版本」（设计第 5.3 节）。角色不存在返回 ErrRoleNotFound。
func (r *RoleResolver) Resolve(ctx context.Context, tenantID uuid.UUID, roleCode string) ([]string, int64, error) {
	var (
		perms   []string
		version int64
	)
	err := r.tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		s, err := r.versions.GetTenantSetting(ctx, tenantID)
		if err != nil {
			return err
		}
		perms, err = r.roles.RolePermissionsByCode(ctx, tenantID, roleCode)
		if err != nil {
			return err
		}
		version = s.PermVersion
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return perms, version, nil
}
