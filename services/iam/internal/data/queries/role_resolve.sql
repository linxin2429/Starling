-- 角色权限解析（InternalService.ResolveRolePermissions 与本地 RoleProvider）。

-- name: GetRoleIDByCode :one
SELECT id
FROM role
WHERE tenant_id = $1 AND code = $2;

-- name: ListRolePermissions :many
SELECT permission
FROM role_permission
WHERE tenant_id = $1 AND role_id = $2
ORDER BY permission;
