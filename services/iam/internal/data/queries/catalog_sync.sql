-- 平台目录同步：内置角色的补建与权限重写（leader catalog.iam，设计第 5.3 节）。

-- name: ListBuiltinRoles :many
SELECT id, code, template_code, data_scope
FROM role
WHERE tenant_id = $1 AND template_code IS NOT NULL
ORDER BY code;

-- name: InsertRole :exec
INSERT INTO role (id, tenant_id, code, display_name, description, template_code, data_scope,
                  created_at, updated_at, created_by, updated_by)
VALUES (sqlc.arg(id), sqlc.arg(tenant_id), sqlc.arg(code), sqlc.arg(display_name), sqlc.arg(description),
        sqlc.narg(template_code), sqlc.arg(data_scope), sqlc.arg(now), sqlc.arg(now), sqlc.arg(actor), sqlc.arg(actor));

-- name: UpdateBuiltinRole :exec
UPDATE role
SET display_name = $3, description = $4, data_scope = $5, revision = revision + 1, updated_at = $6, updated_by = $7
WHERE tenant_id = $1 AND id = $2;

-- name: DeleteRolePermissions :exec
DELETE FROM role_permission
WHERE tenant_id = $1 AND role_id = $2;

-- name: InsertRolePermissions :execrows
-- 多值写入（COPY FROM 不支持启用了 RLS 的表）；ids 与 permissions 按下标一一对应。
INSERT INTO role_permission (id, tenant_id, role_id, permission, created_at, updated_at, created_by, updated_by)
SELECT unnest(sqlc.arg(ids)::uuid[]), sqlc.arg(tenant_id), sqlc.arg(role_id), unnest(sqlc.arg(permissions)::text[]),
       sqlc.arg(now), sqlc.arg(now), sqlc.arg(actor), sqlc.arg(actor);
