-- 按负责人联动应用（T1 共享写端口：负责人被禁用 / 删除时禁用其应用，部门变化时通知 AK 缓存失效）。

-- name: DisableAppsByOwner :many
UPDATE app
SET state = 'disabled', revision = revision + 1, updated_at = $3, updated_by = $4
WHERE tenant_id = $1 AND owner_user_id = $2 AND state = 'active'
RETURNING id, display_name;

-- name: ListAppsByOwner :many
SELECT id, display_name
FROM app
WHERE tenant_id = $1 AND owner_user_id = $2
ORDER BY id;

-- name: ListAccessKeyIDsByApps :many
SELECT app_id, access_key_id
FROM app_access_key
WHERE tenant_id = $1 AND app_id = ANY(sqlc.arg(app_ids)::uuid[])
ORDER BY app_id, access_key_id;
