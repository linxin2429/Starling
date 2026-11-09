-- tenant 表的只读查询（平台级表，无 RLS；T1 共享端口 TenantReader）。

-- name: GetTenantByID :one
SELECT id, code, display_name, state, plan_code, storage_tier, feature_overrides, is_platform, disabled_at,
       sessions_not_before, revision, created_at, updated_at
FROM tenant
WHERE id = $1;

-- name: GetTenantByCode :one
SELECT id, code, display_name, state, plan_code, storage_tier, feature_overrides, is_platform, disabled_at,
       sessions_not_before, revision, created_at, updated_at
FROM tenant
WHERE code = $1;

-- name: ListTenantIDs :many
SELECT id
FROM tenant
WHERE id > $1
ORDER BY id
LIMIT $2;
