-- 租户数据密钥（DEKStore，经独立连接池 db_dek，每个方法自开短事务；ListStale 用平台池 + AsPlatform）。

-- name: GetCurrentDEK :one
SELECT tenant_id, version, wrapped, kek_version, created_at
FROM tenant_data_key
WHERE tenant_id = $1
ORDER BY version DESC
LIMIT 1;

-- name: GetDEK :one
SELECT tenant_id, version, wrapped, kek_version, created_at
FROM tenant_data_key
WHERE tenant_id = $1 AND version = $2;

-- name: CreateDEK :exec
INSERT INTO tenant_data_key (id, tenant_id, version, wrapped, kek_version, created_at, updated_at, created_by, updated_by)
VALUES (sqlc.arg(id), sqlc.arg(tenant_id), sqlc.arg(version), sqlc.arg(wrapped), sqlc.arg(kek_version),
        sqlc.arg(now), sqlc.arg(now), sqlc.arg(actor), sqlc.arg(actor));

-- name: UpdateWrappedDEK :execrows
UPDATE tenant_data_key
SET wrapped = $3, kek_version = $4, updated_at = $5, updated_by = $6
WHERE tenant_id = $1 AND version = $2;

-- name: ListStaleDEKs :many
SELECT tenant_id, version, wrapped, kek_version, created_at
FROM tenant_data_key
WHERE kek_version < $1
ORDER BY tenant_id, version
LIMIT $2;
