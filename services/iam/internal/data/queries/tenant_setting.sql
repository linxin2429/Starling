-- tenant_setting 的版本与安全策略读取、三类版本递增（T1 共享端口）。

-- name: LockTenantSetting :one
SELECT tenant_id, perm_version, org_tree_version, catalog_version
FROM tenant_setting
WHERE tenant_id = $1
FOR UPDATE;

-- name: GetTenantSetting :one
SELECT tenant_id, perm_version, org_tree_version, catalog_version
FROM tenant_setting
WHERE tenant_id = $1;

-- name: BumpPermVersion :one
UPDATE tenant_setting
SET perm_version = perm_version + 1, updated_at = $2, updated_by = $3
WHERE tenant_id = $1
RETURNING tenant_id, perm_version, org_tree_version, catalog_version;

-- name: BumpOrgTreeVersion :one
UPDATE tenant_setting
SET org_tree_version = org_tree_version + 1, updated_at = $2, updated_by = $3
WHERE tenant_id = $1
RETURNING tenant_id, perm_version, org_tree_version, catalog_version;

-- name: SetCatalogVersion :exec
UPDATE tenant_setting
SET catalog_version = $2, updated_at = $3, updated_by = $4
WHERE tenant_id = $1;

-- name: GetSecurityPolicy :one
SELECT security_policy, revision, updated_at
FROM tenant_setting
WHERE tenant_id = $1;

-- name: BumpUserAuthzVersion :one
UPDATE iam_user
SET authz_version = authz_version + 1, updated_at = $3, updated_by = $4
WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL
RETURNING authz_version;
