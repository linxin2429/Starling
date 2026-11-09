-- 会话吊销（T1 共享写端口；UPDATE … RETURNING 得到被吊销的会话，用于 token.revoked）。

-- name: RevokeUserSessions :many
UPDATE session
SET state = 'revoked', revoked_at = sqlc.arg(now)::timestamptz, revoke_reason = sqlc.arg(reason)::text,
    revision = revision + 1, updated_at = sqlc.arg(now)::timestamptz, updated_by = sqlc.arg(updated_by)
WHERE tenant_id = sqlc.arg(tenant_id) AND user_id = sqlc.arg(user_id) AND state = 'active'
  AND id <> sqlc.arg(except_id)
RETURNING id;

-- name: RevokeSessions :many
UPDATE session
SET state = 'revoked', revoked_at = sqlc.arg(now)::timestamptz, revoke_reason = sqlc.arg(reason)::text,
    revision = revision + 1, updated_at = sqlc.arg(now)::timestamptz, updated_by = sqlc.arg(updated_by)
WHERE tenant_id = sqlc.arg(tenant_id) AND user_id = sqlc.arg(user_id) AND state = 'active'
  AND id = ANY(sqlc.arg(ids)::uuid[])
RETURNING id;
