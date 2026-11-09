-- iam：登录会话（refresh 令牌族，ADR-0026，设计文档第 8.2 节）。
-- +goose Up
CREATE TABLE session (
    id                 uuid        NOT NULL,
    tenant_id          uuid        NOT NULL,
    user_id            uuid        NOT NULL,
    state              text        NOT NULL DEFAULT 'active',
    auth_methods       text[]      NOT NULL DEFAULT '{}',
    client_ip          inet,
    user_agent         text        NOT NULL DEFAULT '',
    refresh_salt       bytea       NOT NULL,
    refresh_generation bigint      NOT NULL DEFAULT 1,
    refreshed_at       timestamptz NOT NULL,
    idle_expire_at     timestamptz NOT NULL,
    absolute_expire_at timestamptz NOT NULL,
    revoked_at         timestamptz,
    revoke_reason      text,
    revision           bigint      NOT NULL DEFAULT 1,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    created_by         text        NOT NULL,
    updated_by         text        NOT NULL,
    CONSTRAINT pk_session PRIMARY KEY (id),
    CONSTRAINT ck_session_state CHECK (state IN ('active', 'revoked', 'expired')),
    CONSTRAINT ck_session_user_agent CHECK (char_length(user_agent) <= 256),
    CONSTRAINT ck_session_refresh_salt CHECK (octet_length(refresh_salt) = 32),
    CONSTRAINT ck_session_refresh_generation CHECK (refresh_generation >= 1),
    CONSTRAINT ck_session_revoke_reason CHECK (revoke_reason IS NULL OR char_length(revoke_reason) <= 64)
);

CREATE INDEX idx_session_tenant_id_user_id_state ON session (tenant_id, user_id, state);
CREATE INDEX idx_session_tenant_id_absolute_expire_at ON session (tenant_id, absolute_expire_at);

COMMENT ON TABLE session IS '登录会话（租户级，启用 RLS）：一个会话即一个 refresh 令牌族，服务端只存代数与盐，不存可直接使用的 refresh token（SEC-41）';
COMMENT ON COLUMN session.id IS '会话 ID（UUIDv7），即令牌声明 sid';
COMMENT ON COLUMN session.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN session.user_id IS '用户 ID（逻辑引用 iam_user.id）';
COMMENT ON COLUMN session.state IS '状态：active 有效、revoked 已吊销、expired 已过期（过期在读取时判定，清理任务落库）';
COMMENT ON COLUMN session.auth_methods IS '认证方式（令牌 amr），P1 为 pwd';
COMMENT ON COLUMN session.client_ip IS '登录时的客户端 IP（由 apigw 还原）；为空表示来源不可信或未知';
COMMENT ON COLUMN session.user_agent IS '登录时的 User-Agent（≤ 256 字符），空串表示未知';
COMMENT ON COLUMN session.refresh_salt IS 'refresh MAC 的随机盐（32 字节）；refresh token = 代数 + HMAC(租户, 会话, 代数, 盐)';
COMMENT ON COLUMN session.refresh_generation IS '当前 refresh 代数，每次刷新加 1；旧代数被使用即吊销整个会话（宽限期内幂等重发）';
COMMENT ON COLUMN session.refreshed_at IS '最近一次登录或刷新的时间，判定并发刷新宽限期';
COMMENT ON COLUMN session.idle_expire_at IS '空闲过期时间：超过该时间未刷新则会话过期';
COMMENT ON COLUMN session.absolute_expire_at IS '绝对过期时间：自登录起的最长存活时间';
COMMENT ON COLUMN session.revoked_at IS '吊销时间；为空表示未吊销';
COMMENT ON COLUMN session.revoke_reason IS '吊销原因（logout、force_logout、password_changed、user_disabled、user_deleted、refresh_token_reused、session_limit、tenant_disabled）；为空表示未吊销';
COMMENT ON COLUMN session.revision IS '乐观锁版本号，状态变化时加 1';
COMMENT ON COLUMN session.created_at IS '创建时间（UTC），即登录时间';
COMMENT ON COLUMN session.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN session.created_by IS '创建主体（被认证的用户 user:<id>）';
COMMENT ON COLUMN session.updated_by IS '最后更新主体';

ALTER TABLE session ENABLE ROW LEVEL SECURITY;
ALTER TABLE session FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_session_tenant ON session
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS session;
