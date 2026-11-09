-- iam：开放平台应用与访问密钥（设计文档第 8.2 节）。
-- +goose Up
CREATE TABLE app (
    id               uuid        NOT NULL,
    tenant_id        uuid        NOT NULL,
    display_name     text        NOT NULL,
    description      text        NOT NULL DEFAULT '',
    state            text        NOT NULL DEFAULT 'active',
    scopes           text[]      NOT NULL DEFAULT '{}',
    ip_allowlist     cidr[]      NOT NULL DEFAULT '{}',
    rate_limit_rps   integer,
    rate_limit_burst integer,
    owner_user_id    uuid        NOT NULL,
    revision         bigint      NOT NULL DEFAULT 1,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    created_by       text        NOT NULL,
    updated_by       text        NOT NULL,
    CONSTRAINT pk_app PRIMARY KEY (id),
    CONSTRAINT ck_app_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_app_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_app_state CHECK (state IN ('active', 'disabled')),
    CONSTRAINT ck_app_scopes CHECK (cardinality(scopes) <= 200),
    CONSTRAINT ck_app_ip_allowlist CHECK (cardinality(ip_allowlist) <= 50),
    CONSTRAINT ck_app_rate_limit CHECK (
        (rate_limit_rps IS NULL OR rate_limit_rps > 0) AND (rate_limit_burst IS NULL OR rate_limit_burst > 0))
);

CREATE UNIQUE INDEX uk_app_tenant_id_display_name ON app (tenant_id, display_name);
CREATE INDEX idx_app_tenant_id_owner_user_id ON app (tenant_id, owner_user_id);

COMMENT ON TABLE app IS '开放平台应用（租户级，启用 RLS）：AK/SK 调用主体；应用主体 ID 为应用 UUID';
COMMENT ON COLUMN app.id IS '应用 ID（UUIDv7），即应用主体 ID 与 created_by 中的 app:<id>';
COMMENT ON COLUMN app.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN app.display_name IS '显示名，1 到 64 个字符，租户内唯一';
COMMENT ON COLUMN app.description IS '描述，空串表示未设置';
COMMENT ON COLUMN app.state IS '状态：active 正常、disabled 已禁用（负责人被禁用或删除时自动禁用）';
COMMENT ON COLUMN app.scopes IS '权限范围（主体 Scopes，≤ 200）；空数组表示不收窄（等价于 *）';
COMMENT ON COLUMN app.ip_allowlist IS '调用来源 IP 白名单（≤ 50）；空数组表示不限制';
COMMENT ON COLUMN app.rate_limit_rps IS '每秒请求数上限；为空表示使用 apigw 默认值';
COMMENT ON COLUMN app.rate_limit_burst IS '突发上限；为空表示与 rate_limit_rps 相同';
COMMENT ON COLUMN app.owner_user_id IS '负责人用户 ID（逻辑引用 iam_user.id，可移交）；部门类数据范围按负责人所在部门计算';
COMMENT ON COLUMN app.revision IS '乐观锁版本号，每次更新加 1，API etag 由其生成';
COMMENT ON COLUMN app.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN app.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN app.created_by IS '创建主体';
COMMENT ON COLUMN app.updated_by IS '最后更新主体';

ALTER TABLE app ENABLE ROW LEVEL SECURITY;
ALTER TABLE app FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_app_tenant ON app
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE app_access_key (
    id            uuid        NOT NULL,
    tenant_id     uuid        NOT NULL,
    app_id        uuid        NOT NULL,
    access_key_id text        NOT NULL,
    secret_cipher bytea       NOT NULL,
    key_version   integer     NOT NULL,
    expire_at     timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    created_by    text        NOT NULL,
    updated_by    text        NOT NULL,
    CONSTRAINT pk_app_access_key PRIMARY KEY (id),
    CONSTRAINT ck_app_access_key_access_key_id CHECK (access_key_id ~ '^[A-Za-z0-9_.-]{1,128}$')
);

CREATE UNIQUE INDEX uk_app_access_key_access_key_id ON app_access_key (access_key_id);
CREATE INDEX idx_app_access_key_tenant_id_app_id ON app_access_key (tenant_id, app_id);

COMMENT ON TABLE app_access_key IS '应用访问密钥（租户级，启用 RLS）：AK 自带租户路由（ak1-<租户>-…），SK 信封加密存储；每应用 ≤ 2 个有效密钥';
COMMENT ON COLUMN app_access_key.id IS '密钥记录 ID（UUIDv7），即 accessKeys/{access_key} 资源 ID';
COMMENT ON COLUMN app_access_key.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN app_access_key.app_id IS '应用 ID（逻辑引用 app.id）';
COMMENT ON COLUMN app_access_key.access_key_id IS 'AK 字符串（全平台唯一，带租户路由信息）';
COMMENT ON COLUMN app_access_key.secret_cipher IS 'SK 密文（pkg/crypto 信封加密，AAD 绑定租户、表、列与行 ID）';
COMMENT ON COLUMN app_access_key.key_version IS '加密 secret_cipher 所用的 DEK 版本';
COMMENT ON COLUMN app_access_key.expire_at IS '过期时间（轮换宽限或创建时设定）；为空表示长期有效，过期 30 天后清理';
COMMENT ON COLUMN app_access_key.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN app_access_key.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN app_access_key.created_by IS '创建主体';
COMMENT ON COLUMN app_access_key.updated_by IS '最后更新主体';

ALTER TABLE app_access_key ENABLE ROW LEVEL SECURITY;
ALTER TABLE app_access_key FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_app_access_key_tenant ON app_access_key
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS app_access_key;
DROP TABLE IF EXISTS app;
