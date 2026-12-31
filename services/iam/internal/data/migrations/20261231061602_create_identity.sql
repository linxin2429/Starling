-- +goose Up
CREATE TABLE user_mfa (
    id                   uuid        NOT NULL,
    tenant_id            uuid        NOT NULL,
    user_id              uuid        NOT NULL,
    secret_cipher        bytea       NOT NULL,
    -- DEK 版本沿用 tenant_data_key.version。
    -- squawk-ignore prefer-bigint-over-int
    key_version          integer     NOT NULL,
    last_used_step       bigint      NOT NULL,
    recovery_code_hashes bytea[]     NOT NULL,
    -- 登录策略的失败次数为 32 位，20 次后停止接受 TOTP。
    -- squawk-ignore prefer-bigint-over-int
    failed_count         integer     NOT NULL DEFAULT 0,
    confirmed_at         timestamptz NOT NULL,
    revision             bigint      NOT NULL DEFAULT 1,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    created_by           text        NOT NULL,
    updated_by           text        NOT NULL,
    CONSTRAINT pk_user_mfa PRIMARY KEY (id),
    CONSTRAINT ck_user_mfa_key_version CHECK (key_version >= 1),
    CONSTRAINT ck_user_mfa_recovery_code_hashes CHECK (cardinality(recovery_code_hashes) <= 10),
    CONSTRAINT ck_user_mfa_failed_count CHECK (failed_count >= 0),
    CONSTRAINT ck_user_mfa_revision CHECK (revision >= 1)
);
CREATE UNIQUE INDEX uk_user_mfa_tenant_id_user_id ON user_mfa (tenant_id, user_id);
COMMENT ON TABLE user_mfa IS '用户已确认的多因素认证绑定，每个用户最多一个';
COMMENT ON COLUMN user_mfa.id IS '绑定 ID（UUIDv7）';
COMMENT ON COLUMN user_mfa.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN user_mfa.user_id IS '绑定的用户 ID';
COMMENT ON COLUMN user_mfa.secret_cipher IS '信封加密后的 TOTP 密钥';
COMMENT ON COLUMN user_mfa.key_version IS '加密所用的租户 DEK 版本，从 1 起';
COMMENT ON COLUMN user_mfa.last_used_step IS '最后一次通过校验的 TOTP 时间步，拒绝同一步重放';
COMMENT ON COLUMN user_mfa.recovery_code_hashes IS '剩余的一次性恢复码摘要，最多 10 个';
COMMENT ON COLUMN user_mfa.failed_count IS '连续验证失败次数，验证成功后清零';
COMMENT ON COLUMN user_mfa.confirmed_at IS '确认绑定时间';
COMMENT ON COLUMN user_mfa.revision IS '绑定版本，供挑战复核';
COMMENT ON COLUMN user_mfa.created_at IS '创建时间';
COMMENT ON COLUMN user_mfa.updated_at IS '最后更新时间';
COMMENT ON COLUMN user_mfa.created_by IS '创建主体';
COMMENT ON COLUMN user_mfa.updated_by IS '最后更新主体';
ALTER TABLE user_mfa ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_mfa FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_user_mfa_tenant ON user_mfa
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE identity_provider (
    id                    uuid        NOT NULL,
    tenant_id             uuid        NOT NULL,
    type                  text        NOT NULL,
    display_name          text        NOT NULL,
    state                 text        NOT NULL DEFAULT 'disabled',
    config                jsonb       NOT NULL,
    secret_cipher         bytea,
    -- DEK 版本沿用 tenant_data_key.version。
    -- squawk-ignore prefer-bigint-over-int
    key_version           integer,
    auto_provision        boolean     NOT NULL,
    trust_idp_mfa         boolean     NOT NULL,
    default_department_id uuid,
    default_role_ids      uuid[]      NOT NULL DEFAULT '{}',
    group_role_mappings   jsonb       NOT NULL DEFAULT '[]',
    -- 会话时长限制为 1 小时到 30 天，单位为秒。
    -- squawk-ignore prefer-bigint-over-int
    max_session_seconds   integer     NOT NULL DEFAULT 43200,
    tested_revision       bigint,
    last_synced_at        timestamptz,
    revision              bigint      NOT NULL DEFAULT 1,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now(),
    created_by            text        NOT NULL,
    updated_by            text        NOT NULL,
    CONSTRAINT pk_identity_provider PRIMARY KEY (id),
    CONSTRAINT ck_identity_provider_type CHECK (type IN ('oidc', 'ldap')),
    CONSTRAINT ck_identity_provider_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_identity_provider_state CHECK (state IN ('disabled', 'enabled', 'deleting')),
    CONSTRAINT ck_identity_provider_config CHECK (jsonb_typeof(config) = 'object' AND octet_length(config::text) <= 16384),
    CONSTRAINT ck_identity_provider_key_version CHECK (
        (key_version IS NULL) = (secret_cipher IS NULL) AND key_version >= 1),
    CONSTRAINT ck_identity_provider_default_role_ids CHECK (cardinality(default_role_ids) <= 10),
    CONSTRAINT ck_identity_provider_group_role_mappings CHECK (
        jsonb_typeof(group_role_mappings) = 'array' AND jsonb_array_length(group_role_mappings) <= 50),
    CONSTRAINT ck_identity_provider_max_session_seconds CHECK (max_session_seconds BETWEEN 3600 AND 2592000),
    CONSTRAINT ck_identity_provider_revision CHECK (revision >= 1)
);
CREATE UNIQUE INDEX uk_identity_provider_tenant_id_display_name ON identity_provider (tenant_id, display_name);
COMMENT ON TABLE identity_provider IS '租户外部身份源，OIDC 或 LDAP';
COMMENT ON COLUMN identity_provider.id IS '身份源 ID（UUIDv7）';
COMMENT ON COLUMN identity_provider.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN identity_provider.type IS '协议类型，oidc 或 ldap';
COMMENT ON COLUMN identity_provider.display_name IS '租户内唯一的显示名，1 到 64 字符';
COMMENT ON COLUMN identity_provider.state IS '状态，disabled 停用、enabled 启用、deleting 删除中';
COMMENT ON COLUMN identity_provider.config IS '不含凭据的协议参数对象，最多 16 KiB';
COMMENT ON COLUMN identity_provider.secret_cipher IS '客户端密钥或绑定口令的密文，身份源无需凭据时为空';
COMMENT ON COLUMN identity_provider.key_version IS '加密所用的租户 DEK 版本，无密文时为空';
COMMENT ON COLUMN identity_provider.auto_provision IS '能否在首次登录时自动开通账号';
COMMENT ON COLUMN identity_provider.trust_idp_mfa IS '是否接受身份源的多因素认证结果';
COMMENT ON COLUMN identity_provider.default_department_id IS '自动开通的默认部门 ID，未指定时为空';
COMMENT ON COLUMN identity_provider.default_role_ids IS '默认角色 ID 数组，最多 10 个';
COMMENT ON COLUMN identity_provider.group_role_mappings IS '外部组与平台角色的映射数组，最多 50 项';
COMMENT ON COLUMN identity_provider.max_session_seconds IS '会话时长上限，单位秒，默认 12 小时，范围 1 小时到 30 天';
COMMENT ON COLUMN identity_provider.tested_revision IS '最近通过测试的版本，尚未成功时为空';
COMMENT ON COLUMN identity_provider.last_synced_at IS '最近目录同步成功的时间，未同步时为空';
COMMENT ON COLUMN identity_provider.revision IS '配置版本，修改后须重新测试';
COMMENT ON COLUMN identity_provider.created_at IS '创建时间';
COMMENT ON COLUMN identity_provider.updated_at IS '最后更新时间';
COMMENT ON COLUMN identity_provider.created_by IS '创建主体';
COMMENT ON COLUMN identity_provider.updated_by IS '最后更新主体';
ALTER TABLE identity_provider ENABLE ROW LEVEL SECURITY;
ALTER TABLE identity_provider FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_identity_provider_tenant ON identity_provider
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE user_identity (
    id                    uuid        NOT NULL,
    tenant_id             uuid        NOT NULL,
    user_id               uuid        NOT NULL,
    provider_id           uuid        NOT NULL,
    subject               text        NOT NULL,
    external_username     text        NOT NULL,
    last_login_at         timestamptz,
    directory_disabled_at timestamptz,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now(),
    created_by            text        NOT NULL,
    updated_by            text        NOT NULL,
    CONSTRAINT pk_user_identity PRIMARY KEY (id),
    CONSTRAINT ck_user_identity_subject CHECK (char_length(subject) BETWEEN 1 AND 255),
    CONSTRAINT ck_user_identity_external_username CHECK (char_length(external_username) <= 128)
);
CREATE UNIQUE INDEX uk_user_identity_tenant_id_provider_id_subject ON user_identity (tenant_id, provider_id, subject);
CREATE UNIQUE INDEX uk_user_identity_tenant_id_user_id_provider_id ON user_identity (tenant_id, user_id, provider_id);
COMMENT ON TABLE user_identity IS '用户在外部身份源中的关联，软删除用户后仍保留';
COMMENT ON COLUMN user_identity.id IS '关联 ID（UUIDv7）';
COMMENT ON COLUMN user_identity.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN user_identity.user_id IS '本地用户 ID';
COMMENT ON COLUMN user_identity.provider_id IS '身份源 ID';
COMMENT ON COLUMN user_identity.subject IS '身份源内不可变的主体标识，1 到 255 字符';
COMMENT ON COLUMN user_identity.external_username IS '外部登录名，最多 128 字符，不用于匹配账号';
COMMENT ON COLUMN user_identity.last_login_at IS '最近使用该关联的登录时间，尚未登录时为空';
COMMENT ON COLUMN user_identity.directory_disabled_at IS '目录同步停用时间，未被目录停用时为空';
COMMENT ON COLUMN user_identity.created_at IS '创建时间';
COMMENT ON COLUMN user_identity.updated_at IS '最后更新时间';
COMMENT ON COLUMN user_identity.created_by IS '创建主体';
COMMENT ON COLUMN user_identity.updated_by IS '最后更新主体';
ALTER TABLE user_identity ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_identity FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_user_identity_tenant ON user_identity
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE resource_grant (
    id            uuid        NOT NULL,
    tenant_id     uuid        NOT NULL,
    subject_type  text        NOT NULL,
    subject_id    uuid        NOT NULL,
    resource_type text        NOT NULL,
    resource_name text        NOT NULL,
    actions       text[]      NOT NULL,
    expire_at     timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    created_by    text        NOT NULL,
    updated_by    text        NOT NULL,
    CONSTRAINT pk_resource_grant PRIMARY KEY (id),
    CONSTRAINT ck_resource_grant_subject_type CHECK (subject_type IN ('user', 'role')),
    CONSTRAINT ck_resource_grant_resource_type CHECK (resource_type = 'device.iot/DeviceGroup'),
    CONSTRAINT ck_resource_grant_resource_name CHECK (
        resource_name ~ '^deviceGroups/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
    CONSTRAINT ck_resource_grant_actions CHECK (
        cardinality(actions) BETWEEN 1 AND 3 AND array_ndims(actions) = 1 AND actions <@ ARRAY['read','update','control'])
);
CREATE UNIQUE INDEX uk_resource_grant_subject_resource
    ON resource_grant (tenant_id, subject_type, subject_id, resource_type, resource_name);
CREATE INDEX idx_resource_grant_tenant_id_resource_name ON resource_grant (tenant_id, resource_name);
CREATE INDEX idx_resource_grant_expire ON resource_grant (tenant_id, expire_at) WHERE expire_at IS NOT NULL;
COMMENT ON TABLE resource_grant IS '租户内用户或角色对设备分组的额外资源授权';
COMMENT ON COLUMN resource_grant.id IS '授权 ID（UUIDv7）';
COMMENT ON COLUMN resource_grant.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN resource_grant.subject_type IS '主体类型，user 或 role';
COMMENT ON COLUMN resource_grant.subject_id IS '本租户用户或角色 ID';
COMMENT ON COLUMN resource_grant.resource_type IS '资源类型，仅允许 device.iot/DeviceGroup';
COMMENT ON COLUMN resource_grant.resource_name IS '设备分组资源名，格式为 deviceGroups/UUID';
COMMENT ON COLUMN resource_grant.actions IS '授权的非空动作集合，允许 read、update、control';
COMMENT ON COLUMN resource_grant.expire_at IS '到期时间，永久有效时为空';
COMMENT ON COLUMN resource_grant.created_at IS '创建时间';
COMMENT ON COLUMN resource_grant.updated_at IS '最后更新时间';
COMMENT ON COLUMN resource_grant.created_by IS '创建主体';
COMMENT ON COLUMN resource_grant.updated_by IS '最后更新主体';
ALTER TABLE resource_grant ENABLE ROW LEVEL SECURITY;
ALTER TABLE resource_grant FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_resource_grant_tenant ON resource_grant
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅限本地和测试。
DROP TABLE IF EXISTS resource_grant;
DROP TABLE IF EXISTS user_identity;
DROP TABLE IF EXISTS identity_provider;
DROP TABLE IF EXISTS user_mfa;
