-- 通知设置、双人审批、同意凭据、本人偏好与审计回放。每次发布固定不可变版本。
-- +goose Up

CREATE TABLE notify_privacy (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    revision                 bigint NOT NULL,
    seed_cipher              bytea NOT NULL,
    verifier                 bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_privacy PRIMARY KEY (id),
    CONSTRAINT ck_notify_privacy_platform CHECK (tenant_id = '00000000-0000-7000-8000-000000000001'),
    CONSTRAINT ck_notify_privacy_revision CHECK (revision > 0 AND octet_length(verifier) = 32),
    CONSTRAINT ck_notify_privacy_key_version CHECK (key_version >= 1)
);

CREATE UNIQUE INDEX uk_notify_privacy_tenant ON notify_privacy (tenant_id);

COMMENT ON TABLE notify_privacy IS '平台租户的通知用途派生种子，仅允许受信任的控制面读取';
COMMENT ON COLUMN notify_privacy.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_privacy.tenant_id IS '平台租户ID';
COMMENT ON COLUMN notify_privacy.revision IS '服务端指纹主密钥激活代次';
COMMENT ON COLUMN notify_privacy.seed_cipher IS '由平台租户信封密钥保护的用途派生种子';
COMMENT ON COLUMN notify_privacy.verifier IS '当前激活密钥对种子和代次的认证码';
COMMENT ON COLUMN notify_privacy.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notify_privacy.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_privacy.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_privacy.created_by IS '创建主体';
COMMENT ON COLUMN notify_privacy.updated_by IS '最后更新主体';

ALTER TABLE notify_privacy ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_privacy FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_privacy_tenant ON notify_privacy
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_control (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    generation               bigint NOT NULL,
    fingerprint_version      bigint NOT NULL,
    renew_at                 timestamptz NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_control PRIMARY KEY (id),
    CONSTRAINT ck_notify_control_generation CHECK (generation > 0 AND fingerprint_version > 0)
);

CREATE UNIQUE INDEX uk_notify_control_tenant ON notify_control (tenant_id);

COMMENT ON TABLE notify_control IS '本地审批与拒收开关代次，在发放许可的同一事务内锁定（租户级）';
COMMENT ON COLUMN notify_control.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_control.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_control.generation IS '影响待发授权的本地变更序号';
COMMENT ON COLUMN notify_control.fingerprint_version IS '当前租户拒收指纹的主版本，轮换期间兼读下一版本';
COMMENT ON COLUMN notify_control.renew_at IS '下次拒收指纹按批对账起始时间';
COMMENT ON COLUMN notify_control.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_control.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_control.created_by IS '创建主体';
COMMENT ON COLUMN notify_control.updated_by IS '最后更新主体';

ALTER TABLE notify_control ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_control FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_control_tenant ON notify_control
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_resource (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    kind                     text NOT NULL,
    display_name             text NOT NULL,
    latest_version           bigint NOT NULL,
    revision                 bigint NOT NULL,
    deleted_at               timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_resource PRIMARY KEY (id),
    CONSTRAINT ck_notify_resource_kind CHECK (kind IN ('channel', 'contact', 'template', 'route', 'announcement')),
    CONSTRAINT ck_notify_resource_version CHECK (revision >= latest_version AND latest_version > 0),
    CONSTRAINT ck_notify_resource_name CHECK (octet_length(display_name) BETWEEN 1 AND 128)
);

CREATE UNIQUE INDEX uk_notify_resource_name ON notify_resource (tenant_id, kind, display_name) WHERE deleted_at IS NULL;
CREATE INDEX idx_notify_resource_list ON notify_resource (tenant_id, kind, created_at DESC, id DESC) WHERE deleted_at IS NULL;

COMMENT ON TABLE notify_resource IS '通知配置头，名称在同类未删除资源内唯一（租户级）';
COMMENT ON COLUMN notify_resource.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_resource.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_resource.kind IS '资源类型';
COMMENT ON COLUMN notify_resource.display_name IS '显示名，不得含秘密及地址';
COMMENT ON COLUMN notify_resource.latest_version IS '当前修订';
COMMENT ON COLUMN notify_resource.revision IS '编辑序列，供etag并发检测';
COMMENT ON COLUMN notify_resource.deleted_at IS '逻辑删除时间';
COMMENT ON COLUMN notify_resource.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_resource.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_resource.created_by IS '创建主体';
COMMENT ON COLUMN notify_resource.updated_by IS '最后更新主体';

ALTER TABLE notify_resource ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_resource FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_resource_tenant ON notify_resource
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_revision (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    resource_id              uuid NOT NULL,
    version                  bigint NOT NULL,
    state                    text NOT NULL,
    digest                   bytea NOT NULL,
    channel_type             text NOT NULL,
    verification             boolean NOT NULL,
    category                 text NOT NULL,
    last_editor_id           uuid NOT NULL,
    submitted_by             uuid,
    approved_by              uuid,
    approved_at              timestamptz,
    disabled_at              timestamptz,
    definition_cipher        bytea,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_revision PRIMARY KEY (id),
    CONSTRAINT ck_notify_revision_version CHECK (version > 0),
    CONSTRAINT ck_notify_revision_digest CHECK (octet_length(digest) = 32),
    CONSTRAINT ck_notify_revision_state CHECK (state IN ('draft', 'review', 'verifying', 'published', 'disabled', 'retired')),
    CONSTRAINT ck_notify_revision_active CHECK (definition_cipher IS NOT NULL OR state = 'retired'),
    CONSTRAINT ck_notify_revision_key_version CHECK (key_version >= 1)
);

CREATE UNIQUE INDEX uk_notify_revision_version ON notify_revision (tenant_id, resource_id, version);
CREATE UNIQUE INDEX uk_notify_revision_draft ON notify_revision (tenant_id, resource_id) WHERE state IN ('draft', 'review', 'verifying');
CREATE INDEX idx_notify_revision_verification ON notify_revision (tenant_id, channel_type, approved_at DESC) WHERE verification AND state = 'published';
CREATE INDEX idx_notify_revision_inactive ON notify_revision (tenant_id, updated_at) WHERE state IN ('retired', 'disabled');

COMMENT ON TABLE notify_revision IS '配置修订，发布后的内容与审批不可覆盖（租户级）';
COMMENT ON COLUMN notify_revision.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_revision.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_revision.resource_id IS '配置头ID';
COMMENT ON COLUMN notify_revision.version IS '不可变版本号';
COMMENT ON COLUMN notify_revision.state IS '修订生命周期';
COMMENT ON COLUMN notify_revision.digest IS '候选内容与依赖HMAC';
COMMENT ON COLUMN notify_revision.channel_type IS '渠道类别，非渠道为空串';
COMMENT ON COLUMN notify_revision.verification IS '是否允许用于地址验证';
COMMENT ON COLUMN notify_revision.category IS '业务分类，其他资源为空串';
COMMENT ON COLUMN notify_revision.last_editor_id IS '最后编辑人';
COMMENT ON COLUMN notify_revision.submitted_by IS '送审用户';
COMMENT ON COLUMN notify_revision.approved_by IS '审批用户';
COMMENT ON COLUMN notify_revision.approved_at IS '批准时间';
COMMENT ON COLUMN notify_revision.disabled_at IS '停用时间';
COMMENT ON COLUMN notify_revision.definition_cipher IS '加密配置、模板和同意范围，渠道秘密独立存放';
COMMENT ON COLUMN notify_revision.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notify_revision.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_revision.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_revision.created_by IS '创建主体';
COMMENT ON COLUMN notify_revision.updated_by IS '最后更新主体';

ALTER TABLE notify_revision ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_revision FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_revision_tenant ON notify_revision
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE channel_secret (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    channel_revision_id      uuid NOT NULL,
    credential_version       bigint NOT NULL,
    issuer_revision_id       uuid NOT NULL,
    account_hmac             bytea NOT NULL,
    valid_from               timestamptz NOT NULL,
    retired_at               timestamptz,
    credential_cipher        bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_channel_secret PRIMARY KEY (id),
    CONSTRAINT ck_channel_secret_account CHECK (octet_length(account_hmac) = 32),
    CONSTRAINT ck_channel_secret_version CHECK (credential_version > 0),
    CONSTRAINT ck_channel_secret_key_version CHECK (key_version >= 1)
);

CREATE UNIQUE INDEX uk_channel_secret_version ON channel_secret (tenant_id, channel_revision_id, credential_version);
CREATE INDEX idx_channel_secret_issuer ON channel_secret (tenant_id, issuer_revision_id) WHERE retired_at IS NULL;
CREATE UNIQUE INDEX uk_channel_secret_active ON channel_secret (tenant_id, channel_revision_id) WHERE retired_at IS NULL;

COMMENT ON TABLE channel_secret IS '渠道端点与凭据，停用后禁止获取发送材料（租户级）';
COMMENT ON COLUMN channel_secret.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN channel_secret.tenant_id IS '所属租户ID';
COMMENT ON COLUMN channel_secret.channel_revision_id IS '固定渠道修订ID';
COMMENT ON COLUMN channel_secret.account_hmac IS '渠道类型、账号和固定目的的租户隔离指纹';
COMMENT ON COLUMN channel_secret.issuer_revision_id IS '批准本次轮换的渠道修订ID';
COMMENT ON COLUMN channel_secret.credential_version IS '凭据版本';
COMMENT ON COLUMN channel_secret.valid_from IS '启用时间';
COMMENT ON COLUMN channel_secret.retired_at IS '停用或淘汰时间';
COMMENT ON COLUMN channel_secret.credential_cipher IS '端点和凭据的信封密文';
COMMENT ON COLUMN channel_secret.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN channel_secret.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN channel_secret.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN channel_secret.created_by IS '创建主体';
COMMENT ON COLUMN channel_secret.updated_by IS '最后更新主体';

ALTER TABLE channel_secret ENABLE ROW LEVEL SECURITY;
ALTER TABLE channel_secret FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_channel_secret_tenant ON channel_secret
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_binding (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    route_revision_id        uuid NOT NULL,
    ordinal                  bigint NOT NULL,
    channel_revision_id      uuid NOT NULL,
    template_revision_id     uuid NOT NULL,
    merge_seconds            bigint NOT NULL,
    category                 text NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_binding PRIMARY KEY (id),
    CONSTRAINT ck_notify_binding_ordinal CHECK (ordinal BETWEEN 0 AND 7),
    CONSTRAINT ck_notify_binding_merge CHECK (merge_seconds = 0 OR merge_seconds BETWEEN 5 AND 300)
);

CREATE UNIQUE INDEX uk_notify_binding_branch ON notify_binding (tenant_id, route_revision_id, ordinal);
CREATE INDEX idx_notify_binding_channel ON notify_binding (tenant_id, channel_revision_id);
CREATE INDEX idx_notify_binding_template ON notify_binding (tenant_id, template_revision_id);

COMMENT ON TABLE notify_binding IS '路由固定的分支，按批准顺序执行（租户级）';
COMMENT ON COLUMN notify_binding.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_binding.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_binding.route_revision_id IS '路由修订ID';
COMMENT ON COLUMN notify_binding.ordinal IS '顺序号，从零开始';
COMMENT ON COLUMN notify_binding.channel_revision_id IS '渠道修订ID';
COMMENT ON COLUMN notify_binding.template_revision_id IS '模板修订ID';
COMMENT ON COLUMN notify_binding.merge_seconds IS '合并窗口秒数';
COMMENT ON COLUMN notify_binding.category IS '业务分类';
COMMENT ON COLUMN notify_binding.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_binding.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_binding.created_by IS '创建主体';
COMMENT ON COLUMN notify_binding.updated_by IS '最后更新主体';

ALTER TABLE notify_binding ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_binding FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_binding_tenant ON notify_binding
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_selector (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    binding_id               uuid NOT NULL,
    position                 bigint NOT NULL,
    kind                     text NOT NULL,
    target_id                uuid NOT NULL,
    contact_version          bigint NOT NULL,
    include_descendants      boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_selector PRIMARY KEY (id),
    CONSTRAINT ck_notify_selector_position CHECK (position BETWEEN 0 AND 63)
);

CREATE UNIQUE INDEX uk_notify_selector_position ON notify_selector (tenant_id, binding_id, position);
CREATE INDEX idx_notify_selector_target ON notify_selector (tenant_id, kind, target_id);

COMMENT ON TABLE notify_selector IS '获准分支的收件范围反查（租户级）';
COMMENT ON COLUMN notify_selector.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_selector.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_selector.binding_id IS '分支ID';
COMMENT ON COLUMN notify_selector.position IS '选择器位置';
COMMENT ON COLUMN notify_selector.kind IS '目标类别';
COMMENT ON COLUMN notify_selector.target_id IS '仅存标识，端点使用渠道ID';
COMMENT ON COLUMN notify_selector.contact_version IS '联系人修订，其他为零';
COMMENT ON COLUMN notify_selector.include_descendants IS '是否含下级部门';
COMMENT ON COLUMN notify_selector.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_selector.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_selector.created_by IS '创建主体';
COMMENT ON COLUMN notify_selector.updated_by IS '最后更新主体';

ALTER TABLE notify_selector ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_selector FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_selector_tenant ON notify_selector
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_grant (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    owner_kind               text NOT NULL,
    owner_id                 uuid NOT NULL,
    authorizer_id            uuid NOT NULL,
    purpose                  text NOT NULL,
    check_purpose            text NOT NULL,
    tenant_epoch             bigint NOT NULL,
    principal_epoch          bigint NOT NULL,
    grant_epoch              bigint NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_grant PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_notify_grant_owner ON notify_grant (tenant_id, owner_kind, owner_id, authorizer_id, purpose);
CREATE INDEX idx_notify_grant_actor ON notify_grant (tenant_id, authorizer_id, principal_epoch, grant_epoch);

COMMENT ON TABLE notify_grant IS '通知审批人及其授权代次，完整许可与修订密文一并封存（租户级）';
COMMENT ON COLUMN notify_grant.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_grant.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_grant.owner_kind IS '被授权的资源种类';
COMMENT ON COLUMN notify_grant.owner_id IS '资源修订ID';
COMMENT ON COLUMN notify_grant.authorizer_id IS '授权人ID';
COMMENT ON COLUMN notify_grant.purpose IS '固定授权用途';
COMMENT ON COLUMN notify_grant.check_purpose IS 'IAM检查用途';
COMMENT ON COLUMN notify_grant.tenant_epoch IS '租户代次';
COMMENT ON COLUMN notify_grant.principal_epoch IS '主体代次';
COMMENT ON COLUMN notify_grant.grant_epoch IS '许可代次';
COMMENT ON COLUMN notify_grant.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_grant.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_grant.created_by IS '创建主体';
COMMENT ON COLUMN notify_grant.updated_by IS '最后更新主体';

ALTER TABLE notify_grant ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_grant FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_grant_tenant ON notify_grant
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_preference (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    user_id                  uuid NOT NULL,
    revision                 bigint NOT NULL,
    preference_cipher        bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_preference PRIMARY KEY (id),
    CONSTRAINT ck_notify_preference_revision CHECK (revision > 1),
    CONSTRAINT ck_notify_preference_key_version CHECK (key_version >= 1)
);

CREATE UNIQUE INDEX uk_notify_preference_user ON notify_preference (tenant_id, user_id);

COMMENT ON TABLE notify_preference IS '本人通知偏好，缺省值首读不写入（租户级）';
COMMENT ON COLUMN notify_preference.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_preference.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_preference.user_id IS '本人ID';
COMMENT ON COLUMN notify_preference.revision IS '偏好版本';
COMMENT ON COLUMN notify_preference.preference_cipher IS '加密订阅与免打扰设置';
COMMENT ON COLUMN notify_preference.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notify_preference.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_preference.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_preference.created_by IS '创建主体';
COMMENT ON COLUMN notify_preference.updated_by IS '最后更新主体';

ALTER TABLE notify_preference ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_preference FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_preference_tenant ON notify_preference
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_verification (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    user_id                  uuid,
    contact_id               uuid,
    address_kind             text NOT NULL,
    fingerprint_version      bigint NOT NULL,
    address_hmac             bytea NOT NULL,
    challenge_hmac           bytea,
    expires_at               timestamptz NOT NULL,
    verified_at              timestamptz,
    invalidated_at           timestamptz,
    failed_count             bigint NOT NULL,
    proof_cipher             bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_verification PRIMARY KEY (id),
    CONSTRAINT ck_notify_verification_owner CHECK ((user_id IS NULL) <> (contact_id IS NULL)),
    CONSTRAINT ck_notify_verification_kind CHECK (address_kind IN ('EMAIL', 'PHONE')),
    CONSTRAINT ck_notify_verification_attempts CHECK (failed_count BETWEEN 0 AND 5),
    CONSTRAINT ck_notify_verification_hash CHECK (fingerprint_version > 0 AND octet_length(address_hmac) = 32 AND octet_length(challenge_hmac) = 32),
    CONSTRAINT ck_notify_verification_state CHECK ((challenge_hmac IS NULL) = (verified_at IS NOT NULL OR invalidated_at IS NOT NULL)),
    CONSTRAINT ck_notify_verification_key_version CHECK (key_version >= 1)
);

CREATE UNIQUE INDEX uk_notify_verification_user_pending ON notify_verification (tenant_id, user_id, address_kind) WHERE user_id IS NOT NULL AND challenge_hmac IS NOT NULL;
CREATE UNIQUE INDEX uk_notify_verification_contact_pending ON notify_verification (tenant_id, contact_id) WHERE contact_id IS NOT NULL AND challenge_hmac IS NOT NULL;
CREATE UNIQUE INDEX uk_notify_verification_proof ON notify_verification (tenant_id, user_id, address_kind) WHERE verified_at IS NOT NULL AND invalidated_at IS NULL;
CREATE INDEX idx_notify_verification_address ON notify_verification (tenant_id, address_hmac, created_at DESC);
CREATE INDEX idx_notify_verification_expires ON notify_verification (tenant_id, expires_at) WHERE verified_at IS NULL;

COMMENT ON TABLE notify_verification IS '地址挑战与验证证据，不保存明文口令或地址（租户级）';
COMMENT ON COLUMN notify_verification.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_verification.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_verification.user_id IS '本人核验用户ID';
COMMENT ON COLUMN notify_verification.contact_id IS '外部联系人ID';
COMMENT ON COLUMN notify_verification.address_kind IS 'EMAIL或PHONE';
COMMENT ON COLUMN notify_verification.fingerprint_version IS '按创建月独立派生的地址盲索引版本';
COMMENT ON COLUMN notify_verification.address_hmac IS '租户与类型隔离的地址指纹';
COMMENT ON COLUMN notify_verification.challenge_hmac IS '挑战HMAC，核验结束后清除';
COMMENT ON COLUMN notify_verification.expires_at IS '口令有效截止';
COMMENT ON COLUMN notify_verification.verified_at IS '验证成功时间';
COMMENT ON COLUMN notify_verification.invalidated_at IS '失效时间';
COMMENT ON COLUMN notify_verification.failed_count IS '已失败次数';
COMMENT ON COLUMN notify_verification.proof_cipher IS '加密授权、用户版本与同意证明';
COMMENT ON COLUMN notify_verification.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notify_verification.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_verification.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_verification.created_by IS '创建主体';
COMMENT ON COLUMN notify_verification.updated_by IS '最后更新主体';

ALTER TABLE notify_verification ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_verification FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_verification_tenant ON notify_verification
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_denial (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    channel_kind             text NOT NULL,
    address_hmac             bytea NOT NULL,
    next_hmac                bytea NOT NULL,
    fingerprint_version      bigint NOT NULL,
    address_cipher           bytea,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    revoked_at               timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_denial PRIMARY KEY (id),
    CONSTRAINT ck_notify_denial_key_version CHECK (key_version >= 1),
    CONSTRAINT ck_notify_denial_version CHECK (fingerprint_version >= 1),
    CONSTRAINT ck_notify_denial_active CHECK ((address_cipher IS NULL) = (revoked_at IS NOT NULL)),
    CONSTRAINT ck_notify_denial_hash CHECK (octet_length(address_hmac) = 32 AND octet_length(next_hmac) = 32)
);

CREATE UNIQUE INDEX uk_notify_denial_active ON notify_denial (tenant_id, channel_kind, address_hmac) WHERE revoked_at IS NULL;

CREATE UNIQUE INDEX uk_notify_denial_next ON notify_denial (tenant_id, channel_kind, next_hmac) WHERE revoked_at IS NULL;
CREATE INDEX idx_notify_denial_rotation ON notify_denial (tenant_id, fingerprint_version, id) WHERE revoked_at IS NULL;

COMMENT ON TABLE notify_denial IS '按渠道种类与目的指纹拒收，重新核验后解除（租户级）';
COMMENT ON COLUMN notify_denial.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_denial.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_denial.channel_kind IS '拒收通道种类';
COMMENT ON COLUMN notify_denial.address_hmac IS '本代目的指纹';
COMMENT ON COLUMN notify_denial.next_hmac IS '轮换前提前维护的下一代目的指纹';
COMMENT ON COLUMN notify_denial.fingerprint_version IS '租户内主指纹版本';
COMMENT ON COLUMN notify_denial.address_cipher IS '仅含用途隔离的加密目的代号，解除拒收时立即清除';
COMMENT ON COLUMN notify_denial.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notify_denial.revoked_at IS '解除拒收时间';
COMMENT ON COLUMN notify_denial.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_denial.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_denial.created_by IS '创建主体';
COMMENT ON COLUMN notify_denial.updated_by IS '最后更新主体';

ALTER TABLE notify_denial ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_denial FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_denial_tenant ON notify_denial
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_denial_source (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    denial_id                uuid NOT NULL,
    owner_id                 uuid NOT NULL,
    external                 boolean NOT NULL,
    revoked_at               timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_denial_source PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_notify_denial_source_active ON notify_denial_source
    (tenant_id, denial_id, owner_id, external) WHERE revoked_at IS NULL;
CREATE INDEX ix_notify_denial_source_revoked ON notify_denial_source (tenant_id, revoked_at)
    WHERE revoked_at IS NOT NULL;
CREATE INDEX ix_notify_denial_revoked ON notify_denial (tenant_id, revoked_at) WHERE revoked_at IS NOT NULL;

COMMENT ON TABLE notify_denial_source IS '同一目的拒收的独立依据，每个持有者只能解除自己的拒收（租户级）';
COMMENT ON COLUMN notify_denial_source.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_denial_source.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_denial_source.denial_id IS '当前目的地址拒收记录ID';
COMMENT ON COLUMN notify_denial_source.owner_id IS '拒收的用户或外部联系人ID';
COMMENT ON COLUMN notify_denial_source.external IS '用户拒收为假，外部联系人拒收为真';
COMMENT ON COLUMN notify_denial_source.revoked_at IS '重新验证并同意后的解除时间';
COMMENT ON COLUMN notify_denial_source.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_denial_source.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_denial_source.created_by IS '创建主体';
COMMENT ON COLUMN notify_denial_source.updated_by IS '最后更新主体';

ALTER TABLE notify_denial_source ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_denial_source FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_denial_source_tenant ON notify_denial_source
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE channel_test (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    channel_revision_id      uuid NOT NULL,
    actor_id                 uuid NOT NULL,
    config_digest            bytea NOT NULL,
    credential_version       bigint NOT NULL,
    policy_version           bigint NOT NULL,
    result                   text NOT NULL,
    test_cipher              bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_channel_test PRIMARY KEY (id),
    CONSTRAINT ck_channel_test_versions CHECK (credential_version > 0 AND policy_version > 0),
    CONSTRAINT ck_channel_test_key_version CHECK (key_version >= 1)
);

CREATE INDEX idx_channel_test_candidate ON channel_test (tenant_id, channel_revision_id, created_at DESC, id);
CREATE INDEX idx_channel_test_expiry ON channel_test (tenant_id, created_at);

COMMENT ON TABLE channel_test IS '候选渠道连接证据，无提供商原文（租户级）';
COMMENT ON COLUMN channel_test.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN channel_test.tenant_id IS '所属租户ID';
COMMENT ON COLUMN channel_test.channel_revision_id IS '被测试的渠道修订';
COMMENT ON COLUMN channel_test.actor_id IS '发起人';
COMMENT ON COLUMN channel_test.config_digest IS '候选定义摘要';
COMMENT ON COLUMN channel_test.credential_version IS '测试时使用的凭据版本';
COMMENT ON COLUMN channel_test.policy_version IS '测试时的出站策略版本';
COMMENT ON COLUMN channel_test.result IS '可公开的测试状态';
COMMENT ON COLUMN channel_test.test_cipher IS '测试授权与状态快照';
COMMENT ON COLUMN channel_test.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN channel_test.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN channel_test.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN channel_test.created_by IS '创建主体';
COMMENT ON COLUMN channel_test.updated_by IS '最后更新主体';

ALTER TABLE channel_test ENABLE ROW LEVEL SECURITY;
ALTER TABLE channel_test FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_channel_test_tenant ON channel_test
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE announcement (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    revision_id              uuid NOT NULL,
    all_users                boolean NOT NULL,
    start_at                 timestamptz NOT NULL,
    end_at                   timestamptz NOT NULL,
    withdrawn_at             timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_announcement PRIMARY KEY (id),
    CONSTRAINT ck_announcement_period CHECK (start_at < end_at)
);

CREATE UNIQUE INDEX uk_announcement_revision ON announcement (tenant_id, revision_id);
CREATE INDEX idx_announcement_period ON announcement (tenant_id, end_at, start_at, id) WHERE withdrawn_at IS NULL;

COMMENT ON TABLE announcement IS '已发布的公告时间窗与受众类型，正文密文保存在关联修订中（租户级）';
COMMENT ON COLUMN announcement.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN announcement.tenant_id IS '所属租户ID';
COMMENT ON COLUMN announcement.revision_id IS '已批准的公告修订';
COMMENT ON COLUMN announcement.all_users IS '全租户展示';
COMMENT ON COLUMN announcement.start_at IS '开始展示时刻';
COMMENT ON COLUMN announcement.end_at IS '停止展示时刻';
COMMENT ON COLUMN announcement.withdrawn_at IS '撤回时间';
COMMENT ON COLUMN announcement.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN announcement.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN announcement.created_by IS '创建主体';
COMMENT ON COLUMN announcement.updated_by IS '最后更新主体';

ALTER TABLE announcement ENABLE ROW LEVEL SECURITY;
ALTER TABLE announcement FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_announcement_tenant ON announcement
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE announcement_target (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    announcement_id          uuid NOT NULL,
    user_id                  uuid NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_announcement_target PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_announcement_target_user ON announcement_target (tenant_id, announcement_id, user_id);
CREATE INDEX idx_announcement_target_account ON announcement_target (tenant_id, user_id, announcement_id);

COMMENT ON TABLE announcement_target IS '公告冻结受众（租户级）';
COMMENT ON COLUMN announcement_target.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN announcement_target.tenant_id IS '所属租户ID';
COMMENT ON COLUMN announcement_target.announcement_id IS '公告ID';
COMMENT ON COLUMN announcement_target.user_id IS '用户ID';
COMMENT ON COLUMN announcement_target.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN announcement_target.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN announcement_target.created_by IS '创建主体';
COMMENT ON COLUMN announcement_target.updated_by IS '最后更新主体';

ALTER TABLE announcement_target ENABLE ROW LEVEL SECURITY;
ALTER TABLE announcement_target FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_announcement_target_tenant ON announcement_target
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE announcement_read (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    announcement_id          uuid NOT NULL,
    user_id                  uuid NOT NULL,
    read_at                  timestamptz NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_announcement_read PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_announcement_read_user ON announcement_read (tenant_id, announcement_id, user_id);
CREATE INDEX idx_announcement_read_account ON announcement_read (tenant_id, user_id, announcement_id);

COMMENT ON TABLE announcement_read IS '公告首次阅读标记（租户级）';
COMMENT ON COLUMN announcement_read.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN announcement_read.tenant_id IS '所属租户ID';
COMMENT ON COLUMN announcement_read.announcement_id IS '公告ID';
COMMENT ON COLUMN announcement_read.user_id IS '用户ID';
COMMENT ON COLUMN announcement_read.read_at IS '首次阅读时刻';
COMMENT ON COLUMN announcement_read.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN announcement_read.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN announcement_read.created_by IS '创建主体';
COMMENT ON COLUMN announcement_read.updated_by IS '最后更新主体';

ALTER TABLE announcement_read ENABLE ROW LEVEL SECURITY;
ALTER TABLE announcement_read FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_announcement_read_tenant ON announcement_read
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_request (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    method                   text NOT NULL,
    request_id               uuid NOT NULL,
    actor                    text NOT NULL,
    request_hmac             bytea NOT NULL,
    expires_at               timestamptz NOT NULL,
    result_cipher            bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_request PRIMARY KEY (id),
    CONSTRAINT ck_notify_request_hash CHECK (octet_length(request_hmac) = 32),
    CONSTRAINT ck_notify_request_key_version CHECK (key_version >= 1)
);

CREATE UNIQUE INDEX uk_notify_request_key ON notify_request (tenant_id, method, request_id);
CREATE INDEX idx_notify_request_expire ON notify_request (tenant_id, expires_at);

COMMENT ON TABLE notify_request IS '请求幂等回放，绑定主体、完整方法和请求HMAC（租户级）';
COMMENT ON COLUMN notify_request.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_request.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_request.method IS '完整RPC方法';
COMMENT ON COLUMN notify_request.request_id IS '请求幂等ID';
COMMENT ON COLUMN notify_request.actor IS '调用主体';
COMMENT ON COLUMN notify_request.request_hmac IS '原请求HMAC';
COMMENT ON COLUMN notify_request.expires_at IS '回放截止';
COMMENT ON COLUMN notify_request.result_cipher IS '去除渠道秘密与口令后的加密结果';
COMMENT ON COLUMN notify_request.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notify_request.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_request.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_request.created_by IS '创建主体';
COMMENT ON COLUMN notify_request.updated_by IS '最后更新主体';

ALTER TABLE notify_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_request_tenant ON notify_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅供本地及测试回退，生产环境只前滚。
DROP TABLE IF EXISTS notify_request;
DROP TABLE IF EXISTS announcement_read;
DROP TABLE IF EXISTS announcement_target;
DROP TABLE IF EXISTS announcement;
DROP TABLE IF EXISTS channel_test;
DROP TABLE IF EXISTS notify_denial_source;
DROP TABLE IF EXISTS notify_denial;
DROP TABLE IF EXISTS notify_verification;
DROP TABLE IF EXISTS notify_preference;
DROP TABLE IF EXISTS notify_grant;
DROP TABLE IF EXISTS notify_selector;
DROP TABLE IF EXISTS notify_binding;
DROP TABLE IF EXISTS channel_secret;
DROP TABLE IF EXISTS notify_revision;
DROP TABLE IF EXISTS notify_resource;
DROP TABLE IF EXISTS notify_control;
DROP TABLE IF EXISTS notify_privacy;
