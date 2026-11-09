-- iam：部门树与用户（设计文档第 8.2 节）。
-- +goose Up
CREATE TABLE department (
    id             uuid        NOT NULL,
    tenant_id      uuid        NOT NULL,
    parent_id      uuid,
    kind           text        NOT NULL DEFAULT 'department',
    display_name   text        NOT NULL,
    sort_order     integer     NOT NULL DEFAULT 0,
    leader_user_id uuid,
    path           text        COLLATE "C" NOT NULL,
    depth          smallint    NOT NULL,
    revision       bigint      NOT NULL DEFAULT 1,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text        NOT NULL,
    updated_by     text        NOT NULL,
    CONSTRAINT pk_department PRIMARY KEY (id),
    CONSTRAINT ck_department_kind CHECK (kind IN ('department', 'customer')),
    CONSTRAINT ck_department_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_department_depth CHECK (depth BETWEEN 1 AND 10),
    CONSTRAINT ck_department_path CHECK (path ~ '^(/[0-9a-f]{32})+/$')
);

CREATE UNIQUE INDEX uk_department_tenant_id_parent_id_display_name
    ON department (tenant_id, parent_id, display_name) NULLS NOT DISTINCT;
CREATE INDEX idx_department_tenant_id_path ON department (tenant_id, path);
CREATE INDEX idx_department_tenant_id_parent_id ON department (tenant_id, parent_id);
CREATE INDEX idx_department_tenant_id_leader_user_id ON department (tenant_id, leader_user_id)
    WHERE leader_user_id IS NOT NULL;

COMMENT ON TABLE department IS '部门树（租户级，启用 RLS）：物化路径，数据范围的基础；子树查询改写为 path 区间条件';
COMMENT ON COLUMN department.id IS '部门 ID（UUIDv7）';
COMMENT ON COLUMN department.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN department.parent_id IS '上级部门 ID（逻辑引用，无外键）；为空表示根部门';
COMMENT ON COLUMN department.kind IS '节点类型：department 部门；customer 客户（B2B2C，P7 启用，P1 只接受 department）';
COMMENT ON COLUMN department.display_name IS '显示名，1 到 64 个字符，同级唯一';
COMMENT ON COLUMN department.sort_order IS '同级排序号，越小越靠前';
COMMENT ON COLUMN department.leader_user_id IS '部门负责人用户 ID（逻辑引用）；为空表示未指定，负责人删除时清空';
COMMENT ON COLUMN department.path IS '物化路径：/<根 id32>/…/<自身 id32>/（32 位紧凑十六进制，C 排序规则，支持区间查询子树）';
COMMENT ON COLUMN department.depth IS '层级，根部门为 1，最多 10 层';
COMMENT ON COLUMN department.revision IS '乐观锁版本号，每次更新加 1，API etag 由其生成';
COMMENT ON COLUMN department.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN department.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN department.created_by IS '创建主体';
COMMENT ON COLUMN department.updated_by IS '最后更新主体';

ALTER TABLE department ENABLE ROW LEVEL SECURITY;
ALTER TABLE department FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_department_tenant ON department
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE iam_user (
    id                          uuid        NOT NULL,
    tenant_id                   uuid        NOT NULL,
    username                    text        NOT NULL,
    display_name                text        NOT NULL DEFAULT '',
    email_cipher                bytea,
    phone_cipher                bytea,
    email_hmac                  bytea,
    phone_hmac                  bytea,
    pii_key_version             integer,
    department_id               uuid,
    state                       text        NOT NULL DEFAULT 'active',
    password_hash               text        NOT NULL,
    password_updated_at         timestamptz NOT NULL,
    is_password_change_required boolean     NOT NULL DEFAULT true,
    locked_until                timestamptz,
    failed_login_count          integer     NOT NULL DEFAULT 0,
    failed_window_start         timestamptz,
    password_history            text[]      NOT NULL DEFAULT '{}',
    authz_version               bigint      NOT NULL DEFAULT 1,
    last_login_at               timestamptz,
    last_login_ip               inet,
    revision                    bigint      NOT NULL DEFAULT 1,
    created_at                  timestamptz NOT NULL DEFAULT now(),
    updated_at                  timestamptz NOT NULL DEFAULT now(),
    created_by                  text        NOT NULL,
    updated_by                  text        NOT NULL,
    deleted_at                  timestamptz,
    CONSTRAINT pk_iam_user PRIMARY KEY (id),
    CONSTRAINT ck_iam_user_username CHECK (username ~ '^[a-z0-9][a-z0-9_.@-]{1,63}$'),
    CONSTRAINT ck_iam_user_display_name CHECK (char_length(display_name) <= 64),
    CONSTRAINT ck_iam_user_state CHECK (state IN ('active', 'disabled')),
    CONSTRAINT ck_iam_user_failed_login_count CHECK (failed_login_count >= 0),
    CONSTRAINT ck_iam_user_password_history CHECK (cardinality(password_history) <= 24),
    CONSTRAINT ck_iam_user_authz_version CHECK (authz_version >= 1),
    CONSTRAINT ck_iam_user_pii CHECK (
        (email_cipher IS NULL AND phone_cipher IS NULL) OR pii_key_version IS NOT NULL)
);

CREATE UNIQUE INDEX uk_iam_user_tenant_id_username ON iam_user (tenant_id, username) WHERE deleted_at IS NULL;
CREATE INDEX idx_iam_user_tenant_id_department_id ON iam_user (tenant_id, department_id) WHERE deleted_at IS NULL;
CREATE INDEX idx_iam_user_tenant_id_created_at ON iam_user (tenant_id, created_at) WHERE deleted_at IS NULL;
CREATE INDEX idx_iam_user_tenant_id_email_hmac ON iam_user (tenant_id, email_hmac)
    WHERE email_hmac IS NOT NULL AND deleted_at IS NULL;
CREATE INDEX idx_iam_user_tenant_id_phone_hmac ON iam_user (tenant_id, phone_hmac)
    WHERE phone_hmac IS NOT NULL AND deleted_at IS NULL;

COMMENT ON TABLE iam_user IS '用户（租户级，启用 RLS，软删除）：登录名租户内唯一；锁定为叠加于 active 的有限时长状态';
COMMENT ON COLUMN iam_user.id IS '用户 ID（UUIDv7）';
COMMENT ON COLUMN iam_user.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN iam_user.username IS '登录名（小写），租户内未删除用户唯一';
COMMENT ON COLUMN iam_user.display_name IS '显示名，空串表示未设置';
COMMENT ON COLUMN iam_user.email_cipher IS '邮箱密文（pkg/crypto 信封加密，AAD 绑定租户、表、列与行 ID）；为空表示未设置或用户已删除';
COMMENT ON COLUMN iam_user.phone_cipher IS '手机号密文（信封加密）；为空表示未设置或用户已删除';
COMMENT ON COLUMN iam_user.email_hmac IS '邮箱盲索引（HMAC-SHA256，pii.hmac_key）；为空表示未设置或用户已删除';
COMMENT ON COLUMN iam_user.phone_hmac IS '手机号盲索引；为空表示未设置或用户已删除';
COMMENT ON COLUMN iam_user.pii_key_version IS '加密 email_cipher / phone_cipher 所用的 DEK 版本；没有任何 PII 密文时为空';
COMMENT ON COLUMN iam_user.department_id IS '所属部门 ID（逻辑引用）；为空表示未分配部门，用户删除时清空';
COMMENT ON COLUMN iam_user.state IS '状态：active 正常、disabled 已禁用（锁定由 locked_until 表达）';
COMMENT ON COLUMN iam_user.password_hash IS '口令哈希（argon2id PHC 字符串，PG-64）';
COMMENT ON COLUMN iam_user.password_updated_at IS '口令最近修改时间（UTC），用于口令过期判定';
COMMENT ON COLUMN iam_user.is_password_change_required IS '是否必须先修改口令才能登录（新建用户、管理员重置口令后为 true）';
COMMENT ON COLUMN iam_user.locked_until IS '锁定到期时间（有限时长，1 分钟～4 小时）；为空或早于当前时间表示未锁定';
COMMENT ON COLUMN iam_user.failed_login_count IS '统计窗口内的连续登录失败次数（库内兜底计数，Valkey 不可用时仍生效）；加锁时清零';
COMMENT ON COLUMN iam_user.failed_window_start IS '失败计数统计窗口的起点；为空表示当前没有失败计数';
COMMENT ON COLUMN iam_user.password_history IS '最近 N 个口令的 argon2id 哈希（N ≤ 24），用于禁止复用';
COMMENT ON COLUMN iam_user.authz_version IS '用户授权版本（令牌 uv）：分配角色、修改部门时加 1';
COMMENT ON COLUMN iam_user.last_login_at IS '最近一次登录成功的时间；为空表示从未登录';
COMMENT ON COLUMN iam_user.last_login_ip IS '最近一次登录成功的客户端 IP（由 apigw 还原）；为空表示从未登录或来源不可信';
COMMENT ON COLUMN iam_user.revision IS '乐观锁版本号：管理员可见属性变化时加 1，登录成功 / 失败不递增';
COMMENT ON COLUMN iam_user.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN iam_user.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN iam_user.created_by IS '创建主体';
COMMENT ON COLUMN iam_user.updated_by IS '最后更新主体';
COMMENT ON COLUMN iam_user.deleted_at IS '软删除时间；为空表示未删除';

ALTER TABLE iam_user ENABLE ROW LEVEL SECURITY;
ALTER TABLE iam_user FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_iam_user_tenant ON iam_user
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS iam_user;
DROP TABLE IF EXISTS department;
