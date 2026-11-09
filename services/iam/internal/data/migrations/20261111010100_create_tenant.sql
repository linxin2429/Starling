-- iam：租户（平台级）、租户设置与租户数据密钥（设计文档第 8.2 节）。
-- +goose Up
CREATE TABLE tenant (
    id                  uuid        NOT NULL,
    code                text        NOT NULL,
    display_name        text        NOT NULL,
    state               text        NOT NULL DEFAULT 'active',
    plan_code           text        NOT NULL,
    storage_tier        text        NOT NULL,
    feature_overrides   jsonb       NOT NULL DEFAULT '{}',
    is_platform         boolean     NOT NULL DEFAULT false,
    disabled_at         timestamptz,
    sessions_not_before timestamptz,
    revision            bigint      NOT NULL DEFAULT 1,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    created_by          text        NOT NULL,
    updated_by          text        NOT NULL,
    CONSTRAINT pk_tenant PRIMARY KEY (id),
    CONSTRAINT ck_tenant_code CHECK (code ~ '^[a-z][a-z0-9-]{1,31}$'),
    CONSTRAINT ck_tenant_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_tenant_state CHECK (state IN ('active', 'disabled')),
    CONSTRAINT ck_tenant_plan_code CHECK (plan_code ~ '^[a-z][a-z0-9_]{1,31}$'),
    CONSTRAINT ck_tenant_storage_tier CHECK (storage_tier IN ('d30', 'd90', 'd365', 'd1095')),
    CONSTRAINT ck_tenant_feature_overrides CHECK (jsonb_typeof(feature_overrides) = 'object')
);

CREATE UNIQUE INDEX uk_tenant_code ON tenant (code);
CREATE UNIQUE INDEX uk_tenant_is_platform ON tenant (is_platform) WHERE is_platform;
CREATE INDEX idx_tenant_created_at ON tenant (created_at);

COMMENT ON TABLE tenant IS '租户（平台级表：不含 tenant_id、不启用 RLS，PG-27）；只由 TenantService、iam bootstrap 与创建租户事务写入，租户行永不物理删除';
COMMENT ON COLUMN tenant.id IS '租户 ID（UUIDv7，应用生成）；平台租户为固定 ID 00000000-0000-7000-8000-000000000001';
COMMENT ON COLUMN tenant.code IS '租户编码：全平台唯一、创建后不可修改、不复用，登录时用于定位租户；platform 为平台租户保留';
COMMENT ON COLUMN tenant.display_name IS '显示名，1 到 64 个字符';
COMMENT ON COLUMN tenant.state IS '状态：active 正常、disabled 已停用（注销中等状态随 P4 增加）';
COMMENT ON COLUMN tenant.plan_code IS '套餐编码（平台目录 plans.yaml 定义）';
COMMENT ON COLUMN tenant.storage_tier IS '设备数据保留档位：d30、d90、d365、d1095（data 服务据此路由 TDengine 档位库）';
COMMENT ON COLUMN tenant.feature_overrides IS '功能开关覆盖：功能编码 → 是否开通（JSON 对象，≤ 50 项，应用校验）；未出现的功能沿用套餐默认值';
COMMENT ON COLUMN tenant.is_platform IS '是否为平台租户（全平台恰好一个）';
COMMENT ON COLUMN tenant.disabled_at IS '最近一次停用的时间；为空表示从未停用或已重新启用';
COMMENT ON COLUMN tenant.sessions_not_before IS '会话下限时间：早于该时间建立的会话不能再刷新（停用时设置，重新启用后仍然有效）；为空表示不限制';
COMMENT ON COLUMN tenant.revision IS '乐观锁版本号，每次更新加 1；API etag 与租户事件的 aggregate_version 由其生成';
COMMENT ON COLUMN tenant.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN tenant.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN tenant.created_by IS '创建主体（user:、system: 前缀）';
COMMENT ON COLUMN tenant.updated_by IS '最后更新主体';

CREATE TABLE tenant_setting (
    id               uuid        NOT NULL,
    tenant_id        uuid        NOT NULL,
    perm_version     bigint      NOT NULL DEFAULT 1,
    org_tree_version bigint      NOT NULL DEFAULT 1,
    catalog_version  integer     NOT NULL,
    security_policy  jsonb       NOT NULL DEFAULT '{}',
    revision         bigint      NOT NULL DEFAULT 1,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    created_by       text        NOT NULL,
    updated_by       text        NOT NULL,
    CONSTRAINT pk_tenant_setting PRIMARY KEY (id),
    CONSTRAINT ck_tenant_setting_perm_version CHECK (perm_version >= 1),
    CONSTRAINT ck_tenant_setting_org_tree_version CHECK (org_tree_version >= 1),
    CONSTRAINT ck_tenant_setting_catalog_version CHECK (catalog_version >= 0),
    CONSTRAINT ck_tenant_setting_security_policy CHECK (jsonb_typeof(security_policy) = 'object')
);

CREATE UNIQUE INDEX uk_tenant_setting_tenant_id ON tenant_setting (tenant_id);

COMMENT ON TABLE tenant_setting IS '租户设置（每租户一行）：安全策略与三类版本中的两个租户级版本；递增版本与「有效管理员集合」变化的事务先对本行 FOR UPDATE（租户级串行，设计文档第 5.3 节）';
COMMENT ON COLUMN tenant_setting.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN tenant_setting.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN tenant_setting.perm_version IS '租户权限版本（令牌 pv）：角色权限 / 数据范围变化、删除角色、目录升级时加 1';
COMMENT ON COLUMN tenant_setting.org_tree_version IS '部门树版本：部门创建、移动、删除时加 1，只用于部门展开缓存失效，不使令牌失效';
COMMENT ON COLUMN tenant_setting.catalog_version IS '已同步到本租户的平台目录版本（内置角色模板），只增不减';
COMMENT ON COLUMN tenant_setting.security_policy IS '安全策略（SecurityPolicy 的 protojson，≤ 16 KiB，应用校验）；缺失的字段取平台默认值';
COMMENT ON COLUMN tenant_setting.revision IS '乐观锁版本号（安全策略的 etag），每次修改安全策略加 1';
COMMENT ON COLUMN tenant_setting.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN tenant_setting.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN tenant_setting.created_by IS '创建主体';
COMMENT ON COLUMN tenant_setting.updated_by IS '最后更新主体';

ALTER TABLE tenant_setting ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_setting FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_tenant_setting_tenant ON tenant_setting
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE tenant_data_key (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    version     integer     NOT NULL,
    wrapped     bytea       NOT NULL,
    kek_version integer     NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    created_by  text        NOT NULL,
    updated_by  text        NOT NULL,
    CONSTRAINT pk_tenant_data_key PRIMARY KEY (id),
    CONSTRAINT ck_tenant_data_key_version CHECK (version >= 1),
    CONSTRAINT ck_tenant_data_key_kek_version CHECK (kek_version >= 1)
);

CREATE UNIQUE INDEX uk_tenant_data_key_tenant_id_version ON tenant_data_key (tenant_id, version);
CREATE INDEX idx_tenant_data_key_kek_version ON tenant_data_key (kek_version);

COMMENT ON TABLE tenant_data_key IS '租户数据密钥（pkg/crypto DEKStore）：被 KEK 包装的 DEK；由独立连接池 db_dek 读写，绝不加入业务事务（设计文档第 8.3 节）';
COMMENT ON COLUMN tenant_data_key.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN tenant_data_key.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN tenant_data_key.version IS '租户内的 DEK 版本号，从 1 递增，写入字段密文头';
COMMENT ON COLUMN tenant_data_key.wrapped IS 'KMS 用 KEK 加密后的数据密钥';
COMMENT ON COLUMN tenant_data_key.kek_version IS '包装所用的 KEK 版本号；KEK 轮换后 iam dek rewrap 据此找出待重新包装的记录';
COMMENT ON COLUMN tenant_data_key.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN tenant_data_key.updated_at IS '最后更新时间（UTC，重新包装时更新）';
COMMENT ON COLUMN tenant_data_key.created_by IS '创建主体';
COMMENT ON COLUMN tenant_data_key.updated_by IS '最后更新主体';

-- 平台策略 rls_tenant_data_key_platform 与平台账号授权依赖部署的角色名，见 Go 迁移 20261111019000（migrations.go）。
ALTER TABLE tenant_data_key ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_data_key FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_tenant_data_key_tenant ON tenant_data_key
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS tenant_data_key;
DROP TABLE IF EXISTS tenant_setting;
DROP TABLE IF EXISTS tenant;
