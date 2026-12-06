-- product：产品（租户表）与 productKey 路由表（平台级路由表，ADR-0034），设计文档第 8.2、8.3 节。
-- 路由表的列级 GRANT 引用部署角色名，见 migrations.go 的 Go 迁移。
-- +goose Up
CREATE TABLE product (
    id                  uuid        NOT NULL,
    tenant_id           uuid        NOT NULL,
    product_key         text        NOT NULL,
    display_name        text        NOT NULL,
    description         text        NOT NULL DEFAULT '',
    category_id         uuid,
    node_type           text        NOT NULL,
    data_format         text        NOT NULL,
    state               text        NOT NULL DEFAULT 'developing',
    access_config       jsonb       NOT NULL,
    runtime_config      jsonb       NOT NULL,
    secret_cipher       bytea       NOT NULL,
    key_version         integer     NOT NULL,
    thing_model_version bigint      NOT NULL DEFAULT 0,
    publish_time        timestamptz,
    revision            bigint      NOT NULL DEFAULT 1,
    deleted_at          timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    created_by          text        NOT NULL,
    updated_by          text        NOT NULL,
    CONSTRAINT pk_product PRIMARY KEY (id),
    CONSTRAINT ck_product_product_key CHECK (product_key ~ '^[A-Za-z0-9]{8,32}$'),
    CONSTRAINT ck_product_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_product_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_product_node_type CHECK (node_type IN ('direct', 'gateway', 'sub_device', 'edge', 'video')),
    CONSTRAINT ck_product_data_format CHECK (data_format IN ('alink_json', 'raw')),
    CONSTRAINT ck_product_state CHECK (state IN ('developing', 'published')),
    CONSTRAINT ck_product_access_config CHECK (jsonb_typeof(access_config) = 'object'),
    CONSTRAINT ck_product_runtime_config CHECK (jsonb_typeof(runtime_config) = 'object'),
    CONSTRAINT ck_product_key_version CHECK (key_version >= 1),
    CONSTRAINT ck_product_thing_model_version CHECK (thing_model_version >= 0),
    CONSTRAINT ck_product_published CHECK (state <> 'published' OR thing_model_version > 0),
    CONSTRAINT ck_product_publish_time CHECK ((state = 'published') = (publish_time IS NOT NULL)),
    CONSTRAINT ck_product_revision CHECK (revision >= 1)
);

CREATE UNIQUE INDEX uk_product_product_key ON product (product_key);
CREATE INDEX idx_product_tenant_id_created_at ON product (tenant_id, created_at) WHERE deleted_at IS NULL;
CREATE INDEX idx_product_tenant_id_category_id ON product (tenant_id, category_id) WHERE deleted_at IS NULL;

COMMENT ON TABLE product IS '产品（租户级，启用 RLS）：一类设备的模型定义；软删除后保留产品行、路由行、草稿、版本、台账与 Topic 类（P4 删除 saga 清理）';
COMMENT ON COLUMN product.id IS '产品 ID（UUIDv7，应用生成），即 products/{product} 资源 ID';
COMMENT ON COLUMN product.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product.product_key IS '产品标识：平台生成的 11 位 base62，全平台唯一（全局唯一索引，含已删除行，永不复用），与路由表同事务写入';
COMMENT ON COLUMN product.display_name IS '显示名，1 到 64 个字符，租户内不要求唯一';
COMMENT ON COLUMN product.description IS '描述，空串表示未设置，不超过 256 个字符';
COMMENT ON COLUMN product.category_id IS '所属品类 ID（逻辑引用平台级表 product_category.id）；为空表示未指定；创建后不可修改';
COMMENT ON COLUMN product.node_type IS '节点类型：direct、gateway、sub_device、edge、video；创建后不可修改';
COMMENT ON COLUMN product.data_format IS '数据格式：alink_json、raw；创建后不可修改';
COMMENT ON COLUMN product.state IS '状态：developing 开发中、published 已发布（接入配置锁定、不能删除、Topic 类只能新增）';
COMMENT ON COLUMN product.access_config IS '接入配置（AccessConfig 的 protojson，已填默认值）；回读忽略未知字段并补齐默认值';
COMMENT ON COLUMN product.runtime_config IS '运行配置（RuntimeConfig 的 protojson，已填默认值）；回读忽略未知字段并补齐默认值';
COMMENT ON COLUMN product.secret_cipher IS 'productSecret 密文（pkg/crypto 信封加密，AAD 绑定租户、表、列与产品 ID）；明文只在重置与查看密钥的专用响应中出现';
COMMENT ON COLUMN product.key_version IS '加密 secret_cipher 所用的 DEK 版本';
COMMENT ON COLUMN product.thing_model_version IS '最新已发布的物模型版本号；0 表示尚未发布物模型';
COMMENT ON COLUMN product.publish_time IS '最近一次发布产品的时间；开发中为空';
COMMENT ON COLUMN product.revision IS '乐观锁版本号：产品更新、发布、物模型发布、Topic 类变更、重置密钥与删除时加 1；API etag 与 product.changed 的 revision 由其生成';
COMMENT ON COLUMN product.deleted_at IS '软删除时间；为空表示有效，非空的行不再出现在任何 API 中';
COMMENT ON COLUMN product.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product.created_by IS '创建主体（user:、app:、system: 前缀）';
COMMENT ON COLUMN product.updated_by IS '最后更新主体';

ALTER TABLE product ENABLE ROW LEVEL SECURITY;
ALTER TABLE product FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_tenant ON product
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE product_key_route (
    id              uuid        NOT NULL,
    product_key     text        NOT NULL,
    owner_tenant_id uuid        NOT NULL,
    product_id      uuid        NOT NULL,
    deleted_at      timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    created_by      text        NOT NULL,
    updated_by      text        NOT NULL,
    CONSTRAINT pk_product_key_route PRIMARY KEY (id),
    CONSTRAINT ck_product_key_route_product_key CHECK (product_key ~ '^[A-Za-z0-9]{8,32}$')
);

CREATE UNIQUE INDEX uk_product_key_route_product_key ON product_key_route (product_key);
CREATE UNIQUE INDEX uk_product_key_route_product_id ON product_key_route (product_id);
CREATE INDEX idx_product_key_route_owner_tenant_id ON product_key_route (owner_tenant_id);

COMMENT ON TABLE product_key_route IS 'productKey 路由表（平台级路由表，ADR-0034）：productKey 的全平台唯一约束与按 productKey 定位租户；只在创建、复制、删除产品的租户事务内写入，只被 InternalService 读取；删除只写墓碑，键永不复用';
COMMENT ON COLUMN product_key_route.id IS '路由记录 ID（UUIDv7）';
COMMENT ON COLUMN product_key_route.product_key IS '产品标识（全平台唯一，含墓碑行）';
COMMENT ON COLUMN product_key_route.owner_tenant_id IS '产品所属租户 ID；写入策略要求等于事务租户 app.tenant_id，创建后不可修改';
COMMENT ON COLUMN product_key_route.product_id IS '产品 ID（逻辑引用 product.id，全平台唯一）';
COMMENT ON COLUMN product_key_route.deleted_at IS '墓碑时间：非空表示产品已删除（不可撤销）；为空表示有效';
COMMENT ON COLUMN product_key_route.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product_key_route.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product_key_route.created_by IS '创建主体';
COMMENT ON COLUMN product_key_route.updated_by IS '最后更新主体';

-- 读取不受租户限制（InternalService 在租户未知时按 productKey 定位租户）；写入只能写自己租户的行（第 8.3 节）。
-- 插入后唯一允许的更新是写墓碑：只能更新尚无墓碑的行，且更新后必须带墓碑（墓碑不可撤销、不可改写）
ALTER TABLE product_key_route ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_key_route FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_key_route_read ON product_key_route FOR SELECT
    USING (true);
CREATE POLICY rls_product_key_route_insert ON product_key_route FOR INSERT
    WITH CHECK (owner_tenant_id = current_setting('app.tenant_id')::uuid);
CREATE POLICY rls_product_key_route_update ON product_key_route FOR UPDATE
    USING (owner_tenant_id = current_setting('app.tenant_id')::uuid AND deleted_at IS NULL)
    WITH CHECK (owner_tenant_id = current_setting('app.tenant_id')::uuid AND deleted_at IS NOT NULL);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS product_key_route;
DROP TABLE IF EXISTS product;
