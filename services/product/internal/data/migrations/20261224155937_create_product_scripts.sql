-- +goose Up
-- 历史产品不回填草稿。首次保存前由应用返回 revision=1 的空草稿，首次写入使用 revision=2。
CREATE TABLE product_script_draft (
    id              uuid        NOT NULL,
    tenant_id       uuid        NOT NULL,
    product_id      uuid        NOT NULL,
    source          text        NOT NULL,
    source_sha256   text        NOT NULL,
    base_version    bigint      NOT NULL DEFAULT 0,
    revision        bigint      NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    created_by      text        NOT NULL,
    updated_by      text        NOT NULL,
    CONSTRAINT pk_product_script_draft PRIMARY KEY (id),
    CONSTRAINT ck_product_script_draft_source CHECK (octet_length(source) <= 131072),
    CONSTRAINT ck_product_script_draft_source_sha256 CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_product_script_draft_base_version CHECK (base_version >= 0),
    CONSTRAINT ck_product_script_draft_revision CHECK (revision >= 2)
);
CREATE UNIQUE INDEX uk_product_script_draft_tenant_id_product_id ON product_script_draft (tenant_id, product_id);

COMMENT ON TABLE product_script_draft IS '租户产品解析脚本的可编辑草稿，每产品至多一份';
COMMENT ON COLUMN product_script_draft.id IS '草稿 ID（UUIDv7）';
COMMENT ON COLUMN product_script_draft.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product_script_draft.product_id IS '所属产品 ID（逻辑引用 product.id）';
COMMENT ON COLUMN product_script_draft.source IS 'JavaScript 源码原始字节，最多 131072 字节，空串表示已清空';
COMMENT ON COLUMN product_script_draft.source_sha256 IS '源码的 SHA-256 摘要，64 位小写十六进制';
COMMENT ON COLUMN product_script_draft.base_version IS '最近发布或回溯使用的脚本版本号，0 表示从未发布';
COMMENT ON COLUMN product_script_draft.revision IS '乐观锁版本号，首次保存为 2，更新、发布与回溯时递增';
COMMENT ON COLUMN product_script_draft.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product_script_draft.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product_script_draft.created_by IS '创建主体';
COMMENT ON COLUMN product_script_draft.updated_by IS '最后更新主体';

ALTER TABLE product_script_draft ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_script_draft FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_script_draft_tenant ON product_script_draft
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE product_script_version (
    id                    uuid        NOT NULL,
    tenant_id             uuid        NOT NULL,
    product_id            uuid        NOT NULL,
    version               bigint      NOT NULL,
    source                text        NOT NULL,
    source_sha256         text        NOT NULL,
    description           text        NOT NULL DEFAULT '',
    has_raw_to_protocol   boolean     NOT NULL,
    has_protocol_to_raw   boolean     NOT NULL,
    has_transform_payload boolean     NOT NULL,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now(),
    created_by            text        NOT NULL,
    updated_by            text        NOT NULL,
    CONSTRAINT pk_product_script_version PRIMARY KEY (id),
    CONSTRAINT ck_product_script_version_version CHECK (version >= 1),
    CONSTRAINT ck_product_script_version_source CHECK (octet_length(source) BETWEEN 1 AND 131072),
    CONSTRAINT ck_product_script_version_source_sha256 CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_product_script_version_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_product_script_version_functions CHECK (
        has_raw_to_protocol OR has_protocol_to_raw OR has_transform_payload
    )
);
CREATE UNIQUE INDEX uk_product_script_version_tenant_id_product_id_version
    ON product_script_version (tenant_id, product_id, version);

COMMENT ON TABLE product_script_version IS '已发布解析脚本的不可变版本，按产品连续编号';
COMMENT ON COLUMN product_script_version.id IS '脚本版本 ID（UUIDv7），即 scriptVersions 资源 ID';
COMMENT ON COLUMN product_script_version.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product_script_version.product_id IS '所属产品 ID（逻辑引用 product.id）';
COMMENT ON COLUMN product_script_version.version IS '产品内版本号，从 1 递增';
COMMENT ON COLUMN product_script_version.source IS '发布时草稿中的 JavaScript 源码原始字节，最多 131072 字节';
COMMENT ON COLUMN product_script_version.source_sha256 IS '源码的 SHA-256 摘要，64 位小写十六进制';
COMMENT ON COLUMN product_script_version.description IS '发布说明，不超过 256 个字符';
COMMENT ON COLUMN product_script_version.has_raw_to_protocol IS '脚本已定义 rawDataToProtocol 入口';
COMMENT ON COLUMN product_script_version.has_protocol_to_raw IS '脚本已定义 protocolToRawData 入口';
COMMENT ON COLUMN product_script_version.has_transform_payload IS '脚本已定义 transformPayload 入口';
COMMENT ON COLUMN product_script_version.created_at IS '发布时间（UTC）';
COMMENT ON COLUMN product_script_version.updated_at IS '最后更新时间（同发布时间）';
COMMENT ON COLUMN product_script_version.created_by IS '发布主体';
COMMENT ON COLUMN product_script_version.updated_by IS '最后更新主体（同发布主体）';

ALTER TABLE product_script_version ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_script_version FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_script_version_tenant ON product_script_version
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

ALTER TABLE product
    ADD COLUMN script_version bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT ck_product_script_version CHECK (script_version >= 0) NOT VALID;
COMMENT ON COLUMN product.script_version IS '最新已发布的脚本版本号，0 表示从未发布';

ALTER TABLE product_topic_class
    ADD COLUMN is_script_enabled boolean NOT NULL DEFAULT false,
    ADD CONSTRAINT ck_product_topic_class_script_access
        CHECK (NOT is_script_enabled OR access IN ('pub', 'all')) NOT VALID;
COMMENT ON COLUMN product_topic_class.is_script_enabled IS '设备上行消息是否经最新脚本版本的 transformPayload 转换';
COMMENT ON TABLE product_topic_class IS '自定义 Topic 类的模板与设备权限，每产品不超过 50 个，产品已发布时只允许新增或开关脚本';
COMMENT ON COLUMN product_tenant_usage.tsl_bytes IS '物模型与脚本草稿、版本、物模型发布事件的存储 schema、每产品固定 4 KiB 的计费字节，含软删除且未清理的产品';

-- +goose Down
-- 仅用于自动化迁移测试，生产只前滚。
COMMENT ON COLUMN product_tenant_usage.tsl_bytes IS '物模型存储计费字节：草稿文档、版本文档与其 tsl.published 存储 schema、每产品固定 4 KiB（含软删除且未清理的产品，P4 saga 清理时退还）';
COMMENT ON TABLE product_topic_class IS '自定义 Topic 类（租户级，启用 RLS）：/{productKey}/${deviceName}/user/{path} 的模板与设备权限；每产品不超过 50 个；产品已发布时只能新增';
ALTER TABLE product_topic_class DROP COLUMN is_script_enabled;
ALTER TABLE product DROP COLUMN script_version;
DROP TABLE product_script_version;
DROP TABLE product_script_draft;
