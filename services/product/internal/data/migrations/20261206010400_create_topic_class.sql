-- product：自定义 Topic 类（租户表，设计文档第 8.2 节；规则见设备协议 §3.3，由 protocol/topic 校验）。
-- +goose Up
CREATE TABLE product_topic_class (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    product_id  uuid        NOT NULL,
    path        text        NOT NULL,
    access      text        NOT NULL,
    description text        NOT NULL DEFAULT '',
    revision    bigint      NOT NULL DEFAULT 1,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    created_by  text        NOT NULL,
    updated_by  text        NOT NULL,
    CONSTRAINT pk_product_topic_class PRIMARY KEY (id),
    CONSTRAINT ck_product_topic_class_path CHECK (
        octet_length(path) <= 150
        AND path ~ '^([A-Za-z0-9_-]{1,64}|\+|#)(/([A-Za-z0-9_-]{1,64}|\+|#)){0,4}$'
    ),
    CONSTRAINT ck_product_topic_class_access CHECK (access IN ('pub', 'sub', 'all')),
    CONSTRAINT ck_product_topic_class_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_product_topic_class_revision CHECK (revision >= 1)
);

CREATE UNIQUE INDEX uk_product_topic_class_tenant_id_product_id_path
    ON product_topic_class (tenant_id, product_id, path);

COMMENT ON TABLE product_topic_class IS '自定义 Topic 类（租户级，启用 RLS）：/{productKey}/${deviceName}/user/{path} 的模板与设备权限；每产品不超过 50 个；产品已发布时只能新增';
COMMENT ON COLUMN product_topic_class.id IS 'Topic 类 ID（UUIDv7），即 topicClasses/{topic_class} 资源 ID';
COMMENT ON COLUMN product_topic_class.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product_topic_class.product_id IS '产品 ID（逻辑引用 product.id）';
COMMENT ON COLUMN product_topic_class.path IS '/user/ 之后的部分：1 到 5 级，每级 [A-Za-z0-9_-]{1,64}，总长不超过 150 字节；+ 与末级 # 只用于 sub；创建后不可修改';
COMMENT ON COLUMN product_topic_class.access IS '设备权限：pub 发布、sub 订阅、all 发布与订阅';
COMMENT ON COLUMN product_topic_class.description IS '描述，空串表示未设置，不超过 256 个字符';
COMMENT ON COLUMN product_topic_class.revision IS '乐观锁版本号，每次更新加 1；API etag 由其生成';
COMMENT ON COLUMN product_topic_class.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product_topic_class.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product_topic_class.created_by IS '创建主体';
COMMENT ON COLUMN product_topic_class.updated_by IS '最后更新主体';

ALTER TABLE product_topic_class ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_topic_class FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_topic_class_tenant ON product_topic_class
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS product_topic_class;
