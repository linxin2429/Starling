-- product：品类与标准模板（平台级表，设计文档第 8.2、8.3 节）。
-- +goose Up
CREATE TABLE product_category (
    id                 uuid        NOT NULL,
    code               text        NOT NULL,
    display_name       text        NOT NULL,
    description        text        NOT NULL DEFAULT '',
    parent_id          uuid,
    sort_order         integer     NOT NULL DEFAULT 0,
    thing_model        text,
    thing_model_sha256 text,
    revision           bigint      NOT NULL DEFAULT 1,
    deleted_at         timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    created_by         text        NOT NULL,
    updated_by         text        NOT NULL,
    CONSTRAINT pk_product_category PRIMARY KEY (id),
    CONSTRAINT ck_product_category_code CHECK (code ~ '^[a-z][a-z0-9_]{1,63}$'),
    CONSTRAINT ck_product_category_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_product_category_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_product_category_parent_id CHECK (parent_id IS NULL OR parent_id <> id),
    CONSTRAINT ck_product_category_sort_order CHECK (sort_order BETWEEN 0 AND 100000),
    CONSTRAINT ck_product_category_thing_model CHECK ((thing_model IS NULL) = (thing_model_sha256 IS NULL)),
    CONSTRAINT ck_product_category_thing_model_size CHECK (octet_length(thing_model) <= 524288),
    CONSTRAINT ck_product_category_thing_model_sha256 CHECK (thing_model_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_product_category_revision CHECK (revision >= 1)
);

CREATE UNIQUE INDEX uk_product_category_code ON product_category (code);
CREATE INDEX idx_product_category_parent_id_sort_order ON product_category (parent_id, sort_order)
    WHERE deleted_at IS NULL;

COMMENT ON TABLE product_category IS '品类与标准模板（平台级表：不含 tenant_id、不启用 RLS，PG-27）；两级树；写入只来自 CategoryService 的写方法（操作者租户须为平台租户）与迁移种子；软删除，编码不复用';
COMMENT ON COLUMN product_category.id IS '品类 ID（UUIDv7，应用生成；迁移内置的品类为固定 ID），即 categories/{category} 资源 ID';
COMMENT ON COLUMN product_category.code IS '品类编码：全平台唯一（含已删除行，永不复用）、创建后不可修改';
COMMENT ON COLUMN product_category.display_name IS '显示名，1 到 64 个字符';
COMMENT ON COLUMN product_category.description IS '描述，空串表示未设置，不超过 256 个字符';
COMMENT ON COLUMN product_category.parent_id IS '上级品类 ID（逻辑引用 product_category.id）；为空表示顶级品类；只允许两级，创建后不可修改';
COMMENT ON COLUMN product_category.sort_order IS '同级排序，越小越靠前（0 到 100000）';
COMMENT ON COLUMN product_category.thing_model IS '标准模板：规范 TSL JSON 的字节原样存储（starling.tsl/v1，不超过 512 KiB）；为空表示没有标准模板';
COMMENT ON COLUMN product_category.thing_model_sha256 IS '标准模板规范字节的 SHA-256（小写十六进制），与 thing_model 同时为空或同时非空';
COMMENT ON COLUMN product_category.revision IS '乐观锁版本号，每次更新加 1；API etag 由其生成';
COMMENT ON COLUMN product_category.deleted_at IS '软删除时间；为空表示有效';
COMMENT ON COLUMN product_category.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product_category.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product_category.created_by IS '创建主体（user:、system: 前缀）';
COMMENT ON COLUMN product_category.updated_by IS '最后更新主体';

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS product_category;
