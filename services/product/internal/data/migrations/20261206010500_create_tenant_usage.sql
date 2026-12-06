-- product：租户用量（配额的原子计数，PG-46；设计文档 D14、第 8.2 节）。
-- 首次使用时 INSERT … ON CONFLICT (tenant_id) DO NOTHING 建行；增加时产品数与字节数各用一条条件 UPDATE，
-- 与业务写入同一事务并放在事务的最后（D6）。
-- +goose Up
CREATE TABLE product_tenant_usage (
    id            uuid        NOT NULL,
    tenant_id     uuid        NOT NULL,
    product_count integer     NOT NULL DEFAULT 0,
    tsl_bytes     bigint      NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    created_by    text        NOT NULL,
    updated_by    text        NOT NULL,
    CONSTRAINT pk_product_tenant_usage PRIMARY KEY (id),
    CONSTRAINT ck_product_tenant_usage_counts CHECK (product_count >= 0 AND tsl_bytes >= 0)
);

CREATE UNIQUE INDEX uk_product_tenant_usage_tenant_id ON product_tenant_usage (tenant_id);

COMMENT ON TABLE product_tenant_usage IS '租户用量（租户级，启用 RLS）：每租户一行，产品数与物模型存储计费字节的原子计数（条件 UPDATE，没有返回行即超额）';
COMMENT ON COLUMN product_tenant_usage.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN product_tenant_usage.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product_tenant_usage.product_count IS '未删除的产品数（创建与复制加 1，删除减 1）';
COMMENT ON COLUMN product_tenant_usage.tsl_bytes IS '物模型存储计费字节：草稿文档、版本文档与其 tsl.published 存储 schema、每产品固定 4 KiB（含软删除且未清理的产品，P4 saga 清理时退还）';
COMMENT ON COLUMN product_tenant_usage.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product_tenant_usage.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product_tenant_usage.created_by IS '创建主体';
COMMENT ON COLUMN product_tenant_usage.updated_by IS '最后更新主体';

ALTER TABLE product_tenant_usage ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_tenant_usage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_tenant_usage_tenant ON product_tenant_usage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS product_tenant_usage;
