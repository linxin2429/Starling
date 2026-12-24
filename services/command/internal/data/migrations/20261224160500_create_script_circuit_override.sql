-- 透传脚本熔断人工干预（command 设计第 8.2 节）。
-- +goose Up
CREATE TABLE script_circuit_override (
    id                   uuid NOT NULL,
    tenant_id            uuid NOT NULL,
    product_id           uuid NOT NULL,
    script_version       bigint NOT NULL,
    action               text NOT NULL,
    revision             bigint NOT NULL,
    created_at           timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL,
    created_by           text NOT NULL,
    updated_by           text NOT NULL,
    CONSTRAINT pk_script_circuit_override PRIMARY KEY (id),
    CONSTRAINT ck_script_circuit_override_version CHECK (script_version > 0 AND revision >= 1),
    CONSTRAINT ck_script_circuit_override_action CHECK (action IN ('open', 'reset')),
    CONSTRAINT ck_script_circuit_override_actor CHECK (octet_length(created_by) <= 128 AND octet_length(updated_by) <= 128)
);

CREATE UNIQUE INDEX uk_script_circuit_override ON script_circuit_override (tenant_id, product_id);

COMMENT ON TABLE script_circuit_override IS '透传脚本熔断人工干预（租户级，启用 RLS）';
COMMENT ON COLUMN script_circuit_override.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN script_circuit_override.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN script_circuit_override.product_id IS '目标产品 ID';
COMMENT ON COLUMN script_circuit_override.script_version IS '目标已发布的脚本版本';
COMMENT ON COLUMN script_circuit_override.action IS '打开 open 或重置 reset';
COMMENT ON COLUMN script_circuit_override.revision IS '干预版本，每次写入递增';
COMMENT ON COLUMN script_circuit_override.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN script_circuit_override.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN script_circuit_override.created_by IS '创建者主体标识';
COMMENT ON COLUMN script_circuit_override.updated_by IS '最近修改者主体标识';

ALTER TABLE script_circuit_override ENABLE ROW LEVEL SECURITY;
ALTER TABLE script_circuit_override FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_script_circuit_override_tenant ON script_circuit_override
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 本地和测试环境回退，生产只前滚。
DROP TABLE IF EXISTS script_circuit_override;
