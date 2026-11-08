-- 集成测试用迁移：设备表（租户表，RLS 策略由 Go 迁移 20261108000002 通过 db.EnableRLS 生成）。
-- +goose Up
CREATE TABLE device (
    id         uuid        NOT NULL,
    tenant_id  uuid        NOT NULL,
    product_id uuid        NOT NULL,
    name       text        NOT NULL,
    revision   bigint      NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text        NOT NULL,
    updated_by text        NOT NULL,
    CONSTRAINT pk_device PRIMARY KEY (id),
    CONSTRAINT ck_device_name CHECK (char_length(name) BETWEEN 1 AND 64)
);

CREATE UNIQUE INDEX uk_device_product_id_name ON device (product_id, name);
CREATE INDEX idx_device_tenant_id ON device (tenant_id);

COMMENT ON TABLE device IS '设备（集成测试用，租户级，启用 RLS）';
COMMENT ON COLUMN device.id IS '设备 ID（UUIDv7）';
COMMENT ON COLUMN device.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device.product_id IS '所属产品 ID';
COMMENT ON COLUMN device.name IS '设备名，产品内唯一，1 到 64 个字符';
COMMENT ON COLUMN device.revision IS '乐观锁版本号';
COMMENT ON COLUMN device.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device.created_by IS '创建主体';
COMMENT ON COLUMN device.updated_by IS '最后更新主体';

-- +goose Down
DROP TABLE IF EXISTS device;
