-- +goose Up
CREATE TABLE ota_tenant_usage (
    id                     uuid        NOT NULL,
    tenant_id              uuid        NOT NULL,
    firmware_storage_bytes bigint      NOT NULL DEFAULT 0,
    -- 计数由 CHECK 限定为 0～1000，按 OTA §8.5 使用 integer。
    -- squawk-ignore prefer-bigint-over-int
    package_count          integer     NOT NULL DEFAULT 0,
    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),
    created_by             text        NOT NULL,
    updated_by             text        NOT NULL,
    CONSTRAINT pk_ota_tenant_usage PRIMARY KEY (id),
    CONSTRAINT ck_ota_tenant_usage_counts CHECK (firmware_storage_bytes >= 0 AND package_count BETWEEN 0 AND 1000)
);

CREATE UNIQUE INDEX uk_ota_tenant_usage_tenant_id ON ota_tenant_usage (tenant_id);

COMMENT ON TABLE ota_tenant_usage IS '升级包的租户级用量与配额扣减计数';
COMMENT ON COLUMN ota_tenant_usage.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ota_tenant_usage.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN ota_tenant_usage.firmware_storage_bytes IS '已预留和已使用的固件总字节数，核对失败或软删除时归还';
COMMENT ON COLUMN ota_tenant_usage.package_count IS '占用名额的升级包总数，最多 1000 个';
COMMENT ON COLUMN ota_tenant_usage.created_at IS '创建时间';
COMMENT ON COLUMN ota_tenant_usage.updated_at IS '最后更新时间';
COMMENT ON COLUMN ota_tenant_usage.created_by IS '创建主体';
COMMENT ON COLUMN ota_tenant_usage.updated_by IS '最后更新主体';

ALTER TABLE ota_tenant_usage ENABLE ROW LEVEL SECURITY;
ALTER TABLE ota_tenant_usage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_ota_tenant_usage_tenant ON ota_tenant_usage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地和测试环境。
DROP TABLE IF EXISTS ota_tenant_usage;
