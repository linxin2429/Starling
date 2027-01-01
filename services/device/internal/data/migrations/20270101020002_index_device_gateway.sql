-- +goose NO TRANSACTION
-- +goose Up
-- 并发建索引中断后，先清理 INVALID 索引再重试（PG-55）。
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_device_tenant_id_gateway_id
    ON device (tenant_id, gateway_id, id)
    WHERE gateway_id IS NOT NULL AND deleted_at IS NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_device_tenant_id_gateway_id;
