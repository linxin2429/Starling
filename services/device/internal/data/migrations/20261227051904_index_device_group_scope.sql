-- 规则快照按租户和主键分页。并发建索引失败后须先清理残留的 INVALID 索引。
-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_device_group_tenant_id_id ON device_group (tenant_id, id) WHERE deleted_at IS NULL;

-- +goose Down
-- 仅用于本地和测试环境（PG-50）。
DROP INDEX CONCURRENTLY IF EXISTS idx_device_group_tenant_id_id;
