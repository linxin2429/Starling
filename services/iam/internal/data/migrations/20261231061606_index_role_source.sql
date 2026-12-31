-- +goose NO TRANSACTION
-- +goose Up
-- PG-55：中断后检查 pg_index.indisvalid，重试前先移除无效索引。后续迁移再次核对目录。
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_role_binding_source ON role_binding (tenant_id, source_provider_id)
    WHERE source_provider_id IS NOT NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_role_binding_source;
