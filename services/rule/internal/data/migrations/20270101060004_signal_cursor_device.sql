-- +goose NO TRANSACTION
-- +goose Up
-- PG-55：中断后残留的无效索引须先删除再重试。不加 IF NOT EXISTS，重试时直接报错，不会跳过残留索引。
-- squawk-ignore prefer-robust-stmts
CREATE INDEX CONCURRENTLY idx_rule_signal_cursor_tenant_id_object_id ON rule_signal_cursor (tenant_id, object_id);

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_rule_signal_cursor_tenant_id_object_id;
