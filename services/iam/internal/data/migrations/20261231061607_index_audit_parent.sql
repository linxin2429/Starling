-- +goose Up
-- PG-54：分区父表不支持并发建索引，ON ONLY 不扫描子分区。子表在下一步逐张并发建索引后挂入。
-- squawk-ignore require-concurrent-index-creation
CREATE INDEX idx_audit_log_tenant_id_received_at_id ON ONLY audit_log (tenant_id, received_at, id);

-- +goose Down
DROP INDEX IF EXISTS idx_audit_log_tenant_id_received_at_id;
