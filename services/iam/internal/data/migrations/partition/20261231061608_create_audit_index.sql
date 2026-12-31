-- +goose NO TRANSACTION
-- +goose Up
-- 迁移从目录核对分区名后将 audit_log_part 替换为实际表名，单条语句独立执行。
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_audit_log_part_tenant_id_received_at_id
    ON public.audit_log_part (tenant_id, received_at, id);
