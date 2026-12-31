-- +goose NO TRANSACTION
-- +goose Up
-- 仅用于恢复本次建到一半的分区索引，已挂载与有效的索引都不删除。
DROP INDEX CONCURRENTLY IF EXISTS public.idx_audit_log_part_tenant_id_received_at_id;
