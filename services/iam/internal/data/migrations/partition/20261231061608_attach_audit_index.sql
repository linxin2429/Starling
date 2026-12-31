-- +goose NO TRANSACTION
-- +goose Up
ALTER INDEX public.idx_audit_log_tenant_id_received_at_id
    ATTACH PARTITION public.idx_audit_log_part_tenant_id_received_at_id;
