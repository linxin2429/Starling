-- +goose NO TRANSACTION

-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_notify_work_blocked
    ON notify_work (tenant_id, blocked_by, due_at, id)
    WHERE blocked_by IS NOT NULL AND finished_at IS NULL;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_notify_work_blocked;
