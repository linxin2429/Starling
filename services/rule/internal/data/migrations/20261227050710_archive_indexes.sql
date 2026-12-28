-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rule_action_trim ON rule_action (tenant_id, completed_at, id)
    WHERE material_cleared_at IS NULL AND completed_at IS NOT NULL
        AND kind NOT IN ('SIGNAL','MANAGED_SIGNAL') AND next_attempt_at IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rule_input_trim ON rule_input (tenant_id, created_at, id)
    WHERE frame_cipher IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rule_execution_trim ON rule_execution (tenant_id, completed_at, id)
    WHERE cursor_cipher IS NOT NULL AND completed_at IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rule_archive_gap_open ON rule_archive_gap (tenant_id, record_time, id)
    WHERE repaired_at IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rule_archive_pending_open ON rule_archive_pending (tenant_id, record_time, id)
    WHERE status <> 'MATCH';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rule_replay_trim ON rule_replay (tenant_id, updated_at, id)
    WHERE reason = 'MISSING' AND status <> 'PENDING' AND octet_length(payload) > 0;

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS idx_rule_replay_trim;
DROP INDEX CONCURRENTLY IF EXISTS idx_rule_archive_pending_open;
DROP INDEX CONCURRENTLY IF EXISTS idx_rule_archive_gap_open;
DROP INDEX CONCURRENTLY IF EXISTS idx_rule_execution_trim;
DROP INDEX CONCURRENTLY IF EXISTS idx_rule_input_trim;
DROP INDEX CONCURRENTLY IF EXISTS idx_rule_action_trim;
