-- +goose Up
ALTER TABLE notify_work
    ADD COLUMN blocked_by text,
    ADD COLUMN probe_at timestamptz,
    ADD CONSTRAINT ck_notify_work_dependency CHECK (
        (blocked_by IS NULL OR blocked_by IN ('IAM', 'ALARM', 'RULE', 'KMS'))
        AND (probe_at IS NULL OR blocked_by IS NOT NULL)
    ) NOT VALID;
COMMENT ON COLUMN notify_work.blocked_by IS '待办本轮未能取得的内部依赖。免打扰和额度等待始终为空';
COMMENT ON COLUMN notify_work.probe_at IS '同租户同依赖选出的下一次实际复核时刻，不延长原投递期限';

-- +goose Down
ALTER TABLE notify_work DROP CONSTRAINT ck_notify_work_dependency, DROP COLUMN probe_at, DROP COLUMN blocked_by;
