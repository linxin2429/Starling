-- +goose Up
ALTER TABLE mq_outbox VALIDATE CONSTRAINT ck_mq_outbox_rule_position;
ALTER TABLE rule_archive_pending VALIDATE CONSTRAINT ck_rule_archive_pending_position;

-- +goose Down
-- 约束随归档位置列一并回滚。
SELECT 1;
