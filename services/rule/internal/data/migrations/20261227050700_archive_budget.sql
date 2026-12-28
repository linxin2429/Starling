-- +goose Up
-- 仅 rule 库的归档队列启用。旧消息位置为空时继续只读查证，不猜测重建后流的位置。
ALTER TABLE mq_outbox
    ADD COLUMN rule_stream_epoch bigint,
    ADD COLUMN rule_stream_sequence bigint,
    ADD CONSTRAINT ck_mq_outbox_rule_position CHECK (
        (rule_stream_epoch IS NULL AND rule_stream_sequence IS NULL) OR
        (rule_stream_epoch IS NOT NULL AND rule_stream_sequence IS NOT NULL AND
            rule_stream_epoch > 0 AND rule_stream_sequence > 0 AND subject LIKE 'rule.exec.%')) NOT VALID;
COMMENT ON COLUMN mq_outbox.rule_stream_epoch IS '执行归档原流的创建时刻（Unix 纳秒）';
COMMENT ON COLUMN mq_outbox.rule_stream_sequence IS '执行归档原始传输 PubAck 序号';

ALTER TABLE rule_archive_pending
    ADD COLUMN stream_epoch bigint,
    ADD COLUMN stream_sequence bigint,
    ADD COLUMN replay_sequence bigint,
    ADD COLUMN replay_lease_until timestamptz,
    ADD COLUMN replay_approval bigint NOT NULL DEFAULT 0,
    ADD CONSTRAINT ck_rule_archive_pending_position CHECK (
        (stream_epoch IS NULL AND stream_sequence IS NULL AND replay_sequence IS NULL) OR
        (stream_epoch IS NOT NULL AND stream_sequence IS NOT NULL AND stream_epoch > 0 AND stream_sequence > 0
            AND (replay_sequence IS NULL OR replay_sequence > 0))) NOT VALID;
COMMENT ON COLUMN rule_archive_pending.stream_epoch IS '冻结的 RULE_EXEC 流创建时刻（Unix 纳秒），重建后禁止使用旧位置';
COMMENT ON COLUMN rule_archive_pending.stream_sequence IS '原始 PubAck 序号，旧记录无证据时只能查证';
COMMENT ON COLUMN rule_archive_pending.replay_sequence IS '同代最近一次补发 PubAck 序号';
COMMENT ON COLUMN rule_archive_pending.replay_approval IS '最近完整核查再次证实缺失时的补偿授权策略修订，否则为零';
COMMENT ON COLUMN rule_archive_pending.replay_lease_until IS '仅排斥同一键的补发租约，不阻塞其他记录核销';

ALTER TABLE rule_action
    ADD COLUMN material_cleared_at timestamptz,
    ADD COLUMN original_material_digest bytea;
COMMENT ON COLUMN rule_action.original_material_digest IS '替换为身份存根时保留的原始材料 SHA-256 摘要';
COMMENT ON COLUMN rule_action.material_cleared_at IS '敏感动作材料清除、替换为最小身份存根的时刻';
ALTER TABLE rule_quota ADD COLUMN pending_count bigint NOT NULL DEFAULT 0
    CONSTRAINT ck_rule_quota_pending_count CHECK (pending_count >= 0);
COMMENT ON COLUMN rule_quota.pending_count IS '归档未核销记录数，与字节预算在同一事务内调整';

-- +goose Down
ALTER TABLE rule_quota DROP COLUMN pending_count;
ALTER TABLE rule_action DROP COLUMN original_material_digest, DROP COLUMN material_cleared_at;
ALTER TABLE rule_archive_pending
    DROP CONSTRAINT ck_rule_archive_pending_position,
    DROP COLUMN replay_approval,
    DROP COLUMN replay_lease_until,
    DROP COLUMN replay_sequence,
    DROP COLUMN stream_sequence,
    DROP COLUMN stream_epoch;
ALTER TABLE mq_outbox
    DROP CONSTRAINT ck_mq_outbox_rule_position,
    DROP COLUMN rule_stream_sequence,
    DROP COLUMN rule_stream_epoch;
