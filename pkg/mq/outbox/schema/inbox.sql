CREATE TABLE IF NOT EXISTS mq_inbox (
    consumer     text        NOT NULL,
    mid          uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_mq_inbox PRIMARY KEY (consumer, mid)
);

COMMENT ON TABLE mq_inbox IS '消费去重记录：同一 consumer 对同一 mid 只处理一次（pkg/mq 维护，基础设施表，不启用 RLS）';
COMMENT ON COLUMN mq_inbox.consumer IS '消费者 durable 名';
COMMENT ON COLUMN mq_inbox.mid IS '消息 ID（ce-id）';
COMMENT ON COLUMN mq_inbox.processed_at IS '处理完成时间，用于按保留期（至少 30 天）清理';

CREATE INDEX IF NOT EXISTS idx_mq_inbox_processed_at ON mq_inbox (processed_at);
