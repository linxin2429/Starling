-- pkg/mq 维护的基础设施表（PG-21）：不启用 RLS，不受业务表必备列约束。
-- 由各服务的 goose 迁移引用执行（outbox.SchemaUp），语句可重复执行。

CREATE TABLE IF NOT EXISTS mq_outbox (
    id              uuid        NOT NULL,
    tenant_id       uuid,
    subject         text        NOT NULL,
    ce_type         text        NOT NULL,
    headers         jsonb       NOT NULL DEFAULT '{}',
    payload         bytea       NOT NULL,
    attempts        integer     NOT NULL DEFAULT 0,
    last_error      text,
    next_attempt_at timestamptz,
    dead_at         timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    published_at    timestamptz,
    CONSTRAINT pk_mq_outbox PRIMARY KEY (id)
);

COMMENT ON TABLE mq_outbox IS '事务性发件箱：业务数据与待发布事件在同一事务中写入，由 outbox relay 发布到 NATS JetStream（pkg/mq 维护，基础设施表，不启用 RLS）';
COMMENT ON COLUMN mq_outbox.id IS '记录 ID，即事件 mid（UUIDv7，按时间有序），发布时作为 ce-id 与 Nats-Msg-Id';
COMMENT ON COLUMN mq_outbox.tenant_id IS '租户 ID（ce-tenant）；平台级事件为空';
COMMENT ON COLUMN mq_outbox.subject IS '发布目标 subject，例如 dom.device.device.deleted';
COMMENT ON COLUMN mq_outbox.ce_type IS '事件类型 ce-type，例如 iot.device.device.deleted.v1';
COMMENT ON COLUMN mq_outbox.headers IS '写入时构造的完整 NATS 消息头（CloudEvents 字段与 traceparent），JSON 对象：头名 → 取值数组';
COMMENT ON COLUMN mq_outbox.payload IS '消息体（protobuf 编码）';
COMMENT ON COLUMN mq_outbox.attempts IS '累计发布失败次数，决定重试退避，发布成功时不变；Requeue 放回时归零';
COMMENT ON COLUMN mq_outbox.last_error IS '最近一次发布失败的错误信息（截断到 1000 字符），从未失败时为空';
COMMENT ON COLUMN mq_outbox.next_attempt_at IS '发布失败后的下次重试时间（指数退避），早于该时间的记录不参与拉取；为空表示立即可发布';
COMMENT ON COLUMN mq_outbox.dead_at IS '被隔离的时间：永久错误（消息非法、超过大小上限、消息头损坏）或失败次数达到 max_attempts 时设置，不再自动重试，排查后用 outbox.Requeue 放回；为空表示未隔离';
COMMENT ON COLUMN mq_outbox.created_at IS '写入时间（取自 pkg/clock），用于计算 outbox 延迟';
COMMENT ON COLUMN mq_outbox.published_at IS '收到 PubAck 的时间；为空表示尚未发布，已发布记录保留 7 天后清理';

CREATE INDEX IF NOT EXISTS idx_mq_outbox_id ON mq_outbox (id) WHERE published_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_mq_outbox_published_at ON mq_outbox (published_at) WHERE published_at IS NOT NULL;
-- 优先 subject（outbox.priority_subjects）的探测与年龄统计按 subject 做索引范围扫描，代价与普通积压的大小无关（MQ-40）。
CREATE INDEX IF NOT EXISTS idx_mq_outbox_subject_id ON mq_outbox (subject, id)
    WHERE published_at IS NULL AND dead_at IS NULL;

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
