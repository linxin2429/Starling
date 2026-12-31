-- pkg/mq/telemetry 维护的基础设施表（PG-21）：不启用 RLS，不受业务表必备列约束。
-- 由数据服务的迁移引用执行，语句可重复执行。

CREATE TABLE IF NOT EXISTS telemetry_open (
    id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    reader text NOT NULL,
    log_partition bigint NOT NULL CHECK (log_partition BETWEEN 0 AND 511),
    frame_seq bigint NOT NULL CHECK (frame_seq > 0),
    state text NOT NULL CHECK (state IN ('trying', 'open', 'closed')),
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    retry_seq bigint NOT NULL DEFAULT 0 CHECK (retry_seq >= 0),
    tenants uuid[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_telemetry_open PRIMARY KEY (id)
);
CREATE UNIQUE INDEX IF NOT EXISTS uk_telemetry_open_frame ON telemetry_open (source_epoch, reader, log_partition, frame_seq);
CREATE INDEX IF NOT EXISTS idx_telemetry_open_pending ON telemetry_open (source_epoch, reader, log_partition, frame_seq)
    WHERE state = 'open';
CREATE INDEX IF NOT EXISTS idx_telemetry_open_closed ON telemetry_open (updated_at) WHERE state <> 'open';
COMMENT ON TABLE telemetry_open IS '遥测帧中转存重试、还没有结论的记录，只含标识，不含业务内容（pkg/mq/telemetry 维护，基础设施表，不启用 RLS）';
COMMENT ON COLUMN telemetry_open.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN telemetry_open.source_epoch IS '来源代';
COMMENT ON COLUMN telemetry_open.reader IS '读者名';
COMMENT ON COLUMN telemetry_open.log_partition IS '日志分区';
COMMENT ON COLUMN telemetry_open.frame_seq IS '标准化帧序号';
COMMENT ON COLUMN telemetry_open.state IS 'trying 表示重试早于登记，open 阻止窗口就绪，closed 是已有结论的标记，之后的登记不再打开它';
COMMENT ON COLUMN telemetry_open.attempts IS '已尝试次数，尝试前先加一';
COMMENT ON COLUMN telemetry_open.retry_seq IS '重试流中的序号，用于发现重试消息丢失';
COMMENT ON COLUMN telemetry_open.tenants IS '涉及的租户，用于登记覆盖缺口';
COMMENT ON COLUMN telemetry_open.created_at IS '登记时间';
COMMENT ON COLUMN telemetry_open.updated_at IS '最近更新时间';
