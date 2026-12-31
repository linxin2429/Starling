-- pkg/mq/telemetry 维护的基础设施表（PG-21）：不启用 RLS，不受业务表必备列约束。
-- 由数据服务与规则服务的迁移引用执行，语句可重复执行。

CREATE TABLE IF NOT EXISTS telemetry_reader (
    id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    reader text NOT NULL CHECK (reader ~ '^[a-z0-9-]{1,64}$'),
    log_partition bigint NOT NULL CHECK (log_partition BETWEEN 0 AND 511),
    stream_since timestamptz NOT NULL,
    start_seq bigint NOT NULL CHECK (start_seq >= 0),
    done_seq bigint NOT NULL CHECK (done_seq >= start_seq),
    holder uuid,
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    renewed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_telemetry_reader PRIMARY KEY (id)
);
CREATE UNIQUE INDEX IF NOT EXISTS uk_telemetry_reader_position ON telemetry_reader (source_epoch, reader, log_partition);
COMMENT ON TABLE telemetry_reader IS '遥测标准化日志的读者位置与分区归属（pkg/mq/telemetry 维护，基础设施表，不启用 RLS）';
COMMENT ON COLUMN telemetry_reader.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN telemetry_reader.source_epoch IS '来源代，与上行链路共用';
COMMENT ON COLUMN telemetry_reader.reader IS '读者名';
COMMENT ON COLUMN telemetry_reader.log_partition IS '日志分区';
COMMENT ON COLUMN telemetry_reader.stream_since IS '登记时标准化日志的创建时间，用于发现同名重建';
COMMENT ON COLUMN telemetry_reader.start_seq IS '登记时的起点，之前的帧不由该读者处理';
COMMENT ON COLUMN telemetry_reader.done_seq IS '已连续处理到的帧序号。有 telemetry_open 表时，位置以内仍可能有未决';
COMMENT ON COLUMN telemetry_reader.holder IS '当前持有的副本，空表示无人持有';
COMMENT ON COLUMN telemetry_reader.revision IS '归属版本，每次认领加一，提交时必须相同';
COMMENT ON COLUMN telemetry_reader.renewed_at IS '最近续租时间，以数据库时钟为准';
COMMENT ON COLUMN telemetry_reader.created_at IS '创建时间';
COMMENT ON COLUMN telemetry_reader.updated_at IS '最近更新时间';

CREATE TABLE IF NOT EXISTS telemetry_member (
    id uuid NOT NULL,
    reader text NOT NULL,
    seen_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_telemetry_member PRIMARY KEY (id)
);
CREATE INDEX IF NOT EXISTS idx_telemetry_member_seen ON telemetry_member (reader, seen_at);
COMMENT ON TABLE telemetry_member IS '在线的读者副本，用于均衡分区，离线记录定期删除（pkg/mq/telemetry 维护，基础设施表，不启用 RLS）';
COMMENT ON COLUMN telemetry_member.id IS '副本标识（UUIDv7），每次启动重新生成';
COMMENT ON COLUMN telemetry_member.reader IS '读者名';
COMMENT ON COLUMN telemetry_member.seen_at IS '最近心跳时间，以数据库时钟为准';
COMMENT ON COLUMN telemetry_member.created_at IS '创建时间';
COMMENT ON COLUMN telemetry_member.updated_at IS '最近更新时间';
