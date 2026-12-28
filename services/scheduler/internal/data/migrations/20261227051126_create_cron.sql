-- +goose Up
-- 周期计划与一次性定时器分表。按角色生成的策略在下一步 Go 迁移中安装，期间应用账号不可访问。
CREATE TABLE cron_schedule (
    id             uuid NOT NULL,
    tenant_id      uuid NOT NULL,
    origin         text NOT NULL,
    owner          text NOT NULL,
    timer_key      text NOT NULL,
    shard          bigint NOT NULL,
    revision       bigint NOT NULL,
    state          text NOT NULL,
    start_at       timestamptz,
    scheduled_at   timestamptz,
    expression     text,
    time_zone      text,
    tzdb_version   text,
    misfire_policy text,
    payload        bytea,
    trace_parent   text,
    fault          text,
    blocked_at     timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text NOT NULL,
    updated_by     text NOT NULL,
    CONSTRAINT pk_cron_schedule PRIMARY KEY (id),
    CONSTRAINT ck_cron_schedule_shard CHECK (shard BETWEEN 0 AND 15),
    CONSTRAINT ck_cron_schedule_origin CHECK (
        (origin = 'business' AND owner IN ('rule', 'data')
            AND timer_key ~ '^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$')
        OR (origin = 'system' AND owner IN ('rule', 'alarm', 'data', 'notify')
            AND tenant_id = '00000000-0000-7000-8000-000000000001' AND timer_key = 'orphan_check')
    ),
    CONSTRAINT ck_cron_schedule_revision CHECK (revision > 0),
    CONSTRAINT ck_cron_schedule_state CHECK (
        (state = 'blocked' AND fault IS NOT NULL AND blocked_at IS NOT NULL)
        OR (state IN ('active', 'disabled') AND fault IS NULL AND blocked_at IS NULL)
    ),
    CONSTRAINT ck_cron_schedule_calendar CHECK (
        (state = 'disabled' AND scheduled_at IS NULL AND expression IS NULL AND time_zone IS NULL
            AND tzdb_version IS NULL AND misfire_policy IS NULL AND payload IS NULL AND trace_parent IS NULL)
        OR (state <> 'disabled' AND start_at IS NOT NULL AND scheduled_at IS NOT NULL
            AND expression IS NOT NULL AND octet_length(expression) BETWEEN 9 AND 128
            AND time_zone IS NOT NULL AND octet_length(time_zone) BETWEEN 1 AND 64
            AND tzdb_version IS NOT NULL AND octet_length(tzdb_version) BETWEEN 1 AND 32
            AND misfire_policy IS NOT NULL AND (misfire_policy = 'latest' OR (misfire_policy = 'skip' AND owner = 'rule'))
            AND payload IS NOT NULL AND octet_length(payload) <= 4096 AND char_length(trace_parent) <= 64)
    )
);

CREATE UNIQUE INDEX uk_cron_schedule_tenant_id_owner_origin_timer_key ON cron_schedule (tenant_id, owner, origin, timer_key);
CREATE INDEX idx_cron_schedule_shard_id ON cron_schedule (shard, id);
CREATE INDEX idx_cron_schedule_shard_blocked_at ON cron_schedule (shard, blocked_at) WHERE blocked_at IS NOT NULL;

COMMENT ON TABLE cron_schedule IS '周期计划及最高修订，停用墓碑常驻';
COMMENT ON COLUMN cron_schedule.id IS '行 ID（UUIDv7）';
COMMENT ON COLUMN cron_schedule.tenant_id IS '所属租户，作为 RLS 边界';
COMMENT ON COLUMN cron_schedule.origin IS 'business 业务定义，system 部署内置巡检';
COMMENT ON COLUMN cron_schedule.owner IS '已认证的登记方服务名';
COMMENT ON COLUMN cron_schedule.timer_key IS '业务 UUIDv7 或固定巡检键';
COMMENT ON COLUMN cron_schedule.shard IS '沿用定时器分片号，范围 0～15';
COMMENT ON COLUMN cron_schedule.revision IS '当前正修订号或停用水位';
COMMENT ON COLUMN cron_schedule.state IS 'active 活动，disabled 停用，blocked 阻塞';
COMMENT ON COLUMN cron_schedule.start_at IS '最近一次启用时刻，仅先停用墓碑可空';
COMMENT ON COLUMN cron_schedule.scheduled_at IS '当前修订登记时间，停用时为空';
COMMENT ON COLUMN cron_schedule.expression IS '五段分钟级表达式，停用时为空';
COMMENT ON COLUMN cron_schedule.time_zone IS 'IANA 地区名或 UTC，停用时为空';
COMMENT ON COLUMN cron_schedule.tzdb_version IS '固定的时区数据版本或 UTC，停用时为空';
COMMENT ON COLUMN cron_schedule.misfire_policy IS '漏点策略 skip 或 latest，停用时为空';
COMMENT ON COLUMN cron_schedule.payload IS '原始引用，最多 4096 字节，停用时为空';
COMMENT ON COLUMN cron_schedule.trace_parent IS '已采样的 W3C traceparent，未采样或停用时为空';
COMMENT ON COLUMN cron_schedule.fault IS '日历或序号阻塞原因，未阻塞时为空';
COMMENT ON COLUMN cron_schedule.blocked_at IS '阻塞发生时间，未阻塞时为空，供平台统计而不公开日历明细';
COMMENT ON COLUMN cron_schedule.created_at IS '创建时刻（微秒）';
COMMENT ON COLUMN cron_schedule.updated_at IS '最后更新时刻（微秒）';
COMMENT ON COLUMN cron_schedule.created_by IS '创建主体，服务按 system:服务名 记录';
COMMENT ON COLUMN cron_schedule.updated_by IS '更新主体，服务按 system:服务名 记录';

ALTER TABLE cron_schedule ENABLE ROW LEVEL SECURITY;
ALTER TABLE cron_schedule FORCE ROW LEVEL SECURITY;

CREATE TABLE cron_cursor (
    id                     uuid NOT NULL,
    tenant_id              uuid NOT NULL,
    schedule_id            uuid NOT NULL,
    shard                  bigint NOT NULL,
    last_seq               bigint NOT NULL,
    settled_seq            bigint NOT NULL,
    next_at                timestamptz,
    wake_at                timestamptz,
    pending_id             uuid,
    pending_seq            bigint,
    pending_revision       bigint,
    pending_fire_at        timestamptz,
    pending_scheduled_at   timestamptz,
    pending_decided_at     timestamptz,
    pending_payload        bytea,
    pending_trace_parent   text,
    pending_tzdb_version   text,
    pending_offset_seconds bigint,
    retry_at               timestamptz,
    attempts               bigint NOT NULL,
    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),
    created_by             text NOT NULL,
    updated_by             text NOT NULL,
    CONSTRAINT pk_cron_cursor PRIMARY KEY (id),
    CONSTRAINT ck_cron_cursor_shard CHECK (shard BETWEEN 0 AND 15),
    CONSTRAINT ck_cron_cursor_seq CHECK (settled_seq >= 0 AND settled_seq <= last_seq),
    CONSTRAINT ck_cron_cursor_wake CHECK (wake_at IS NOT DISTINCT FROM COALESCE(retry_at, next_at)),
    CONSTRAINT ck_cron_cursor_pending CHECK (
        (pending_id IS NULL AND settled_seq = last_seq AND pending_seq IS NULL AND pending_revision IS NULL
            AND pending_fire_at IS NULL AND pending_scheduled_at IS NULL AND pending_decided_at IS NULL
            AND pending_payload IS NULL AND pending_trace_parent IS NULL AND pending_tzdb_version IS NULL
            AND pending_offset_seconds IS NULL AND retry_at IS NULL AND attempts = 0)
        OR (pending_id IS NOT NULL AND pending_seq IS NOT NULL AND pending_seq BETWEEN 1 AND last_seq
            AND settled_seq = pending_seq - 1 AND pending_revision IS NOT NULL AND pending_revision > 0
            AND pending_fire_at IS NOT NULL AND pending_scheduled_at IS NOT NULL AND pending_decided_at IS NOT NULL
            AND pending_payload IS NOT NULL AND octet_length(pending_payload) <= 4096
            AND char_length(pending_trace_parent) <= 64 AND pending_tzdb_version IS NOT NULL
            AND pending_offset_seconds IS NOT NULL AND pending_offset_seconds BETWEEN -86399 AND 86399
            AND retry_at IS NOT NULL AND attempts >= 0)
    )
);

CREATE UNIQUE INDEX uk_cron_cursor_tenant_id_schedule_id ON cron_cursor (tenant_id, schedule_id);
CREATE INDEX idx_cron_cursor_shard_id ON cron_cursor (shard, id);
CREATE INDEX idx_cron_cursor_shard_wake_at_id ON cron_cursor (shard, wake_at, id) WHERE wake_at IS NOT NULL;
CREATE INDEX idx_cron_cursor_shard_pending_decided_at ON cron_cursor (shard, pending_decided_at) WHERE pending_decided_at IS NOT NULL;
CREATE INDEX idx_cron_cursor_shard_next_at ON cron_cursor (shard, next_at) WHERE next_at IS NOT NULL;

COMMENT ON TABLE cron_cursor IS '每键一行的持久进度和唯一待发快照，跨修订与月分区保留';
COMMENT ON COLUMN cron_cursor.id IS '行 ID（UUIDv7）';
COMMENT ON COLUMN cron_cursor.tenant_id IS '所属租户，作为 RLS 边界';
COMMENT ON COLUMN cron_cursor.schedule_id IS '关联同租户的 cron_schedule.id';
COMMENT ON COLUMN cron_cursor.shard IS '沿用定时器分片号，范围 0～15';
COMMENT ON COLUMN cron_cursor.last_seq IS '已分配最大序号，零表示尚未分配';
COMMENT ON COLUMN cron_cursor.settled_seq IS '可连续读取的最大终态序号，初始为零';
COMMENT ON COLUMN cron_cursor.next_at IS '下一未决定的计划时刻，非活动时为空';
COMMENT ON COLUMN cron_cursor.wake_at IS '下一次唤醒时刻，无待发且无下一计划时为空';
COMMENT ON COLUMN cron_cursor.pending_id IS '待发发生 ID，亦为消息 fire_id，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_seq IS '待发记录的正流水号，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_revision IS '待发快照的原修订，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_fire_at IS '待发快照的 UTC 计划点，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_scheduled_at IS '待发修订原登记时间，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_decided_at IS '待发决定提交前取样的时刻，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_payload IS '原始待发引用，最多 4096 字节，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_trace_parent IS '待发快照的 W3C traceparent，未采样或无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_tzdb_version IS '原时区数据版本，无待发时为空';
COMMENT ON COLUMN cron_cursor.pending_offset_seconds IS '计划点 UTC 偏移秒数，绝对值小于 86400，无待发时为空';
COMMENT ON COLUMN cron_cursor.retry_at IS '下次允许尝试投递的时刻，无待发时为空';
COMMENT ON COLUMN cron_cursor.attempts IS '当前快照累计失败次数，无待发时取零';
COMMENT ON COLUMN cron_cursor.created_at IS '创建时刻（微秒）';
COMMENT ON COLUMN cron_cursor.updated_at IS '最后更新时刻（微秒）';
COMMENT ON COLUMN cron_cursor.created_by IS '创建主体，服务按 system:服务名 记录';
COMMENT ON COLUMN cron_cursor.updated_by IS '更新主体，服务按 system:服务名 记录';

ALTER TABLE cron_cursor ENABLE ROW LEVEL SECURITY;
ALTER TABLE cron_cursor FORCE ROW LEVEL SECURITY;

CREATE TABLE cron_occurrence (
    id                 uuid NOT NULL,
    tenant_id          uuid NOT NULL,
    schedule_id        uuid NOT NULL,
    shard              bigint NOT NULL,
    seq                bigint NOT NULL,
    cron_revision      bigint NOT NULL,
    kind               text NOT NULL,
    tzdb_version       text NOT NULL,
    decided_at         timestamptz NOT NULL,
    fire_at            timestamptz,
    scheduled_at       timestamptz,
    published_at       timestamptz,
    utc_offset_seconds bigint,
    from_at            timestamptz,
    to_at              timestamptz,
    reason             text,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    created_by         text NOT NULL,
    updated_by         text NOT NULL,
    CONSTRAINT pk_cron_occurrence PRIMARY KEY (id, created_at),
    CONSTRAINT ck_cron_occurrence_shard CHECK (shard BETWEEN 0 AND 15),
    CONSTRAINT ck_cron_occurrence_seq CHECK (seq > 0 AND cron_revision > 0),
    CONSTRAINT ck_cron_occurrence_kind CHECK (
        (kind = 'published' AND fire_at IS NOT NULL AND scheduled_at IS NOT NULL AND published_at IS NOT NULL
            AND utc_offset_seconds IS NOT NULL AND utc_offset_seconds BETWEEN -86399 AND 86399
            AND from_at IS NULL AND to_at IS NULL AND reason IS NULL)
        OR (kind = 'gap' AND fire_at IS NULL AND scheduled_at IS NULL AND published_at IS NULL
            AND utc_offset_seconds IS NULL AND from_at IS NOT NULL AND to_at IS NOT NULL AND from_at < to_at
            AND reason IS NOT NULL AND reason IN ('skipped', 'coalesced', 'expired', 'replaced', 'disabled'))
    )
) PARTITION BY RANGE (created_at);

CREATE UNIQUE INDEX uk_cron_occurrence_tenant_id_schedule_id_seq_created_at ON cron_occurrence (tenant_id, schedule_id, seq, created_at);
CREATE INDEX idx_cron_occurrence_shard_created_at_id ON cron_occurrence (shard, created_at, id);

COMMENT ON TABLE cron_occurrence IS '按终态落库 UTC 月分区的周期发生流水，只追加已发布或确定跳过的记录';
COMMENT ON COLUMN cron_occurrence.id IS '记录 ID（UUIDv7），发布记录沿用发生 ID';
COMMENT ON COLUMN cron_occurrence.tenant_id IS '所属租户，作为 RLS 边界';
COMMENT ON COLUMN cron_occurrence.schedule_id IS '关联同租户的 cron_schedule.id';
COMMENT ON COLUMN cron_occurrence.shard IS '沿用定时器分片号，范围 0～15';
COMMENT ON COLUMN cron_occurrence.seq IS '同一业务键内跨修订的正流水号';
COMMENT ON COLUMN cron_occurrence.cron_revision IS '选择计划点或记录缺口时的正修订号';
COMMENT ON COLUMN cron_occurrence.kind IS 'published 已确认发布，gap 已确定缺口';
COMMENT ON COLUMN cron_occurrence.tzdb_version IS '本次时刻按此版本的时区数据决定';
COMMENT ON COLUMN cron_occurrence.decided_at IS '做出不可变决定的时刻';
COMMENT ON COLUMN cron_occurrence.fire_at IS '计划发生 UTC 时刻，缺口为空';
COMMENT ON COLUMN cron_occurrence.scheduled_at IS '原修订登记时刻，缺口为空';
COMMENT ON COLUMN cron_occurrence.published_at IS '实际取得 PubAck 的时刻，缺口为空';
COMMENT ON COLUMN cron_occurrence.utc_offset_seconds IS '计划点 UTC 偏移秒数，绝对值小于 86400，缺口为空';
COMMENT ON COLUMN cron_occurrence.from_at IS '缺口左界（含），发布记录为空';
COMMENT ON COLUMN cron_occurrence.to_at IS '缺口右界（不含），发布记录为空';
COMMENT ON COLUMN cron_occurrence.reason IS '跳过、合并、过期、替换或停用，发布记录为空';
COMMENT ON COLUMN cron_occurrence.created_at IS '创建时刻（微秒）';
COMMENT ON COLUMN cron_occurrence.updated_at IS '最后更新时刻（微秒）';
COMMENT ON COLUMN cron_occurrence.created_by IS '创建主体，服务按 system:服务名 记录';
COMMENT ON COLUMN cron_occurrence.updated_by IS '更新主体，服务按 system:服务名 记录';

ALTER TABLE cron_occurrence ENABLE ROW LEVEL SECURITY;
ALTER TABLE cron_occurrence FORCE ROW LEVEL SECURITY;

CREATE TABLE cron_capacity (
    id         uuid NOT NULL,
    tenant_id  uuid NOT NULL,
    owner      text NOT NULL,
    held       bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL,
    updated_by text NOT NULL,
    CONSTRAINT pk_cron_capacity PRIMARY KEY (id),
    CONSTRAINT ck_cron_capacity_owner CHECK (owner IN ('rule', 'data')),
    CONSTRAINT ck_cron_capacity_held CHECK (held >= 0)
);

CREATE UNIQUE INDEX uk_cron_capacity_tenant_id_owner ON cron_capacity (tenant_id, owner);

COMMENT ON TABLE cron_capacity IS '业务周期计划精确名额计数，不含固定巡检';
COMMENT ON COLUMN cron_capacity.id IS '行 ID（UUIDv7）';
COMMENT ON COLUMN cron_capacity.tenant_id IS '所属租户，作为 RLS 边界';
COMMENT ON COLUMN cron_capacity.owner IS '已认证的登记方服务名';
COMMENT ON COLUMN cron_capacity.held IS '活动、阻塞或尚有待发的键总数，非负';
COMMENT ON COLUMN cron_capacity.created_at IS '创建时刻（微秒）';
COMMENT ON COLUMN cron_capacity.updated_at IS '最后更新时刻（微秒）';
COMMENT ON COLUMN cron_capacity.created_by IS '创建主体，服务按 system:服务名 记录';
COMMENT ON COLUMN cron_capacity.updated_by IS '更新主体，服务按 system:服务名 记录';

ALTER TABLE cron_capacity ENABLE ROW LEVEL SECURITY;
ALTER TABLE cron_capacity FORCE ROW LEVEL SECURITY;

CREATE TABLE cron_request (
    id         uuid NOT NULL,
    tenant_id  uuid NOT NULL,
    owner      text NOT NULL,
    shard      bigint NOT NULL,
    method     text NOT NULL,
    request_id uuid NOT NULL,
    digest     bytea NOT NULL,
    response   bytea NOT NULL,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL,
    updated_by text NOT NULL,
    CONSTRAINT pk_cron_request PRIMARY KEY (id),
    CONSTRAINT ck_cron_request_shard CHECK (shard BETWEEN 0 AND 15),
    CONSTRAINT ck_cron_request_owner CHECK (owner IN ('rule', 'data')),
    CONSTRAINT ck_cron_request_method CHECK (method IN ('UpsertCron', 'DisableCron')),
    CONSTRAINT ck_cron_request_digest CHECK (octet_length(digest) = 32)
);

CREATE UNIQUE INDEX uk_cron_request_tenant_id_method_request_id ON cron_request (tenant_id, method, request_id);
CREATE INDEX idx_cron_request_shard_expires_at_id ON cron_request (shard, expires_at, id);

COMMENT ON TABLE cron_request IS '周期管理操作的请求幂等键及首次处理结果，保留 24 小时';
COMMENT ON COLUMN cron_request.id IS '行 ID（UUIDv7）';
COMMENT ON COLUMN cron_request.tenant_id IS '所属租户，作为 RLS 边界';
COMMENT ON COLUMN cron_request.owner IS '已认证的登记方服务名';
COMMENT ON COLUMN cron_request.shard IS '沿用定时器分片号，范围 0～15';
COMMENT ON COLUMN cron_request.method IS '周期变更方法 UpsertCron 或 DisableCron';
COMMENT ON COLUMN cron_request.request_id IS '内部客户端生成的幂等键 UUIDv4';
COMMENT ON COLUMN cron_request.digest IS '包含登记方的原请求 SHA-256 摘要，固定 32 字节';
COMMENT ON COLUMN cron_request.response IS '不含载荷的首次响应，事务内占位时为空字节';
COMMENT ON COLUMN cron_request.expires_at IS '可回收和重新占用的 UTC 时刻';
COMMENT ON COLUMN cron_request.created_at IS '创建时刻（微秒）';
COMMENT ON COLUMN cron_request.updated_at IS '最后更新时刻（微秒）';
COMMENT ON COLUMN cron_request.created_by IS '创建主体，服务按 system:服务名 记录';
COMMENT ON COLUMN cron_request.updated_by IS '更新主体，服务按 system:服务名 记录';

ALTER TABLE cron_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE cron_request FORCE ROW LEVEL SECURITY;

CREATE TABLE cron_inspection_progress (
    id             uuid NOT NULL,
    tenant_id      uuid NOT NULL,
    shard          bigint NOT NULL,
    lease_revision bigint NOT NULL,
    checked_until  timestamptz NOT NULL,
    orphan_count   bigint NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text NOT NULL,
    updated_by     text NOT NULL,
    CONSTRAINT pk_cron_inspection_progress PRIMARY KEY (id),
    CONSTRAINT ck_cron_inspection_progress_shard CHECK (shard BETWEEN 0 AND 15),
    CONSTRAINT ck_cron_inspection_progress_tenant CHECK (tenant_id = '00000000-0000-7000-8000-000000000001'),
    CONSTRAINT ck_cron_inspection_progress_progress CHECK (lease_revision > 0 AND orphan_count >= 0)
);

CREATE UNIQUE INDEX uk_cron_inspection_progress_tenant_id_shard ON cron_inspection_progress (tenant_id, shard);

COMMENT ON TABLE cron_inspection_progress IS '平台租户按分片保存最近一次已提交的孤儿巡检进度';
COMMENT ON COLUMN cron_inspection_progress.id IS '行 ID（UUIDv7）';
COMMENT ON COLUMN cron_inspection_progress.tenant_id IS '所属租户，作为 RLS 边界';
COMMENT ON COLUMN cron_inspection_progress.shard IS '沿用定时器分片号，范围 0～15';
COMMENT ON COLUMN cron_inspection_progress.lease_revision IS '当前分片租约的正代次';
COMMENT ON COLUMN cron_inspection_progress.checked_until IS '已检查流水时间上界，不含此刻';
COMMENT ON COLUMN cron_inspection_progress.orphan_count IS '上次确认的孤儿与计数异常合计，非负';
COMMENT ON COLUMN cron_inspection_progress.created_at IS '创建时刻（微秒）';
COMMENT ON COLUMN cron_inspection_progress.updated_at IS '最后更新时刻（微秒）';
COMMENT ON COLUMN cron_inspection_progress.created_by IS '创建主体，服务按 system:服务名 记录';
COMMENT ON COLUMN cron_inspection_progress.updated_by IS '更新主体，服务按 system:服务名 记录';

ALTER TABLE cron_inspection_progress ENABLE ROW LEVEL SECURITY;
ALTER TABLE cron_inspection_progress FORCE ROW LEVEL SECURITY;

-- +goose Down
-- 仅供本地与测试回退。生产环境保留全部墓碑与已决定的发布证据。
DROP TABLE IF EXISTS cron_inspection_progress;
DROP TABLE IF EXISTS cron_request;
DROP TABLE IF EXISTS cron_capacity;
DROP TABLE IF EXISTS cron_occurrence;
DROP TABLE IF EXISTS cron_cursor;
DROP TABLE IF EXISTS cron_schedule;
