-- +goose Up
CREATE TABLE timer (
    id           uuid        NOT NULL,
    tenant_id    uuid        NOT NULL,
    owner        text        NOT NULL,
    kind         text        NOT NULL,
    timer_key    text        NOT NULL,
    -- 分片仅取 0～15，由 CHECK 限界。按 scheduler 设计第 8.2 节使用 smallint，豁免 prefer-bigint-over-smallint（PG-57）。
    -- squawk-ignore prefer-bigint-over-smallint
    shard        smallint    NOT NULL,
    version      bigint      NOT NULL,
    state        text        NOT NULL,
    fire_id      uuid,
    fire_at      timestamptz,
    scheduled_at timestamptz,
    payload      bytea       NOT NULL DEFAULT '',
    trace_parent text,
    ended_at     timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    created_by   text        NOT NULL,
    updated_by   text        NOT NULL,
    CONSTRAINT pk_timer PRIMARY KEY (id),
    CONSTRAINT ck_timer_owner CHECK (owner ~ '^[a-z][a-z0-9_-]{0,31}$'),
    CONSTRAINT ck_timer_kind CHECK (kind ~ '^[a-z][a-z0-9_]{0,31}$'),
    CONSTRAINT ck_timer_timer_key CHECK (timer_key ~ '^[A-Za-z0-9_.:-]{1,128}$'),
    CONSTRAINT ck_timer_shard CHECK (shard BETWEEN 0 AND 15),
    CONSTRAINT ck_timer_version CHECK (version >= 0),
    CONSTRAINT ck_timer_state CHECK (state IN ('pending', 'fired', 'canceled')),
    CONSTRAINT ck_timer_payload CHECK (octet_length(payload) <= 4096),
    CONSTRAINT ck_timer_trace_parent CHECK (char_length(trace_parent) <= 64),
    CONSTRAINT ck_timer_lifecycle CHECK (
        (state = 'pending' AND fire_id IS NOT NULL AND fire_at IS NOT NULL
            AND scheduled_at IS NOT NULL AND ended_at IS NULL)
        OR (state <> 'pending' AND ended_at IS NOT NULL)
    )
) WITH (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 10000);

CREATE UNIQUE INDEX uk_timer_tenant_id_owner_kind_timer_key ON timer (tenant_id, owner, kind, timer_key);
CREATE INDEX idx_timer_shard_fire_at_id ON timer (shard, fire_at, id) WHERE state = 'pending';
CREATE INDEX idx_timer_shard_ended_at ON timer (shard, ended_at) WHERE state <> 'pending';
CREATE INDEX idx_timer_tenant_id_owner ON timer (tenant_id, owner) WHERE state = 'pending';

COMMENT ON TABLE timer IS '一次性定时器，按登记方和租户隔离，每个身份只保留最高版本，结束后保留 24 小时';
COMMENT ON COLUMN timer.id IS '行 ID（UUIDv7），同一身份覆盖时保持不变';
COMMENT ON COLUMN timer.tenant_id IS '登记方指定的所属租户，用于 RLS、配额和事件头';
COMMENT ON COLUMN timer.owner IS '登记服务，取自经过验证的服务主体签发者';
COMMENT ON COLUMN timer.kind IS '定时器种类，同时用于到期消息的 subject';
COMMENT ON COLUMN timer.timer_key IS '登记方定义的业务键';
COMMENT ON COLUMN timer.shard IS '对完整身份哈希得到的分片号（0～15）';
COMMENT ON COLUMN timer.version IS '当前最高版本，含取消指定的版本上限';
COMMENT ON COLUMN timer.state IS 'pending 待投递、fired 已确认、canceled 已取消';
COMMENT ON COLUMN timer.fire_id IS '本次登记的到期消息 ID（UUIDv7），取消直接创建的行为空';
COMMENT ON COLUMN timer.fire_at IS '计划到期时间（微秒），取消直接创建的行为空';
COMMENT ON COLUMN timer.scheduled_at IS '本次登记的时间，取消直接创建的行为空';
COMMENT ON COLUMN timer.payload IS '登记方的原始载荷，上限 4096 字节，取消时清空';
COMMENT ON COLUMN timer.trace_parent IS '登记时已采样的 W3C traceparent，未采样为空';
COMMENT ON COLUMN timer.ended_at IS '已结束行的保留期起点，待投递时为空';
COMMENT ON COLUMN timer.created_at IS '行创建时间';
COMMENT ON COLUMN timer.updated_at IS '最后更新时间';
COMMENT ON COLUMN timer.created_by IS '创建主体，system:登记服务';
COMMENT ON COLUMN timer.updated_by IS '更新主体，system:登记服务或 system:scheduler';

-- 下一步由 Go 迁移按实际角色建立策略。两次迁移之间先拒绝应用账号访问。
ALTER TABLE timer ENABLE ROW LEVEL SECURITY;
ALTER TABLE timer FORCE ROW LEVEL SECURITY;

-- +goose Down
-- 仅用于本地与测试环境（PG-50）。
DROP TABLE IF EXISTS timer;
