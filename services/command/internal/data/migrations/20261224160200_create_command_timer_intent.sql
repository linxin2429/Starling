-- 指令定时器待办意图（command 设计第 8.2 节）。
-- +goose Up
CREATE TABLE command_timer_intent (
    id                   uuid NOT NULL,
    tenant_id            uuid NOT NULL,
    operation            text NOT NULL,
    kind                 text NOT NULL,
    timer_key            text NOT NULL,
    version              bigint NOT NULL,
    fire_at              timestamptz,
    attempts             bigint NOT NULL,
    next_attempt_at      timestamptz NOT NULL,
    last_error           text,
    quarantined_at       timestamptz,
    created_at           timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL,
    created_by           text NOT NULL,
    updated_by           text NOT NULL,
    CONSTRAINT pk_command_timer_intent PRIMARY KEY (id),
    CONSTRAINT ck_command_timer_intent_operation CHECK ((operation = 'schedule' AND fire_at IS NOT NULL) OR (operation = 'cancel' AND fire_at IS NULL)),
    CONSTRAINT ck_command_timer_intent_kind CHECK (kind IN ('rrpc', 'expire', 'retry', 'resend')),
    CONSTRAINT ck_command_timer_intent_timer_key CHECK (octet_length(timer_key) BETWEEN 1 AND 128),
    CONSTRAINT ck_command_timer_intent_counts CHECK (version >= 0 AND attempts >= 0),
    CONSTRAINT ck_command_timer_intent_last_error CHECK (octet_length(last_error) <= 256),
    CONSTRAINT ck_command_timer_intent_actor CHECK (octet_length(created_by) <= 128 AND octet_length(updated_by) <= 128)
) WITH (autovacuum_vacuum_scale_factor = 0.02);

CREATE UNIQUE INDEX uk_command_timer_intent ON command_timer_intent (tenant_id, kind, timer_key, version, operation);
CREATE INDEX idx_command_timer_intent_next_attempt_at ON command_timer_intent (next_attempt_at, id) WHERE quarantined_at IS NULL AND kind <> 'retry';
CREATE INDEX idx_command_timer_intent_tenant_id_next_attempt_at ON command_timer_intent (tenant_id, next_attempt_at, id) WHERE quarantined_at IS NULL AND kind = 'retry';

COMMENT ON TABLE command_timer_intent IS '指令定时器待办意图（租户级，启用 RLS）';
COMMENT ON COLUMN command_timer_intent.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN command_timer_intent.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN command_timer_intent.operation IS '登记 schedule 或取消 cancel';
COMMENT ON COLUMN command_timer_intent.kind IS '定时器种类';
COMMENT ON COLUMN command_timer_intent.timer_key IS '指令 ID 或设备 ID，续批键附下一条指令 ID';
COMMENT ON COLUMN command_timer_intent.version IS '登记版本或取消上限';
COMMENT ON COLUMN command_timer_intent.fire_at IS '计划到期时间，取消时为空';
COMMENT ON COLUMN command_timer_intent.attempts IS '登记失败次数';
COMMENT ON COLUMN command_timer_intent.next_attempt_at IS '下次尝试时间';
COMMENT ON COLUMN command_timer_intent.last_error IS '最近一次失败的错误原因，未失败时为空';
COMMENT ON COLUMN command_timer_intent.quarantined_at IS '隔离时间，非空时不再自动处理';
COMMENT ON COLUMN command_timer_intent.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN command_timer_intent.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN command_timer_intent.created_by IS '创建者主体标识';
COMMENT ON COLUMN command_timer_intent.updated_by IS '最近修改者主体标识';

ALTER TABLE command_timer_intent ENABLE ROW LEVEL SECURITY;
ALTER TABLE command_timer_intent FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_command_timer_intent_tenant ON command_timer_intent
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 本地和测试环境回退，生产只前滚。
DROP TABLE IF EXISTS command_timer_intent;
