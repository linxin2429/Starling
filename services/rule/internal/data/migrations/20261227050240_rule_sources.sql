-- +goose Up
-- 复用原结算意图的代次和租约，只有首次发现前序未提交时才冻结本轮流尾。
ALTER TABLE rule_timer_intent ADD COLUMN source_cut bigint;
COMMENT ON COLUMN rule_timer_intent.source_cut IS '本次结算首次观察到的 EVENTS 物理尾序号；空表示未触发来源等待';

-- 每条物理来源独立保存处理证明。平台保留租户下只存位置、计数和时间，不含任何设备或业务载荷。
CREATE TABLE rule_source_progress (
    id                  uuid NOT NULL,
    tenant_id           uuid NOT NULL,
    stream_name         text NOT NULL,
    durable             text NOT NULL,
    stream_since        timestamptz NOT NULL,
    consumer_since      timestamptz,
    checked_at          timestamptz NOT NULL,
    first_seq           bigint NOT NULL,
    tail_seq            bigint NOT NULL,
    ack_floor           bigint NOT NULL,
    pending             bigint NOT NULL,
    unacked             bigint NOT NULL,
    redelivered         bigint NOT NULL,
    stalled_since       timestamptz,
    completed           bigint NOT NULL,
    sparse              jsonb NOT NULL,
    gap_first           bigint NOT NULL,
    gap_last            bigint NOT NULL,
    gap_start           timestamptz,
    gap_end             timestamptz,
    gap_reason          text NOT NULL,
    created_at          timestamptz NOT NULL,
    updated_at          timestamptz NOT NULL,
    created_by          text NOT NULL,
    updated_by          text NOT NULL,
    CONSTRAINT pk_rule_source_progress PRIMARY KEY (id),
    CONSTRAINT ck_rule_source_progress_owner CHECK (tenant_id='00000000-0000-7000-8000-000000000001'::uuid),
    CONSTRAINT ck_rule_source_progress_progress CHECK (completed>=0 AND gap_first>=0 AND gap_last>=gap_first)
);
CREATE UNIQUE INDEX uk_rule_source_progress_position ON rule_source_progress (tenant_id,stream_name,durable);

COMMENT ON TABLE rule_source_progress IS '规则消费者分区进度、原件处置范围与有状态窗口的缺口保护';
COMMENT ON COLUMN rule_source_progress.id IS '位置记录主键（UUIDv7）';
COMMENT ON COLUMN rule_source_progress.tenant_id IS '仅供规则引擎维护元数据的平台保留租户';
COMMENT ON COLUMN rule_source_progress.stream_name IS '物理来源流名称';
COMMENT ON COLUMN rule_source_progress.durable IS '共享持久消费者名称';
COMMENT ON COLUMN rule_source_progress.stream_since IS '来源流创建时间，用于检测同名重建';
COMMENT ON COLUMN rule_source_progress.consumer_since IS '持久消费者最近观测的创建时间';
COMMENT ON COLUMN rule_source_progress.checked_at IS '最近一次代理巡检时刻';
COMMENT ON COLUMN rule_source_progress.first_seq IS '巡检时的首个保留序号';
COMMENT ON COLUMN rule_source_progress.tail_seq IS '巡检时的物理尾序号';
COMMENT ON COLUMN rule_source_progress.ack_floor IS '代理连续确认位置，仅用于发现缺证，不能代替业务提交';
COMMENT ON COLUMN rule_source_progress.pending IS '巡检时的待投递数';
COMMENT ON COLUMN rule_source_progress.unacked IS '巡检时的已投递未确认数';
COMMENT ON COLUMN rule_source_progress.redelivered IS '巡检时发生过重复投递的未决数';
COMMENT ON COLUMN rule_source_progress.stalled_since IS '有积压且未推进的持续阻塞起点';
COMMENT ON COLUMN rule_source_progress.completed IS 'EVENTS 连续处置位置，含已声明缺口，必须同时检查状态段起点和 gap_end';
COMMENT ON COLUMN rule_source_progress.sparse IS '已处置但尚未连续的 EVENTS 闭区间，按物理位置排序';
COMMENT ON COLUMN rule_source_progress.gap_first IS '未恢复缺口最早受影响的序号，零为无缺口';
COMMENT ON COLUMN rule_source_progress.gap_last IS '未恢复缺口最晚受影响的序号';
COMMENT ON COLUMN rule_source_progress.gap_start IS '未恢复缺口的保守影响起点';
COMMENT ON COLUMN rule_source_progress.gap_end IS '最近一次新缺口的确认时刻，跨越此处的状态段禁止继续推断';
COMMENT ON COLUMN rule_source_progress.gap_reason IS '最近一次发现缺口的稳定分类，禁止包含业务正文';
COMMENT ON COLUMN rule_source_progress.created_at IS '首次登记时间';
COMMENT ON COLUMN rule_source_progress.updated_at IS '最后更新时刻';
COMMENT ON COLUMN rule_source_progress.created_by IS '登记主体';
COMMENT ON COLUMN rule_source_progress.updated_by IS '最后更新主体';

ALTER TABLE rule_source_progress ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_source_progress FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_source_progress_tenant ON rule_source_progress
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE IF EXISTS rule_source_progress;
ALTER TABLE rule_timer_intent DROP COLUMN IF EXISTS source_cut;
