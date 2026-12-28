-- +goose Up
CREATE TABLE alarm_key (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    policy_id                uuid NOT NULL,
    object_key               text NOT NULL,
    object_snapshot          jsonb NOT NULL,
    dedup_tuple              bytea NOT NULL,
    dedup_values             jsonb NOT NULL,
    active_alarm_id          uuid,
    await_exit               boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_key PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_key_value ON alarm_key (tenant_id, policy_id, object_key, dedup_tuple);
CREATE INDEX idx_alarm_key_active ON alarm_key (tenant_id, active_alarm_id) WHERE active_alarm_id IS NOT NULL;

COMMENT ON TABLE alarm_key IS '跨策略修订唯一的活动键及等待退出标识（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_key.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_key.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_key.policy_id IS '告警策略';
COMMENT ON COLUMN alarm_key.object_key IS '设备标识或规范安全对象键';
COMMENT ON COLUMN alarm_key.object_snapshot IS '原始对象引用';
COMMENT ON COLUMN alarm_key.dedup_tuple IS '去重元组的无歧义编码';
COMMENT ON COLUMN alarm_key.dedup_values IS '按策略声明顺序的维度';
COMMENT ON COLUMN alarm_key.active_alarm_id IS '仍在持续的事故';
COMMENT ON COLUMN alarm_key.await_exit IS '手工清除后等待真实退出条件';
COMMENT ON COLUMN alarm_key.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_key.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_key.created_by IS '创建主体';
COMMENT ON COLUMN alarm_key.updated_by IS '最后修改主体';

ALTER TABLE alarm_key ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_key FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_key_tenant ON alarm_key
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_cursor (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    key_id                   uuid NOT NULL,
    policy_revision          bigint NOT NULL,
    next_seq                 bigint NOT NULL,
    gap_since                timestamptz,
    review_required          boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_cursor PRIMARY KEY (id),
    CONSTRAINT ck_alarm_cursor_positive CHECK (next_seq > 0)
);

CREATE UNIQUE INDEX uk_alarm_cursor_key ON alarm_cursor (tenant_id, key_id, policy_revision);
CREATE INDEX idx_alarm_cursor_missing ON alarm_cursor (tenant_id, gap_since) WHERE gap_since IS NOT NULL;

COMMENT ON TABLE alarm_cursor IS '同一活动键在一个发布修订中的已处理连续前缀（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_cursor.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_cursor.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_cursor.key_id IS '活动键';
COMMENT ON COLUMN alarm_cursor.policy_revision IS '所属策略修订';
COMMENT ON COLUMN alarm_cursor.next_seq IS '下一条预期序号';
COMMENT ON COLUMN alarm_cursor.gap_since IS '等待核实的起点';
COMMENT ON COLUMN alarm_cursor.review_required IS '是否等待人工介入';
COMMENT ON COLUMN alarm_cursor.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_cursor.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_cursor.created_by IS '创建主体';
COMMENT ON COLUMN alarm_cursor.updated_by IS '最后修改主体';

ALTER TABLE alarm_cursor ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_cursor FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_cursor_tenant ON alarm_cursor
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_signal_fence (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    policy_id                uuid NOT NULL,
    key_id                   uuid NOT NULL,
    previous_revision        bigint NOT NULL,
    next_revision            bigint NOT NULL,
    final_seq                bigint NOT NULL,
    compatible               boolean NOT NULL,
    state_epoch              uuid,
    done                     boolean NOT NULL,
    skipped_from             bigint,
    reason                   text NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_signal_fence PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_signal_fence_revision ON alarm_signal_fence (tenant_id, key_id, next_revision);
CREATE UNIQUE INDEX uk_alarm_signal_fence_previous ON alarm_signal_fence (tenant_id, key_id, previous_revision);
CREATE INDEX idx_alarm_signal_fence_progress ON alarm_signal_fence (tenant_id, policy_id, next_revision, done, key_id);

COMMENT ON TABLE alarm_signal_fence IS '规则切换时每个前版序列的封存边界及处置依据（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_signal_fence.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_signal_fence.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_signal_fence.policy_id IS '策略标识';
COMMENT ON COLUMN alarm_signal_fence.key_id IS '活动键';
COMMENT ON COLUMN alarm_signal_fence.previous_revision IS '封存的前版';
COMMENT ON COLUMN alarm_signal_fence.next_revision IS '后继修订';
COMMENT ON COLUMN alarm_signal_fence.final_seq IS '规则端封存的最后序号';
COMMENT ON COLUMN alarm_signal_fence.compatible IS '判定与范围是否兼容';
COMMENT ON COLUMN alarm_signal_fence.state_epoch IS '冻结的判定状态代';
COMMENT ON COLUMN alarm_signal_fence.done IS '是否已完成交接';
COMMENT ON COLUMN alarm_signal_fence.skipped_from IS '封存的跳过区间起点';
COMMENT ON COLUMN alarm_signal_fence.reason IS '封存或跳过依据';
COMMENT ON COLUMN alarm_signal_fence.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_signal_fence.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_signal_fence.created_by IS '创建主体';
COMMENT ON COLUMN alarm_signal_fence.updated_by IS '最后修改主体';

ALTER TABLE alarm_signal_fence ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_signal_fence FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_signal_fence_tenant ON alarm_signal_fence
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_signal (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    cursor_id                uuid NOT NULL,
    action_id                uuid NOT NULL,
    policy_id                uuid NOT NULL,
    policy_revision          bigint NOT NULL,
    request_id               uuid NOT NULL,
    seq                      bigint NOT NULL,
    digest                   bytea NOT NULL,
    signal                   jsonb NOT NULL,
    outcome                  bigint NOT NULL,
    result                   jsonb NOT NULL,
    review_required          boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_signal PRIMARY KEY (id),
    CONSTRAINT ck_alarm_signal_digest CHECK (octet_length(digest) = 32),
    CONSTRAINT ck_alarm_signal_outcome CHECK (outcome BETWEEN 1 AND 4)
);

CREATE UNIQUE INDEX uk_alarm_signal_action ON alarm_signal (tenant_id, action_id);
CREATE UNIQUE INDEX uk_alarm_signal_seq ON alarm_signal (tenant_id, cursor_id, seq);
CREATE INDEX idx_alarm_signal_waiting ON alarm_signal (tenant_id, cursor_id, seq) WHERE outcome = 2;
CREATE INDEX idx_alarm_signal_policy ON alarm_signal (tenant_id, policy_id, policy_revision) WHERE outcome = 2;
CREATE INDEX idx_alarm_signal_cleanup ON alarm_signal (tenant_id, updated_at) WHERE outcome <> 2;

COMMENT ON TABLE alarm_signal IS '业务动作及唯一序列位置与原始内容存根（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_signal.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_signal.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_signal.cursor_id IS '序列游标';
COMMENT ON COLUMN alarm_signal.action_id IS '原始规则动作';
COMMENT ON COLUMN alarm_signal.policy_id IS '告警策略';
COMMENT ON COLUMN alarm_signal.policy_revision IS '判定修订';
COMMENT ON COLUMN alarm_signal.request_id IS '原始服务请求';
COMMENT ON COLUMN alarm_signal.seq IS '规则授权序列号';
COMMENT ON COLUMN alarm_signal.digest IS '原始业务内容摘要';
COMMENT ON COLUMN alarm_signal.signal IS '有界的原始受信动作';
COMMENT ON COLUMN alarm_signal.outcome IS '处置结果类型';
COMMENT ON COLUMN alarm_signal.result IS '已持久化的业务响应';
COMMENT ON COLUMN alarm_signal.review_required IS '缺号是否需要人工复核';
COMMENT ON COLUMN alarm_signal.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_signal.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_signal.created_by IS '创建主体';
COMMENT ON COLUMN alarm_signal.updated_by IS '最后修改主体';

ALTER TABLE alarm_signal ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_signal FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_signal_tenant ON alarm_signal
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_instance (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    key_id                   uuid NOT NULL,
    policy_id                uuid NOT NULL,
    opening_revision         bigint NOT NULL,
    origin_action_id         uuid NOT NULL,
    product_id               uuid,
    device_id                uuid,
    platform                 boolean NOT NULL,
    object_snapshot          jsonb NOT NULL,
    state                    bigint NOT NULL,
    level                    bigint NOT NULL,
    revision                 bigint NOT NULL,
    stage                    bigint NOT NULL,
    raised_at                timestamptz NOT NULL,
    acknowledged_at          timestamptz,
    cleared_at               timestamptz,
    closed_at                timestamptz,
    clear_mode               text NOT NULL,
    opening_disposition      text NOT NULL,
    review_required          boolean NOT NULL,
    notified                 boolean NOT NULL,
    snapshot                 jsonb NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_instance PRIMARY KEY (id),
    CONSTRAINT ck_alarm_instance_state CHECK (state BETWEEN 1 AND 5),
    CONSTRAINT ck_alarm_instance_level CHECK (level BETWEEN 1 AND 5),
    CONSTRAINT ck_alarm_instance_source CHECK (platform = (device_id IS NULL))
);

CREATE UNIQUE INDEX uk_alarm_instance_active ON alarm_instance (tenant_id, key_id) WHERE state BETWEEN 1 AND 3;
CREATE INDEX idx_alarm_instance_raised ON alarm_instance (tenant_id, raised_at DESC, id DESC);
CREATE INDEX idx_alarm_instance_device ON alarm_instance (tenant_id, device_id, raised_at DESC, id DESC);
CREATE INDEX idx_alarm_instance_policy ON alarm_instance (tenant_id, policy_id, raised_at DESC, id DESC);
CREATE INDEX idx_alarm_instance_product ON alarm_instance (tenant_id, product_id, raised_at DESC, id DESC);
CREATE INDEX idx_alarm_instance_state ON alarm_instance (tenant_id, state, level, raised_at DESC, id DESC);
CREATE INDEX idx_alarm_instance_review ON alarm_instance (tenant_id, policy_id, id) WHERE state BETWEEN 1 AND 3 AND NOT review_required;
CREATE INDEX idx_alarm_instance_close ON alarm_instance (tenant_id, closed_at) WHERE closed_at IS NOT NULL;

COMMENT ON TABLE alarm_instance IS '一轮异常的证据与控制状态（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_instance.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_instance.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_instance.key_id IS '实例所属活动键';
COMMENT ON COLUMN alarm_instance.policy_id IS '原始策略';
COMMENT ON COLUMN alarm_instance.opening_revision IS '固定的处置计划修订';
COMMENT ON COLUMN alarm_instance.origin_action_id IS '开单原动作';
COMMENT ON COLUMN alarm_instance.product_id IS '首次判定的产品';
COMMENT ON COLUMN alarm_instance.device_id IS '设备标识';
COMMENT ON COLUMN alarm_instance.platform IS '是否为独立的安全对象';
COMMENT ON COLUMN alarm_instance.object_snapshot IS '不可变对象引用';
COMMENT ON COLUMN alarm_instance.state IS '实例控制状态';
COMMENT ON COLUMN alarm_instance.level IS '首次严重度';
COMMENT ON COLUMN alarm_instance.revision IS '控制修订';
COMMENT ON COLUMN alarm_instance.stage IS '最高到达升级阶段';
COMMENT ON COLUMN alarm_instance.raised_at IS '首次触发时刻';
COMMENT ON COLUMN alarm_instance.acknowledged_at IS '首次明确接手';
COMMENT ON COLUMN alarm_instance.cleared_at IS '解除异常';
COMMENT ON COLUMN alarm_instance.closed_at IS '关闭时刻';
COMMENT ON COLUMN alarm_instance.clear_mode IS '自动或人工解除';
COMMENT ON COLUMN alarm_instance.opening_disposition IS '首次通知判定';
COMMENT ON COLUMN alarm_instance.review_required IS '因授权、对象或完整性变化等待复核';
COMMENT ON COLUMN alarm_instance.notified IS '触发通知是否已经成形';
COMMENT ON COLUMN alarm_instance.snapshot IS '处置和首次判定快照，累计命中另存';
COMMENT ON COLUMN alarm_instance.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_instance.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_instance.created_by IS '创建主体';
COMMENT ON COLUMN alarm_instance.updated_by IS '最后修改主体';

ALTER TABLE alarm_instance ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_instance FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_instance_tenant ON alarm_instance
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_occurrence (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    alarm_id                 uuid NOT NULL,
    occurrence_count         bigint NOT NULL,
    last_seen_at             timestamptz NOT NULL,
    display_revision         bigint NOT NULL,
    last_signal_revision     bigint NOT NULL,
    last_action_id           uuid NOT NULL,
    evidence                 jsonb NOT NULL,
    cause                    jsonb NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_occurrence PRIMARY KEY (id),
    CONSTRAINT ck_alarm_occurrence_count CHECK (occurrence_count > 0 AND display_revision > 0)
);

CREATE UNIQUE INDEX uk_alarm_occurrence_instance ON alarm_occurrence (tenant_id, alarm_id);

COMMENT ON TABLE alarm_occurrence IS '重复触发可独立更新的窄表（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_occurrence.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_occurrence.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_occurrence.alarm_id IS '事故标识';
COMMENT ON COLUMN alarm_occurrence.occurrence_count IS '有效命中数，含首次';
COMMENT ON COLUMN alarm_occurrence.last_seen_at IS '最近命中时刻';
COMMENT ON COLUMN alarm_occurrence.display_revision IS '含重复命中的显示版本';
COMMENT ON COLUMN alarm_occurrence.last_signal_revision IS '最近处理的策略修订';
COMMENT ON COLUMN alarm_occurrence.last_action_id IS '最近规则动作';
COMMENT ON COLUMN alarm_occurrence.evidence IS '最近判定摘要';
COMMENT ON COLUMN alarm_occurrence.cause IS '最近输入因果';
COMMENT ON COLUMN alarm_occurrence.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_occurrence.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_occurrence.created_by IS '创建主体';
COMMENT ON COLUMN alarm_occurrence.updated_by IS '最后修改主体';

ALTER TABLE alarm_occurrence ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_occurrence FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_occurrence_tenant ON alarm_occurrence
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_record (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    alarm_id                 uuid,
    policy_id                uuid NOT NULL,
    policy_revision          bigint NOT NULL,
    device_id                uuid,
    platform                 boolean NOT NULL,
    action_id                uuid,
    mid                      uuid,
    root_mid                 uuid,
    change                   text NOT NULL,
    reason                   text NOT NULL,
    hit_count                bigint NOT NULL,
    notification_id          uuid,
    snapshot                 jsonb NOT NULL,
    note_cipher              bytea,
    key_version              bigint,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_record PRIMARY KEY (id, created_at),
    CONSTRAINT ck_alarm_record_cipher CHECK ((note_cipher IS NULL) = (key_version IS NULL))
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_alarm_record_alarm_id ON alarm_record (tenant_id, alarm_id, created_at DESC, id DESC);
CREATE INDEX idx_alarm_record_mid ON alarm_record (tenant_id, mid, created_at DESC, id DESC);
CREATE INDEX idx_alarm_record_root_mid ON alarm_record (tenant_id, root_mid, created_at DESC, id DESC);
CREATE INDEX idx_alarm_record_action_id ON alarm_record (tenant_id, action_id, created_at DESC, id DESC);
CREATE INDEX idx_alarm_record_device_id ON alarm_record (tenant_id, device_id, created_at DESC, id DESC);
CREATE INDEX idx_alarm_record_policy_id ON alarm_record (tenant_id, policy_id, created_at DESC, id DESC);
CREATE INDEX idx_alarm_record_notification_id ON alarm_record (tenant_id, notification_id, created_at DESC, id DESC);
CREATE INDEX idx_alarm_record_time ON alarm_record (tenant_id, created_at DESC, id DESC);

COMMENT ON TABLE alarm_record IS '告警流水按实际处置时间进行 UTC 月分区（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_record.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_record.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_record.alarm_id IS '事故标识，跳过时可以为空';
COMMENT ON COLUMN alarm_record.policy_id IS '策略标识';
COMMENT ON COLUMN alarm_record.policy_revision IS '判定或处置修订';
COMMENT ON COLUMN alarm_record.device_id IS '设备标识';
COMMENT ON COLUMN alarm_record.platform IS '是否为平台对象';
COMMENT ON COLUMN alarm_record.action_id IS '原始规则动作';
COMMENT ON COLUMN alarm_record.mid IS '直接输入消息';
COMMENT ON COLUMN alarm_record.root_mid IS '根因果标识';
COMMENT ON COLUMN alarm_record.change IS '处置变化或独立流水类型';
COMMENT ON COLUMN alarm_record.reason IS '脱敏结果';
COMMENT ON COLUMN alarm_record.hit_count IS '此次处置后的累计次数';
COMMENT ON COLUMN alarm_record.notification_id IS '已成形的处置通知';
COMMENT ON COLUMN alarm_record.snapshot IS '不含备注正文的事实快照';
COMMENT ON COLUMN alarm_record.note_cipher IS '加密备注，关联数据绑定本记录';
COMMENT ON COLUMN alarm_record.key_version IS '数据密钥版本';
COMMENT ON COLUMN alarm_record.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_record.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_record.created_by IS '创建主体';
COMMENT ON COLUMN alarm_record.updated_by IS '最后修改主体';

ALTER TABLE alarm_record ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_record FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_record_tenant ON alarm_record
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_change_counter (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    last_seq                 bigint NOT NULL,
    earliest_seq             bigint NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_change_counter PRIMARY KEY (id),
    CONSTRAINT ck_alarm_change_counter_range CHECK (earliest_seq > 0 AND earliest_seq <= last_seq + 1)
);

CREATE UNIQUE INDEX uk_alarm_change_counter_tenant ON alarm_change_counter (tenant_id);

COMMENT ON TABLE alarm_change_counter IS '租户内告警变化序号的事务提交边界（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_change_counter.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_change_counter.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_change_counter.last_seq IS '已提交连续前缀';
COMMENT ON COLUMN alarm_change_counter.earliest_seq IS '最早可重读序号';
COMMENT ON COLUMN alarm_change_counter.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_change_counter.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_change_counter.created_by IS '创建主体';
COMMENT ON COLUMN alarm_change_counter.updated_by IS '最后修改主体';

ALTER TABLE alarm_change_counter ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_change_counter FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_change_counter_tenant ON alarm_change_counter
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_instance_change (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    alarm_id                 uuid NOT NULL,
    revision                 bigint NOT NULL,
    alarm_change_seq         bigint NOT NULL,
    event_id                 uuid NOT NULL,
    body                     bytea NOT NULL,
    digest                   bytea NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_instance_change PRIMARY KEY (id),
    CONSTRAINT ck_alarm_instance_change_digest CHECK (octet_length(digest) = 32)
);

CREATE UNIQUE INDEX uk_alarm_instance_change_seq ON alarm_instance_change (tenant_id, alarm_change_seq);
CREATE UNIQUE INDEX uk_alarm_instance_change_revision ON alarm_instance_change (tenant_id, alarm_id, revision);
CREATE UNIQUE INDEX uk_alarm_instance_change_event ON alarm_instance_change (tenant_id, event_id);
CREATE INDEX idx_alarm_instance_change_time ON alarm_instance_change (tenant_id, created_at);

COMMENT ON TABLE alarm_instance_change IS '补读用的完整原始领域事件（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_instance_change.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_instance_change.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_instance_change.alarm_id IS '实例标识';
COMMENT ON COLUMN alarm_instance_change.revision IS '控制修订';
COMMENT ON COLUMN alarm_instance_change.alarm_change_seq IS '租户变化序号';
COMMENT ON COLUMN alarm_instance_change.event_id IS '领域事件标识';
COMMENT ON COLUMN alarm_instance_change.body IS '原始领域事件';
COMMENT ON COLUMN alarm_instance_change.digest IS '原始内容摘要';
COMMENT ON COLUMN alarm_instance_change.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_instance_change.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_instance_change.created_by IS '创建主体';
COMMENT ON COLUMN alarm_instance_change.updated_by IS '最后修改主体';

ALTER TABLE alarm_instance_change ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_instance_change FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_instance_change_tenant ON alarm_instance_change
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅本地与测试环境回退。生产环境只前滚。
DROP TABLE IF EXISTS alarm_instance_change;
DROP TABLE IF EXISTS alarm_change_counter;
DROP TABLE IF EXISTS alarm_record;
DROP TABLE IF EXISTS alarm_occurrence;
DROP TABLE IF EXISTS alarm_instance;
DROP TABLE IF EXISTS alarm_signal;
DROP TABLE IF EXISTS alarm_signal_fence;
DROP TABLE IF EXISTS alarm_cursor;
DROP TABLE IF EXISTS alarm_key;
