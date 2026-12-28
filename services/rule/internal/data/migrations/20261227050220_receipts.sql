-- 回执、命令终态、告警和归档核销证据。
-- +goose Up
CREATE TABLE rule_command_fact (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    command_mid                uuid NOT NULL,
    device_id                  uuid NOT NULL,
    action_id                  uuid,
    state                      text NOT NULL,
    terminal_revision          bigint NOT NULL,
    finished_at                timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_command_fact PRIMARY KEY (id),
    CONSTRAINT ck_rule_command_fact_revision CHECK (terminal_revision > 0)
);

CREATE UNIQUE INDEX uk_rule_command_fact_identity ON rule_command_fact
    (tenant_id, command_mid);

COMMENT ON TABLE rule_command_fact IS '命令身份与终态关联证明，补记不能预占首次终态决定';
COMMENT ON COLUMN rule_command_fact.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_command_fact.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_command_fact.command_mid IS '命令业务标识';
COMMENT ON COLUMN rule_command_fact.device_id IS '固定设备';
COMMENT ON COLUMN rule_command_fact.action_id IS '关联动作';
COMMENT ON COLUMN rule_command_fact.state IS '终态状态';
COMMENT ON COLUMN rule_command_fact.terminal_revision IS '终态首次修订';
COMMENT ON COLUMN rule_command_fact.finished_at IS '已知原终态时刻';
COMMENT ON COLUMN rule_command_fact.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_command_fact.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_command_fact.created_by IS '创建主体';
COMMENT ON COLUMN rule_command_fact.updated_by IS '最近更新主体';

ALTER TABLE rule_command_fact ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_command_fact FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_command_fact_tenant ON rule_command_fact
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_command_terminal (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    command_mid                uuid NOT NULL,
    input_mid                  uuid NOT NULL,
    terminal_revision          bigint NOT NULL,
    finish_time                timestamptz,
    status                     text NOT NULL,
    evidence                   bytea NOT NULL,
    wire_digest                bytea NOT NULL,
    disposition                text NOT NULL,
    input_id                   uuid NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_command_terminal PRIMARY KEY (id),
    CONSTRAINT ck_rule_command_terminal_revision CHECK (terminal_revision > 0 AND octet_length(wire_digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_command_terminal_command ON rule_command_terminal
    (tenant_id, command_mid);
CREATE INDEX idx_rule_command_terminal_age ON rule_command_terminal
    (tenant_id, created_at, id);

COMMENT ON TABLE rule_command_terminal IS '原终态首个业务判定，补记不能覆盖';
COMMENT ON COLUMN rule_command_terminal.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_command_terminal.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_command_terminal.command_mid IS '原始命令';
COMMENT ON COLUMN rule_command_terminal.input_mid IS '终态输入';
COMMENT ON COLUMN rule_command_terminal.terminal_revision IS '终态修订';
COMMENT ON COLUMN rule_command_terminal.finish_time IS '可信结束时刻';
COMMENT ON COLUMN rule_command_terminal.status IS '命令状态';
COMMENT ON COLUMN rule_command_terminal.evidence IS '允许保存的写出证据';
COMMENT ON COLUMN rule_command_terminal.wire_digest IS '原事件摘要';
COMMENT ON COLUMN rule_command_terminal.disposition IS '已触发或明确跳过';
COMMENT ON COLUMN rule_command_terminal.input_id IS '决定编号';
COMMENT ON COLUMN rule_command_terminal.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_command_terminal.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_command_terminal.created_by IS '创建主体';
COMMENT ON COLUMN rule_command_terminal.updated_by IS '最近更新主体';

ALTER TABLE rule_command_terminal ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_command_terminal FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_command_terminal_tenant ON rule_command_terminal
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_feedback (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    source_kind                text NOT NULL,
    source_id                  uuid NOT NULL,
    action_id                  uuid NOT NULL,
    revision                   bigint NOT NULL,
    input_mid                  uuid NOT NULL,
    wire_digest                bytea NOT NULL,
    result                     bytea NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_feedback PRIMARY KEY (id),
    CONSTRAINT ck_rule_feedback_evidence CHECK (revision > 0 AND octet_length(wire_digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_feedback_source ON rule_feedback
    (tenant_id, source_kind, source_id);
CREATE UNIQUE INDEX uk_rule_feedback_action ON rule_feedback
    (tenant_id, action_id);

COMMENT ON TABLE rule_feedback IS '按原业务键保存当前可信回执，独立于终态触发资格';
COMMENT ON COLUMN rule_feedback.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_feedback.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_feedback.source_kind IS '来源种类';
COMMENT ON COLUMN rule_feedback.source_id IS '下游业务编号';
COMMENT ON COLUMN rule_feedback.action_id IS '归属原动作';
COMMENT ON COLUMN rule_feedback.revision IS '已接管回执修订';
COMMENT ON COLUMN rule_feedback.input_mid IS '最新回执事件';
COMMENT ON COLUMN rule_feedback.wire_digest IS '回执摘要';
COMMENT ON COLUMN rule_feedback.result IS '脱敏回执';
COMMENT ON COLUMN rule_feedback.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_feedback.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_feedback.created_by IS '创建主体';
COMMENT ON COLUMN rule_feedback.updated_by IS '最近更新主体';

ALTER TABLE rule_feedback ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_feedback FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_feedback_tenant ON rule_feedback
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_signal_cursor (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    policy_id                  uuid NOT NULL,
    policy_revision            bigint NOT NULL,
    object_type                text NOT NULL,
    object_id                  uuid NOT NULL,
    tuple_digest               bytea NOT NULL,
    dedup_values               bytea NOT NULL,
    state_epoch                uuid,
    signal_seq                 bigint NOT NULL,
    grant_id                   uuid,
    membership_segment_id      uuid,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_signal_cursor PRIMARY KEY (id),
    CONSTRAINT ck_rule_signal_cursor_seq CHECK (policy_revision > 0 AND signal_seq >= 0 AND octet_length(tuple_digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_signal_cursor_tuple ON rule_signal_cursor
    (tenant_id, policy_id, policy_revision, object_type, object_id, tuple_digest);

COMMENT ON TABLE rule_signal_cursor IS '策略修订、对象和维度共同确定的连续信号前缀';
COMMENT ON COLUMN rule_signal_cursor.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_signal_cursor.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_signal_cursor.policy_id IS '关联策略';
COMMENT ON COLUMN rule_signal_cursor.policy_revision IS '策略修订';
COMMENT ON COLUMN rule_signal_cursor.object_type IS '触发对象类型';
COMMENT ON COLUMN rule_signal_cursor.object_id IS '触发对象';
COMMENT ON COLUMN rule_signal_cursor.tuple_digest IS '维度摘要';
COMMENT ON COLUMN rule_signal_cursor.dedup_values IS '按策略顺序规范化的维度';
COMMENT ON COLUMN rule_signal_cursor.state_epoch IS '状态代';
COMMENT ON COLUMN rule_signal_cursor.signal_seq IS '已分配的最大信号序号，零表示未编号待复核';
COMMENT ON COLUMN rule_signal_cursor.grant_id IS '原始授权';
COMMENT ON COLUMN rule_signal_cursor.membership_segment_id IS '连续成员段';
COMMENT ON COLUMN rule_signal_cursor.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_signal_cursor.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_signal_cursor.created_by IS '创建主体';
COMMENT ON COLUMN rule_signal_cursor.updated_by IS '最近更新主体';

ALTER TABLE rule_signal_cursor ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_signal_cursor FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_signal_cursor_tenant ON rule_signal_cursor
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_alarm_signal (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    cursor_id                  uuid NOT NULL,
    signal_seq                 bigint NOT NULL,
    action_id                  uuid NOT NULL,
    request_id                 uuid NOT NULL,
    signal                     bytea NOT NULL,
    skipped                    boolean NOT NULL DEFAULT false,
    reason                     text NOT NULL DEFAULT '',
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_alarm_signal PRIMARY KEY (id),
    CONSTRAINT ck_rule_alarm_signal_budget CHECK (signal_seq > 0 AND octet_length(signal) <= 16384)
);

CREATE UNIQUE INDEX uk_rule_alarm_signal_seq ON rule_alarm_signal
    (tenant_id, cursor_id, signal_seq);
CREATE UNIQUE INDEX uk_rule_alarm_signal_action ON rule_alarm_signal
    (tenant_id, action_id);

COMMENT ON TABLE rule_alarm_signal IS '按原序号交付的冻结信号及跳过证明';
COMMENT ON COLUMN rule_alarm_signal.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_alarm_signal.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_alarm_signal.cursor_id IS '序号游标';
COMMENT ON COLUMN rule_alarm_signal.signal_seq IS '对象信号序号';
COMMENT ON COLUMN rule_alarm_signal.action_id IS '已决定动作';
COMMENT ON COLUMN rule_alarm_signal.request_id IS '原始请求';
COMMENT ON COLUMN rule_alarm_signal.signal IS '原始信号';
COMMENT ON COLUMN rule_alarm_signal.skipped IS '已有不可派发证明';
COMMENT ON COLUMN rule_alarm_signal.reason IS '跳过原因';
COMMENT ON COLUMN rule_alarm_signal.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_alarm_signal.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_alarm_signal.created_by IS '创建主体';
COMMENT ON COLUMN rule_alarm_signal.updated_by IS '最近更新主体';

ALTER TABLE rule_alarm_signal ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_alarm_signal FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_alarm_signal_tenant ON rule_alarm_signal
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_alarm_progress (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    initial_seq                bigint NOT NULL DEFAULT 0,
    applied_seq                bigint NOT NULL DEFAULT 0,
    through_seq                bigint NOT NULL DEFAULT 0,
    blocked                    boolean NOT NULL DEFAULT false,
    next_check_at              timestamptz NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_alarm_progress PRIMARY KEY (id),
    CONSTRAINT ck_rule_alarm_progress_seq CHECK (initial_seq >= 0 AND applied_seq >= initial_seq)
);

CREATE UNIQUE INDEX uk_rule_alarm_progress_tenant ON rule_alarm_progress
    (tenant_id);

COMMENT ON TABLE rule_alarm_progress IS '逐租户告警序号上界、处置前缀和对账租约';
COMMENT ON COLUMN rule_alarm_progress.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_alarm_progress.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_alarm_progress.initial_seq IS '首次启用界限';
COMMENT ON COLUMN rule_alarm_progress.applied_seq IS '连续已处置前缀';
COMMENT ON COLUMN rule_alarm_progress.through_seq IS '最近权威上界';
COMMENT ON COLUMN rule_alarm_progress.blocked IS '历史缺失需人工处置';
COMMENT ON COLUMN rule_alarm_progress.next_check_at IS '下次核对时刻';
COMMENT ON COLUMN rule_alarm_progress.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_alarm_progress.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_alarm_progress.created_by IS '创建主体';
COMMENT ON COLUMN rule_alarm_progress.updated_by IS '最近更新主体';

ALTER TABLE rule_alarm_progress ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_alarm_progress FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_alarm_progress_tenant ON rule_alarm_progress
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_alarm_change (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    alarm_change_seq           bigint NOT NULL,
    alarm_id                   uuid NOT NULL,
    revision                   bigint NOT NULL,
    event_id                   uuid NOT NULL,
    wire_digest                bytea NOT NULL,
    body_cipher                bytea,
    key_version                bigint,
    applied_at                 timestamptz,
    input_id                   uuid,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_alarm_change PRIMARY KEY (id),
    CONSTRAINT ck_rule_alarm_change_version CHECK (alarm_change_seq > 0 AND revision > 0 AND octet_length(wire_digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_alarm_change_seq ON rule_alarm_change
    (tenant_id, alarm_change_seq);
CREATE UNIQUE INDEX uk_rule_alarm_change_event ON rule_alarm_change
    (tenant_id, event_id);
CREATE UNIQUE INDEX uk_rule_alarm_change_instance ON rule_alarm_change
    (tenant_id, alarm_id, revision);
CREATE INDEX idx_rule_alarm_change_pending ON rule_alarm_change
    (tenant_id, alarm_change_seq) WHERE applied_at IS NULL;

COMMENT ON TABLE rule_alarm_change IS '按连续序号接管的原告警事件';
COMMENT ON COLUMN rule_alarm_change.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_alarm_change.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_alarm_change.alarm_change_seq IS '连续租户流水';
COMMENT ON COLUMN rule_alarm_change.alarm_id IS '原实例';
COMMENT ON COLUMN rule_alarm_change.revision IS '实例修订';
COMMENT ON COLUMN rule_alarm_change.event_id IS '原始事件';
COMMENT ON COLUMN rule_alarm_change.wire_digest IS '原始事件摘要';
COMMENT ON COLUMN rule_alarm_change.body_cipher IS '原始事件与受信字段密文';
COMMENT ON COLUMN rule_alarm_change.key_version IS '数据密钥版本';
COMMENT ON COLUMN rule_alarm_change.applied_at IS '处置完成时刻';
COMMENT ON COLUMN rule_alarm_change.input_id IS '决定编号';
COMMENT ON COLUMN rule_alarm_change.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_alarm_change.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_alarm_change.created_by IS '创建主体';
COMMENT ON COLUMN rule_alarm_change.updated_by IS '最近更新主体';

ALTER TABLE rule_alarm_change ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_alarm_change FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_alarm_change_tenant ON rule_alarm_change
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_notification (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    action_id                  uuid NOT NULL,
    route_id                   uuid NOT NULL,
    route_revision             bigint NOT NULL,
    outbox_id                  uuid NOT NULL,
    request_digest             bytea NOT NULL,
    status                     text NOT NULL,
    revision                   bigint NOT NULL DEFAULT 0,
    reconcile_until            timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_notification PRIMARY KEY (id),
    CONSTRAINT ck_rule_notification_digest CHECK (octet_length(request_digest) = 32 AND route_revision > 0)
);

CREATE UNIQUE INDEX uk_rule_notification_action ON rule_notification
    (tenant_id, action_id);
CREATE UNIQUE INDEX uk_rule_notification_event ON rule_notification
    (tenant_id, outbox_id);

COMMENT ON TABLE rule_notification IS '原通知请求定位与逐修订的回执投影';
COMMENT ON COLUMN rule_notification.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_notification.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_notification.action_id IS '原动作';
COMMENT ON COLUMN rule_notification.route_id IS '原始路由';
COMMENT ON COLUMN rule_notification.route_revision IS '路由修订';
COMMENT ON COLUMN rule_notification.outbox_id IS '发布事件';
COMMENT ON COLUMN rule_notification.request_digest IS '原请求摘要';
COMMENT ON COLUMN rule_notification.status IS '业务状态';
COMMENT ON COLUMN rule_notification.revision IS '最近下游修订';
COMMENT ON COLUMN rule_notification.reconcile_until IS '允许迟到回证的时刻';
COMMENT ON COLUMN rule_notification.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_notification.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_notification.created_by IS '创建主体';
COMMENT ON COLUMN rule_notification.updated_by IS '最近更新主体';

ALTER TABLE rule_notification ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_notification FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_notification_tenant ON rule_notification
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_archive_pending (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    rule_id                    uuid NOT NULL,
    execution_id               uuid NOT NULL,
    execution_revision         bigint NOT NULL,
    record_time                timestamptz NOT NULL,
    subject                    text NOT NULL,
    headers                    bytea,
    payload                    bytea,
    wire_digest                text NOT NULL,
    record_bytes               bigint NOT NULL,
    published_at               timestamptz,
    replayed_at                timestamptz,
    next_check_at              timestamptz,
    checks                     bigint NOT NULL DEFAULT 0,
    status                     text NOT NULL DEFAULT 'PENDING',
    checked_at                 timestamptz,
    replay_no                  bigint NOT NULL DEFAULT 0,
    lease                      bigint NOT NULL DEFAULT 0,
    lease_until                timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_archive_pending PRIMARY KEY (id),
    CONSTRAINT ck_rule_archive_pending_evidence CHECK (wire_digest ~ '^[0-9a-f]{64}$' AND execution_revision > 0 AND record_bytes >= 0),
    CONSTRAINT ck_rule_archive_pending_match CHECK ((status = 'MATCH') = (payload IS NULL AND headers IS NULL))
);

CREATE UNIQUE INDEX uk_rule_archive_pending_revision ON rule_archive_pending
    (tenant_id, execution_id, execution_revision);
CREATE INDEX idx_rule_archive_pending_due ON rule_archive_pending
    (tenant_id, status, next_check_at, rule_id, record_time, id) WHERE next_check_at IS NOT NULL;
CREATE INDEX idx_rule_archive_pending_rule ON rule_archive_pending
    (tenant_id, rule_id, record_time, id);
CREATE INDEX idx_rule_archive_pending_lease ON rule_archive_pending
    (tenant_id, lease_until, id) WHERE lease_until IS NOT NULL;

COMMENT ON TABLE rule_archive_pending IS '原始执行归档线缆证据和独立的逐修订核销存根';
COMMENT ON COLUMN rule_archive_pending.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_archive_pending.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_archive_pending.rule_id IS '关联规则';
COMMENT ON COLUMN rule_archive_pending.execution_id IS '执行';
COMMENT ON COLUMN rule_archive_pending.execution_revision IS '执行修订';
COMMENT ON COLUMN rule_archive_pending.record_time IS '原始记录时刻，精确到毫秒';
COMMENT ON COLUMN rule_archive_pending.subject IS '原始消息主题';
COMMENT ON COLUMN rule_archive_pending.headers IS '传输头';
COMMENT ON COLUMN rule_archive_pending.payload IS '首次序列化的消息体';
COMMENT ON COLUMN rule_archive_pending.wire_digest IS '原始载荷 SHA-256 小写十六进制';
COMMENT ON COLUMN rule_archive_pending.record_bytes IS '保留字节数';
COMMENT ON COLUMN rule_archive_pending.published_at IS '初次确认发布时刻';
COMMENT ON COLUMN rule_archive_pending.replayed_at IS '最近补偿确认时刻';
COMMENT ON COLUMN rule_archive_pending.next_check_at IS '最早核实时刻';
COMMENT ON COLUMN rule_archive_pending.checks IS '已核实次数';
COMMENT ON COLUMN rule_archive_pending.status IS '最近核实结论';
COMMENT ON COLUMN rule_archive_pending.checked_at IS '最近核实时刻';
COMMENT ON COLUMN rule_archive_pending.replay_no IS '已分配的最高补偿编号';
COMMENT ON COLUMN rule_archive_pending.lease IS '租约代';
COMMENT ON COLUMN rule_archive_pending.lease_until IS '当前租约截止';
COMMENT ON COLUMN rule_archive_pending.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_archive_pending.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_archive_pending.created_by IS '创建主体';
COMMENT ON COLUMN rule_archive_pending.updated_by IS '最近更新主体';

ALTER TABLE rule_archive_pending ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_archive_pending FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_archive_pending_tenant ON rule_archive_pending
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_archive_gap (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    record_id                  uuid NOT NULL,
    rule_id                    uuid NOT NULL,
    execution_id               uuid NOT NULL,
    execution_revision         bigint NOT NULL,
    record_time                timestamptz NOT NULL,
    range_end                  timestamptz NOT NULL,
    wire_digest                text NOT NULL,
    reason                     text NOT NULL,
    evidence                   bytea NOT NULL,
    audit_id                   uuid NOT NULL,
    repaired_at                timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_archive_gap PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_archive_gap_record ON rule_archive_gap
    (tenant_id, record_id);
CREATE INDEX idx_rule_archive_gap_rule ON rule_archive_gap
    (tenant_id, rule_id, record_time, id);

COMMENT ON TABLE rule_archive_gap IS '原执行修订核销缺口或冲突，修复后仍保留原证据';
COMMENT ON COLUMN rule_archive_gap.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_archive_gap.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_archive_gap.record_id IS '原始记录';
COMMENT ON COLUMN rule_archive_gap.rule_id IS '规则';
COMMENT ON COLUMN rule_archive_gap.execution_id IS '原始执行';
COMMENT ON COLUMN rule_archive_gap.execution_revision IS '执行修订';
COMMENT ON COLUMN rule_archive_gap.record_time IS '缺口起点';
COMMENT ON COLUMN rule_archive_gap.range_end IS '缺口右端点';
COMMENT ON COLUMN rule_archive_gap.wire_digest IS '预期摘要';
COMMENT ON COLUMN rule_archive_gap.reason IS '原始处置理由';
COMMENT ON COLUMN rule_archive_gap.evidence IS '原始核对证据';
COMMENT ON COLUMN rule_archive_gap.audit_id IS '审计编号';
COMMENT ON COLUMN rule_archive_gap.repaired_at IS '补齐核实的时刻';
COMMENT ON COLUMN rule_archive_gap.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_archive_gap.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_archive_gap.created_by IS '创建主体';
COMMENT ON COLUMN rule_archive_gap.updated_by IS '最近更新主体';

ALTER TABLE rule_archive_gap ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_archive_gap FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_archive_gap_tenant ON rule_archive_gap
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_replay (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    original_mid               uuid NOT NULL,
    replay_no                  bigint NOT NULL,
    subject                    text NOT NULL,
    headers                    bytea NOT NULL,
    payload                    bytea NOT NULL,
    wire_digest                text NOT NULL,
    policy_revision            bigint NOT NULL,
    reason                     text NOT NULL,
    audit_id                   uuid NOT NULL,
    deadline_at                timestamptz NOT NULL,
    status                     text NOT NULL,
    next_attempt_at            timestamptz,
    confirmed_at               timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_replay PRIMARY KEY (id),
    CONSTRAINT ck_rule_replay_revision CHECK (replay_no > 0 AND policy_revision > 0)
);

CREATE UNIQUE INDEX uk_rule_replay_replay ON rule_replay
    (tenant_id, original_mid, replay_no);
CREATE UNIQUE INDEX uk_rule_replay_pending ON rule_replay
    (tenant_id, original_mid) WHERE status = 'PENDING';
CREATE INDEX idx_rule_replay_due ON rule_replay
    (tenant_id, next_attempt_at, id) WHERE next_attempt_at IS NOT NULL;

COMMENT ON TABLE rule_replay IS '控制平面审批的原始传输补偿，网络重试复用同一编号';
COMMENT ON COLUMN rule_replay.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_replay.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_replay.original_mid IS '原消息标识';
COMMENT ON COLUMN rule_replay.replay_no IS '严格递增补偿编号';
COMMENT ON COLUMN rule_replay.subject IS '固定主题';
COMMENT ON COLUMN rule_replay.headers IS '原始传输头';
COMMENT ON COLUMN rule_replay.payload IS '原始消息';
COMMENT ON COLUMN rule_replay.wire_digest IS '原始摘要';
COMMENT ON COLUMN rule_replay.policy_revision IS '补偿策略修订';
COMMENT ON COLUMN rule_replay.reason IS '补偿依据';
COMMENT ON COLUMN rule_replay.audit_id IS '审计编号';
COMMENT ON COLUMN rule_replay.deadline_at IS '最迟允许补发时刻';
COMMENT ON COLUMN rule_replay.status IS '投递进度';
COMMENT ON COLUMN rule_replay.next_attempt_at IS '通信重试时刻';
COMMENT ON COLUMN rule_replay.confirmed_at IS '补偿确认时刻';
COMMENT ON COLUMN rule_replay.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_replay.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_replay.created_by IS '创建主体';
COMMENT ON COLUMN rule_replay.updated_by IS '最近更新主体';

ALTER TABLE rule_replay ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_replay FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_replay_tenant ON rule_replay
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE IF EXISTS rule_replay;
DROP TABLE IF EXISTS rule_archive_gap;
DROP TABLE IF EXISTS rule_archive_pending;
DROP TABLE IF EXISTS rule_notification;
DROP TABLE IF EXISTS rule_alarm_change;
DROP TABLE IF EXISTS rule_alarm_progress;
DROP TABLE IF EXISTS rule_alarm_signal;
DROP TABLE IF EXISTS rule_signal_cursor;
DROP TABLE IF EXISTS rule_feedback;
DROP TABLE IF EXISTS rule_command_terminal;
DROP TABLE IF EXISTS rule_command_fact;
