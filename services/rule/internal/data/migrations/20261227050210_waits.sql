-- 规则调度、计划发生和分片聚合。发生提示不代表权威结论。
-- +goose Up
CREATE TABLE rule_wait (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    rule_id                    uuid NOT NULL,
    binding_id                 uuid NOT NULL,
    object_type                text NOT NULL,
    object_id                  uuid NOT NULL,
    product_id                 uuid,
    device_id                  uuid,
    source                     text NOT NULL,
    state_id                   uuid,
    state_epoch                uuid,
    node_id                    text NOT NULL,
    action_id                  uuid,
    kind                       text NOT NULL,
    status                     text NOT NULL,
    reason                     text NOT NULL DEFAULT '',
    generation                 bigint NOT NULL,
    logical_due_at             timestamptz NOT NULL,
    fire_at                    timestamptz NOT NULL,
    fire_id                    uuid,
    notified_id                uuid,
    payload                    bytea NOT NULL,
    payload_digest             bytea NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_wait PRIMARY KEY (id),
    CONSTRAINT ck_rule_wait_owner CHECK ((state_id IS NULL) <> (action_id IS NULL)),
    CONSTRAINT ck_rule_wait_payload CHECK (generation > 0 AND octet_length(payload) <= 4096 AND octet_length(payload_digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_wait_state ON rule_wait
    (tenant_id, state_id) WHERE state_id IS NOT NULL;
CREATE UNIQUE INDEX uk_rule_wait_action ON rule_wait
    (tenant_id, action_id) WHERE action_id IS NOT NULL;
CREATE INDEX idx_rule_wait_binding ON rule_wait
    (tenant_id, binding_id, id);
CREATE INDEX idx_rule_wait_due ON rule_wait
    (tenant_id, status, fire_at, id);

COMMENT ON TABLE rule_wait IS '每个检查点或动作唯一的活动唤醒证据';
COMMENT ON COLUMN rule_wait.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_wait.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_wait.rule_id IS '规则';
COMMENT ON COLUMN rule_wait.binding_id IS '绑定';
COMMENT ON COLUMN rule_wait.object_type IS '对象类型';
COMMENT ON COLUMN rule_wait.object_id IS '对象编号';
COMMENT ON COLUMN rule_wait.product_id IS '源产品';
COMMENT ON COLUMN rule_wait.device_id IS '源设备';
COMMENT ON COLUMN rule_wait.source IS '原始触发类型';
COMMENT ON COLUMN rule_wait.state_id IS '关联状态键';
COMMENT ON COLUMN rule_wait.state_epoch IS '绑定语义代';
COMMENT ON COLUMN rule_wait.node_id IS '原节点';
COMMENT ON COLUMN rule_wait.action_id IS '原动作';
COMMENT ON COLUMN rule_wait.kind IS '调度类型';
COMMENT ON COLUMN rule_wait.status IS '当前代状态';
COMMENT ON COLUMN rule_wait.reason IS '最近异常';
COMMENT ON COLUMN rule_wait.generation IS '最高等待版本';
COMMENT ON COLUMN rule_wait.logical_due_at IS '逻辑到期时刻';
COMMENT ON COLUMN rule_wait.fire_at IS '已冻结的计划时刻';
COMMENT ON COLUMN rule_wait.fire_id IS '权威到期事件';
COMMENT ON COLUMN rule_wait.notified_id IS '先于登记回执到达的通知';
COMMENT ON COLUMN rule_wait.payload IS '固定调度参数';
COMMENT ON COLUMN rule_wait.payload_digest IS '调度参数摘要';
COMMENT ON COLUMN rule_wait.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_wait.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_wait.created_by IS '创建主体';
COMMENT ON COLUMN rule_wait.updated_by IS '最近更新主体';

ALTER TABLE rule_wait ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_wait FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_wait_tenant ON rule_wait
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_timer_intent (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    wait_id                    uuid NOT NULL,
    generation                 bigint NOT NULL,
    operation                  text NOT NULL,
    next_attempt_at            timestamptz,
    lease                      bigint NOT NULL DEFAULT 0,
    lease_until                timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_timer_intent PRIMARY KEY (id),
    CONSTRAINT ck_rule_timer_intent_version CHECK (generation > 0 AND lease >= 0)
);

CREATE UNIQUE INDEX uk_rule_timer_intent_item ON rule_timer_intent
    (tenant_id, wait_id, generation, operation);
CREATE INDEX idx_rule_timer_intent_ready ON rule_timer_intent
    (tenant_id, operation, next_attempt_at, id) WHERE next_attempt_at IS NOT NULL;

COMMENT ON TABLE rule_timer_intent IS '固定代次的登记、取消和核实意图';
COMMENT ON COLUMN rule_timer_intent.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_timer_intent.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_timer_intent.wait_id IS '关联等待';
COMMENT ON COLUMN rule_timer_intent.generation IS '操作版本';
COMMENT ON COLUMN rule_timer_intent.operation IS '操作类型';
COMMENT ON COLUMN rule_timer_intent.next_attempt_at IS '下次领取时刻';
COMMENT ON COLUMN rule_timer_intent.lease IS '租约代';
COMMENT ON COLUMN rule_timer_intent.lease_until IS '领取截止';
COMMENT ON COLUMN rule_timer_intent.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_timer_intent.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_timer_intent.created_by IS '创建主体';
COMMENT ON COLUMN rule_timer_intent.updated_by IS '最近更新主体';

ALTER TABLE rule_timer_intent ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_timer_intent FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_timer_intent_tenant ON rule_timer_intent
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_cron (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    binding_id                 uuid NOT NULL,
    revision                   bigint NOT NULL,
    sequence_no                bigint NOT NULL DEFAULT 0,
    blocked                    boolean NOT NULL DEFAULT false,
    next_attempt_at            timestamptz,
    lease                      bigint NOT NULL DEFAULT 0,
    lease_until                timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_cron PRIMARY KEY (id),
    CONSTRAINT ck_rule_cron_version CHECK (revision > 0 AND sequence_no >= 0 AND lease >= 0)
);

CREATE UNIQUE INDEX uk_rule_cron_binding ON rule_cron
    (tenant_id, binding_id);
CREATE INDEX idx_rule_cron_ready ON rule_cron
    (tenant_id, next_attempt_at, id) WHERE next_attempt_at IS NOT NULL;

COMMENT ON TABLE rule_cron IS '绑定计划的固定调度键及已核实的连续前缀';
COMMENT ON COLUMN rule_cron.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_cron.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_cron.binding_id IS '原始绑定';
COMMENT ON COLUMN rule_cron.revision IS '调度修订';
COMMENT ON COLUMN rule_cron.sequence_no IS '已处理连续前缀';
COMMENT ON COLUMN rule_cron.blocked IS '历史缺口已阻断';
COMMENT ON COLUMN rule_cron.next_attempt_at IS '最早登记或核查时刻';
COMMENT ON COLUMN rule_cron.lease IS '租约代';
COMMENT ON COLUMN rule_cron.lease_until IS '领取截止';
COMMENT ON COLUMN rule_cron.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_cron.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_cron.created_by IS '创建主体';
COMMENT ON COLUMN rule_cron.updated_by IS '最近更新主体';

ALTER TABLE rule_cron ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_cron FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_cron_tenant ON rule_cron
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_cron_spec (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    cron_id                    uuid NOT NULL,
    revision                   bigint NOT NULL,
    request_id                 uuid NOT NULL,
    enabled                    boolean NOT NULL,
    installed                  boolean NOT NULL DEFAULT false,
    start_at                   timestamptz NOT NULL,
    end_at                     timestamptz,
    spec                       bytea NOT NULL,
    payload                    bytea NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_cron_spec PRIMARY KEY (id),
    CONSTRAINT ck_rule_cron_spec_version CHECK (revision > 0 AND (end_at IS NULL OR end_at >= start_at))
);

CREATE UNIQUE INDEX uk_rule_cron_spec_spec ON rule_cron_spec
    (tenant_id, cron_id, revision);
CREATE UNIQUE INDEX uk_rule_cron_spec_request ON rule_cron_spec
    (tenant_id, request_id);
CREATE INDEX idx_rule_cron_spec_start ON rule_cron_spec
    (tenant_id, cron_id, start_at, id);

COMMENT ON TABLE rule_cron_spec IS '计划各修订的有效范围及冻结参数';
COMMENT ON COLUMN rule_cron_spec.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_cron_spec.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_cron_spec.cron_id IS '调度键';
COMMENT ON COLUMN rule_cron_spec.revision IS '调度修订';
COMMENT ON COLUMN rule_cron_spec.request_id IS '原登记请求';
COMMENT ON COLUMN rule_cron_spec.enabled IS '是否生效';
COMMENT ON COLUMN rule_cron_spec.installed IS '已确认登记';
COMMENT ON COLUMN rule_cron_spec.start_at IS '切换时刻';
COMMENT ON COLUMN rule_cron_spec.end_at IS '下次切换时刻';
COMMENT ON COLUMN rule_cron_spec.spec IS '规则、计划、原范围和权限引用';
COMMENT ON COLUMN rule_cron_spec.payload IS '计划参数定位';
COMMENT ON COLUMN rule_cron_spec.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_cron_spec.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_cron_spec.created_by IS '创建主体';
COMMENT ON COLUMN rule_cron_spec.updated_by IS '最近更新主体';

ALTER TABLE rule_cron_spec ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_cron_spec FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_cron_spec_tenant ON rule_cron_spec
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_cron_hint (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    cron_id                    uuid NOT NULL,
    sequence_no                bigint NOT NULL,
    cron_revision              bigint NOT NULL,
    fire_id                    uuid NOT NULL,
    fire_at                    timestamptz NOT NULL,
    payload_digest             bytea NOT NULL,
    status                     text NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_cron_hint PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_cron_hint_seq ON rule_cron_hint
    (tenant_id, cron_id, sequence_no);

COMMENT ON TABLE rule_cron_hint IS '定时器到期提示，等待调度流水验证';
COMMENT ON COLUMN rule_cron_hint.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_cron_hint.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_cron_hint.cron_id IS '计划';
COMMENT ON COLUMN rule_cron_hint.sequence_no IS '提示序号';
COMMENT ON COLUMN rule_cron_hint.cron_revision IS '计划修订';
COMMENT ON COLUMN rule_cron_hint.fire_id IS '到期事件';
COMMENT ON COLUMN rule_cron_hint.fire_at IS '发生时刻';
COMMENT ON COLUMN rule_cron_hint.payload_digest IS '原始摘要';
COMMENT ON COLUMN rule_cron_hint.status IS '待核实或已对照';
COMMENT ON COLUMN rule_cron_hint.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_cron_hint.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_cron_hint.created_by IS '创建主体';
COMMENT ON COLUMN rule_cron_hint.updated_by IS '最近更新主体';

ALTER TABLE rule_cron_hint ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_cron_hint FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_cron_hint_tenant ON rule_cron_hint
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_occurrence (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    cron_id                    uuid NOT NULL,
    sequence_no                bigint NOT NULL,
    cron_revision              bigint NOT NULL,
    rule_id                    uuid,
    binding_id                 uuid,
    version_id                 uuid,
    fire_at                    timestamptz NOT NULL,
    gap_end                    timestamptz,
    window_start               timestamptz,
    window_end                 timestamptz,
    deadline_at                timestamptz NOT NULL,
    read_id                    uuid,
    revision                   bigint NOT NULL DEFAULT 0,
    status                     text NOT NULL,
    reason                     text NOT NULL DEFAULT '',
    next_attempt_at            timestamptz,
    lease                      bigint NOT NULL DEFAULT 0,
    lease_until                timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_occurrence PRIMARY KEY (id),
    CONSTRAINT ck_rule_occurrence_seq CHECK (sequence_no > 0 AND cron_revision > 0)
);

CREATE UNIQUE INDEX uk_rule_occurrence_seq ON rule_occurrence
    (tenant_id, cron_id, sequence_no);
CREATE INDEX idx_rule_occurrence_ready ON rule_occurrence
    (tenant_id, next_attempt_at, id) WHERE next_attempt_at IS NOT NULL;
CREATE INDEX idx_rule_occurrence_binding ON rule_occurrence
    (tenant_id, rule_id, binding_id, fire_at, id);

COMMENT ON TABLE rule_occurrence IS '计划发生与缺口。首次结算按计划顺序推进';
COMMENT ON COLUMN rule_occurrence.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_occurrence.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_occurrence.cron_id IS '计划';
COMMENT ON COLUMN rule_occurrence.sequence_no IS '连续发生序号';
COMMENT ON COLUMN rule_occurrence.cron_revision IS '原调度修订';
COMMENT ON COLUMN rule_occurrence.rule_id IS '原规则';
COMMENT ON COLUMN rule_occurrence.binding_id IS '原绑定';
COMMENT ON COLUMN rule_occurrence.version_id IS '原版本';
COMMENT ON COLUMN rule_occurrence.fire_at IS '计划时刻或缺口起始';
COMMENT ON COLUMN rule_occurrence.gap_end IS '缺口右端点';
COMMENT ON COLUMN rule_occurrence.window_start IS '聚合窗口起点';
COMMENT ON COLUMN rule_occurrence.window_end IS '聚合窗口终点';
COMMENT ON COLUMN rule_occurrence.deadline_at IS '结算截止时刻';
COMMENT ON COLUMN rule_occurrence.read_id IS '原始聚合读取';
COMMENT ON COLUMN rule_occurrence.revision IS '可见结果修订';
COMMENT ON COLUMN rule_occurrence.status IS '结算阶段';
COMMENT ON COLUMN rule_occurrence.reason IS '缺口或失败证据';
COMMENT ON COLUMN rule_occurrence.next_attempt_at IS '最早领取时刻';
COMMENT ON COLUMN rule_occurrence.lease IS '租约代';
COMMENT ON COLUMN rule_occurrence.lease_until IS '领取截止';
COMMENT ON COLUMN rule_occurrence.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_occurrence.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_occurrence.created_by IS '创建主体';
COMMENT ON COLUMN rule_occurrence.updated_by IS '最近更新主体';

ALTER TABLE rule_occurrence ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_occurrence FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_occurrence_tenant ON rule_occurrence
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_aggregate_read (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    occurrence_id              uuid NOT NULL,
    correction                 boolean NOT NULL,
    expected_revision          bigint NOT NULL,
    revision                   bigint NOT NULL DEFAULT 0,
    status                     text NOT NULL,
    task_id                    uuid,
    request_id                 uuid,
    request_digest             bytea,
    initiator                  bytea,
    actor_id                   uuid,
    reason                     text NOT NULL DEFAULT '',
    deadline_at                timestamptz NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_aggregate_read PRIMARY KEY (id),
    CONSTRAINT ck_rule_aggregate_read_kind CHECK (correction = (task_id IS NOT NULL))
);

CREATE UNIQUE INDEX uk_rule_aggregate_read_request ON rule_aggregate_read
    (tenant_id, request_id) WHERE request_id IS NOT NULL;
CREATE UNIQUE INDEX uk_rule_aggregate_read_task ON rule_aggregate_read
    (tenant_id, task_id) WHERE task_id IS NOT NULL;
CREATE UNIQUE INDEX uk_rule_aggregate_read_active ON rule_aggregate_read
    (tenant_id, occurrence_id) WHERE status = 'READING';
CREATE INDEX idx_rule_aggregate_read_active ON rule_aggregate_read
    (tenant_id, status, deadline_at, id);

COMMENT ON TABLE rule_aggregate_read IS '每轮聚合读取及更正的请求、授权和结果发布标记';
COMMENT ON COLUMN rule_aggregate_read.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_aggregate_read.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_aggregate_read.occurrence_id IS '原始发生';
COMMENT ON COLUMN rule_aggregate_read.correction IS '是否为更正读取';
COMMENT ON COLUMN rule_aggregate_read.expected_revision IS '原始结果修订';
COMMENT ON COLUMN rule_aggregate_read.revision IS '发布修订';
COMMENT ON COLUMN rule_aggregate_read.status IS '读取状态';
COMMENT ON COLUMN rule_aggregate_read.task_id IS '对应任务';
COMMENT ON COLUMN rule_aggregate_read.request_id IS '用户更正请求';
COMMENT ON COLUMN rule_aggregate_read.request_digest IS '防止同号异义的受理摘要';
COMMENT ON COLUMN rule_aggregate_read.initiator IS '更正发起授权';
COMMENT ON COLUMN rule_aggregate_read.actor_id IS '发起者';
COMMENT ON COLUMN rule_aggregate_read.reason IS '更正原因';
COMMENT ON COLUMN rule_aggregate_read.deadline_at IS '最迟读取时刻';
COMMENT ON COLUMN rule_aggregate_read.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_aggregate_read.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_aggregate_read.created_by IS '创建主体';
COMMENT ON COLUMN rule_aggregate_read.updated_by IS '最近更新主体';

ALTER TABLE rule_aggregate_read ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_aggregate_read FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_aggregate_read_tenant ON rule_aggregate_read
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_aggregate_batch (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    read_id                    uuid NOT NULL,
    batch_no                   bigint NOT NULL,
    request_id                 uuid NOT NULL,
    request_digest             bytea NOT NULL,
    position_no                bigint NOT NULL,
    devices                    bytea NOT NULL,
    status                     text NOT NULL,
    next_attempt_at            timestamptz NOT NULL,
    stage                      bytea,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_aggregate_batch PRIMARY KEY (id),
    CONSTRAINT ck_rule_aggregate_batch_batch CHECK (batch_no > 0 AND position_no > 0 AND octet_length(request_digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_aggregate_batch_request ON rule_aggregate_batch
    (tenant_id, request_id);
CREATE UNIQUE INDEX uk_rule_aggregate_batch_batch ON rule_aggregate_batch
    (tenant_id, read_id, batch_no);
CREATE INDEX idx_rule_aggregate_batch_active ON rule_aggregate_batch
    (tenant_id, read_id, status, batch_no);

COMMENT ON TABLE rule_aggregate_batch IS '同一读取轮的设备分片，重试不得改变页编号和请求';
COMMENT ON COLUMN rule_aggregate_batch.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_aggregate_batch.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_aggregate_batch.read_id IS '轮次';
COMMENT ON COLUMN rule_aggregate_batch.batch_no IS '同轮页号';
COMMENT ON COLUMN rule_aggregate_batch.request_id IS '重试不变的请求';
COMMENT ON COLUMN rule_aggregate_batch.request_digest IS '请求身份摘要';
COMMENT ON COLUMN rule_aggregate_batch.position_no IS '首个设备全局序号';
COMMENT ON COLUMN rule_aggregate_batch.devices IS '原始设备列表';
COMMENT ON COLUMN rule_aggregate_batch.status IS '当前读取状态';
COMMENT ON COLUMN rule_aggregate_batch.next_attempt_at IS '最早读取时刻';
COMMENT ON COLUMN rule_aggregate_batch.stage IS '全页暂存结果';
COMMENT ON COLUMN rule_aggregate_batch.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_aggregate_batch.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_aggregate_batch.created_by IS '创建主体';
COMMENT ON COLUMN rule_aggregate_batch.updated_by IS '最近更新主体';

ALTER TABLE rule_aggregate_batch ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_aggregate_batch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_aggregate_batch_tenant ON rule_aggregate_batch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_aggregate_result (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    occurrence_id              uuid NOT NULL,
    binding_id                 uuid NOT NULL,
    version_id                 uuid NOT NULL,
    object_id                  uuid NOT NULL,
    position_no                bigint NOT NULL,
    window_start               timestamptz NOT NULL,
    window_end                 timestamptz NOT NULL,
    query_digest               bytea NOT NULL,
    result_revision            bigint NOT NULL,
    result                     bytea NOT NULL,
    settled_at                 timestamptz,
    task_id                    uuid,
    difference                 bytea,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_aggregate_result PRIMARY KEY (id),
    CONSTRAINT ck_rule_aggregate_result_rev CHECK (result_revision > 0 AND position_no > 0)
);

CREATE UNIQUE INDEX uk_rule_aggregate_result_result ON rule_aggregate_result
    (tenant_id, binding_id, version_id, object_id, window_start, window_end, query_digest, result_revision);
CREATE UNIQUE INDEX uk_rule_aggregate_result_item ON rule_aggregate_result
    (tenant_id, occurrence_id, position_no, result_revision);
CREATE INDEX idx_rule_aggregate_result_pending ON rule_aggregate_result
    (tenant_id, occurrence_id, position_no) WHERE settled_at IS NULL;
CREATE INDEX idx_rule_aggregate_result_changed ON rule_aggregate_result
    (tenant_id, task_id, object_id) WHERE task_id IS NOT NULL;

COMMENT ON TABLE rule_aggregate_result IS '已冻结统计结果或计划对象以及独立处置证据';
COMMENT ON COLUMN rule_aggregate_result.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_aggregate_result.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_aggregate_result.occurrence_id IS '所属计划发生';
COMMENT ON COLUMN rule_aggregate_result.binding_id IS '绑定';
COMMENT ON COLUMN rule_aggregate_result.version_id IS '固定版本';
COMMENT ON COLUMN rule_aggregate_result.object_id IS '设备或无来源的绑定';
COMMENT ON COLUMN rule_aggregate_result.position_no IS '原始设备序号';
COMMENT ON COLUMN rule_aggregate_result.window_start IS '聚合窗口起点或计划时刻';
COMMENT ON COLUMN rule_aggregate_result.window_end IS '聚合窗口终点或计划时刻';
COMMENT ON COLUMN rule_aggregate_result.query_digest IS '固定统计定义摘要';
COMMENT ON COLUMN rule_aggregate_result.result_revision IS '当前结果修订';
COMMENT ON COLUMN rule_aggregate_result.result IS '统计值、质量与查询时刻';
COMMENT ON COLUMN rule_aggregate_result.settled_at IS '首次正式处置时刻';
COMMENT ON COLUMN rule_aggregate_result.task_id IS '更正任务';
COMMENT ON COLUMN rule_aggregate_result.difference IS '仅更正任务可见的变化';
COMMENT ON COLUMN rule_aggregate_result.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_aggregate_result.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_aggregate_result.created_by IS '创建主体';
COMMENT ON COLUMN rule_aggregate_result.updated_by IS '最近更新主体';

ALTER TABLE rule_aggregate_result ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_aggregate_result FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_aggregate_result_tenant ON rule_aggregate_result
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_quota (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    quota_type                 text NOT NULL,
    used                       bigint NOT NULL,
    reserved_at                timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_quota PRIMARY KEY (id),
    CONSTRAINT ck_rule_quota_used CHECK (used >= 0)
);

CREATE UNIQUE INDEX uk_rule_quota_quota ON rule_quota
    (tenant_id, quota_type);

COMMENT ON TABLE rule_quota IS '按租户受约束的在途更正及归档补偿额度';
COMMENT ON COLUMN rule_quota.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_quota.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_quota.quota_type IS '类型';
COMMENT ON COLUMN rule_quota.used IS '当前已占用数量';
COMMENT ON COLUMN rule_quota.reserved_at IS '最近计费起点';
COMMENT ON COLUMN rule_quota.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_quota.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_quota.created_by IS '创建主体';
COMMENT ON COLUMN rule_quota.updated_by IS '最近更新主体';

ALTER TABLE rule_quota ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_quota FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_quota_tenant ON rule_quota
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_inspection (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    scheduled_date             date NOT NULL,
    checked_at                 timestamptz,
    orphan_count               bigint NOT NULL DEFAULT 0,
    evidence                   bytea,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_inspection PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_inspection_schedule ON rule_inspection
    (tenant_id, scheduled_date);

COMMENT ON TABLE rule_inspection IS '按可信 UTC 日去重的逻辑孤儿巡检结论';
COMMENT ON COLUMN rule_inspection.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_inspection.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_inspection.scheduled_date IS '计划巡检日';
COMMENT ON COLUMN rule_inspection.checked_at IS '完成时刻';
COMMENT ON COLUMN rule_inspection.orphan_count IS '已确认孤儿数';
COMMENT ON COLUMN rule_inspection.evidence IS '脱敏分类计数';
COMMENT ON COLUMN rule_inspection.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_inspection.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_inspection.created_by IS '创建主体';
COMMENT ON COLUMN rule_inspection.updated_by IS '最近更新主体';

ALTER TABLE rule_inspection ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_inspection FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_inspection_tenant ON rule_inspection
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE IF EXISTS rule_inspection;
DROP TABLE IF EXISTS rule_quota;
DROP TABLE IF EXISTS rule_aggregate_result;
DROP TABLE IF EXISTS rule_aggregate_batch;
DROP TABLE IF EXISTS rule_aggregate_read;
DROP TABLE IF EXISTS rule_occurrence;
DROP TABLE IF EXISTS rule_cron_hint;
DROP TABLE IF EXISTS rule_cron_spec;
DROP TABLE IF EXISTS rule_cron;
DROP TABLE IF EXISTS rule_timer_intent;
DROP TABLE IF EXISTS rule_wait;
