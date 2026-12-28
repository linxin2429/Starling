-- 规则输入、状态、执行和已决定动作。仅应用租户事务可以读写。
-- +goose Up
CREATE TABLE rule_input (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    consumer                   text NOT NULL,
    input_mid                  uuid NOT NULL,
    root_mid                   uuid NOT NULL,
    causation_mid              uuid,
    hop                        bigint NOT NULL,
    object_type                text NOT NULL,
    object_id                  uuid NOT NULL,
    received_at                timestamptz NOT NULL,
    catalog_generation         bigint NOT NULL,
    input_digest               bytea NOT NULL,
    decision_digest            bytea NOT NULL,
    candidates                 bytea NOT NULL,
    frame_cipher               bytea,
    key_version                bigint,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_input PRIMARY KEY (id),
    CONSTRAINT ck_rule_input_hop CHECK (hop BETWEEN 0 AND 8),
    CONSTRAINT ck_rule_input_digest CHECK (octet_length(input_digest) = 32 AND octet_length(decision_digest) = 32),
    CONSTRAINT ck_rule_input_cipher CHECK ((frame_cipher IS NULL) = (key_version IS NULL))
);

CREATE UNIQUE INDEX uk_rule_input_consumer_mid ON rule_input
    (tenant_id, consumer, input_mid);
CREATE INDEX idx_rule_input_root ON rule_input
    (tenant_id, root_mid, created_at, id);
CREATE INDEX idx_rule_input_age ON rule_input
    (tenant_id, created_at, id);

COMMENT ON TABLE rule_input IS '一个已决定输入的完整清单，消息重复时验证原始摘要';
COMMENT ON COLUMN rule_input.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_input.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_input.consumer IS '消费入口';
COMMENT ON COLUMN rule_input.input_mid IS '输入事件编号';
COMMENT ON COLUMN rule_input.root_mid IS '根因事件';
COMMENT ON COLUMN rule_input.causation_mid IS '直接前因';
COMMENT ON COLUMN rule_input.hop IS '链路深度';
COMMENT ON COLUMN rule_input.object_type IS '业务对象类别';
COMMENT ON COLUMN rule_input.object_id IS '业务对象编号';
COMMENT ON COLUMN rule_input.received_at IS '首次可信接收时刻';
COMMENT ON COLUMN rule_input.catalog_generation IS '候选目录代';
COMMENT ON COLUMN rule_input.input_digest IS '原始载荷摘要';
COMMENT ON COLUMN rule_input.decision_digest IS '提交的候选和输出身份摘要';
COMMENT ON COLUMN rule_input.candidates IS '完整候选绑定与修订';
COMMENT ON COLUMN rule_input.frame_cipher IS '裁剪后的依赖与冻结参数密文';
COMMENT ON COLUMN rule_input.key_version IS '数据密钥版本';
COMMENT ON COLUMN rule_input.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_input.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_input.created_by IS '创建主体';
COMMENT ON COLUMN rule_input.updated_by IS '最近更新主体';

ALTER TABLE rule_input ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_input FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_input_tenant ON rule_input
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_state_head (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    binding_id                 uuid NOT NULL,
    object_type                text NOT NULL,
    object_id                  uuid NOT NULL,
    node_id                    text NOT NULL,
    state_id                   uuid NOT NULL,
    state_epoch                uuid NOT NULL,
    semantic                   bytea NOT NULL,
    valid_from                 timestamptz NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_state_head PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_state_head_node ON rule_state_head
    (tenant_id, binding_id, object_type, object_id, node_id);

COMMENT ON TABLE rule_state_head IS '每个有状态对象唯一的当前检查点';
COMMENT ON COLUMN rule_state_head.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_state_head.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_state_head.binding_id IS '绑定编号';
COMMENT ON COLUMN rule_state_head.object_type IS '对象类别';
COMMENT ON COLUMN rule_state_head.object_id IS '业务对象';
COMMENT ON COLUMN rule_state_head.node_id IS '状态节点';
COMMENT ON COLUMN rule_state_head.state_id IS '当前检查点';
COMMENT ON COLUMN rule_state_head.state_epoch IS '当前有效语义代';
COMMENT ON COLUMN rule_state_head.semantic IS '有效语义摘要';
COMMENT ON COLUMN rule_state_head.valid_from IS '当前状态段生效时刻';
COMMENT ON COLUMN rule_state_head.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_state_head.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_state_head.created_by IS '创建主体';
COMMENT ON COLUMN rule_state_head.updated_by IS '最近更新主体';

ALTER TABLE rule_state_head ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_state_head FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_state_head_tenant ON rule_state_head
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_state (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    head_id                    uuid NOT NULL,
    state_epoch                uuid NOT NULL,
    state_revision             bigint NOT NULL,
    wait_id                    uuid NOT NULL,
    semantic                   bytea NOT NULL,
    valid_from                 timestamptz NOT NULL,
    watermark                  timestamptz,
    active                     boolean NOT NULL,
    possibly_active            boolean NOT NULL,
    started_at                 timestamptz,
    state_digest               bytea NOT NULL,
    snapshot                   bytea NOT NULL,
    key_version                bigint NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_state PRIMARY KEY (id),
    CONSTRAINT ck_rule_state_rev CHECK (state_revision > 0 AND key_version > 0),
    CONSTRAINT ck_rule_state_digest CHECK (octet_length(state_digest) = 32 AND octet_length(semantic) = 32)
);

CREATE UNIQUE INDEX uk_rule_state_epoch ON rule_state
    (tenant_id, head_id, state_epoch);
CREATE UNIQUE INDEX uk_rule_state_wait ON rule_state
    (tenant_id, wait_id);

COMMENT ON TABLE rule_state IS '按修订核验的持久检查点，含已验证的乱序队列';
COMMENT ON COLUMN rule_state.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_state.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_state.head_id IS '关联状态头';
COMMENT ON COLUMN rule_state.state_epoch IS '状态代';
COMMENT ON COLUMN rule_state.state_revision IS '已提交修订';
COMMENT ON COLUMN rule_state.wait_id IS '固定等待编号';
COMMENT ON COLUMN rule_state.semantic IS '有效语义摘要';
COMMENT ON COLUMN rule_state.valid_from IS '状态段生效时刻';
COMMENT ON COLUMN rule_state.watermark IS '已结算水位';
COMMENT ON COLUMN rule_state.active IS '告警活动位';
COMMENT ON COLUMN rule_state.possibly_active IS '仅待新证据确认恢复的旧活动标记';
COMMENT ON COLUMN rule_state.started_at IS '当前连续区间起点';
COMMENT ON COLUMN rule_state.state_digest IS '原始状态摘要';
COMMENT ON COLUMN rule_state.snapshot IS '状态密文';
COMMENT ON COLUMN rule_state.key_version IS '数据密钥版本';
COMMENT ON COLUMN rule_state.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_state.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_state.created_by IS '创建主体';
COMMENT ON COLUMN rule_state.updated_by IS '最近更新主体';

ALTER TABLE rule_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_state FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_state_tenant ON rule_state
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_guard (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    kind                       text NOT NULL,
    owner_id                   uuid NOT NULL,
    object_id                  uuid NOT NULL,
    accounted_at               timestamptz,
    tokens                     bigint NOT NULL DEFAULT 0,
    last_at                    timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_guard PRIMARY KEY (id),
    CONSTRAINT ck_rule_guard_tokens CHECK (tokens >= 0)
);

CREATE UNIQUE INDEX uk_rule_guard_owner ON rule_guard
    (tenant_id, kind, owner_id, object_id);

COMMENT ON TABLE rule_guard IS '按原规则与对象核实频率和冷却的持久额度';
COMMENT ON COLUMN rule_guard.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_guard.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_guard.kind IS '额度类别';
COMMENT ON COLUMN rule_guard.owner_id IS '规则或绑定';
COMMENT ON COLUMN rule_guard.object_id IS '业务对象或规则';
COMMENT ON COLUMN rule_guard.accounted_at IS '额度记账时刻';
COMMENT ON COLUMN rule_guard.tokens IS '剩余十亿分之一令牌数';
COMMENT ON COLUMN rule_guard.last_at IS '最近放行时刻';
COMMENT ON COLUMN rule_guard.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_guard.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_guard.created_by IS '创建主体';
COMMENT ON COLUMN rule_guard.updated_by IS '最近更新主体';

ALTER TABLE rule_guard ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_guard FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_guard_tenant ON rule_guard
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_path (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    root_mid                   uuid NOT NULL,
    binding_id                 uuid NOT NULL,
    object_id                  uuid NOT NULL,
    execution_id               uuid NOT NULL,
    lineage                    bytea NOT NULL,
    path_digest                bytea NOT NULL,
    input_mid                  uuid NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_path PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_path_path ON rule_path
    (tenant_id, root_mid, binding_id, object_id, path_digest);
CREATE UNIQUE INDEX uk_rule_path_execution ON rule_path
    (tenant_id, execution_id);

COMMENT ON TABLE rule_path IS '已触发路径的根链去重证据';
COMMENT ON COLUMN rule_path.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_path.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_path.root_mid IS '根因事件';
COMMENT ON COLUMN rule_path.binding_id IS '绑定';
COMMENT ON COLUMN rule_path.object_id IS '对象';
COMMENT ON COLUMN rule_path.execution_id IS '本轮执行，用于反馈按原动作反查';
COMMENT ON COLUMN rule_path.lineage IS '不含载荷的祖先路径和分支';
COMMENT ON COLUMN rule_path.path_digest IS '路径摘要';
COMMENT ON COLUMN rule_path.input_mid IS '原始输入';
COMMENT ON COLUMN rule_path.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_path.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_path.created_by IS '创建主体';
COMMENT ON COLUMN rule_path.updated_by IS '最近更新主体';

ALTER TABLE rule_path ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_path FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_path_tenant ON rule_path
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_execution (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    input_id                   uuid NOT NULL,
    input_mid                  uuid NOT NULL,
    root_mid                   uuid NOT NULL,
    causation_mid              uuid,
    hop                        bigint NOT NULL,
    rule_id                    uuid NOT NULL,
    binding_id                 uuid NOT NULL,
    binding_revision           bigint NOT NULL,
    version_id                 uuid NOT NULL,
    release_id                 uuid,
    scope_revision             bigint NOT NULL,
    grant_id                   uuid,
    object_type                text NOT NULL,
    object_id                  uuid NOT NULL,
    state_id                   uuid,
    state_revision             bigint,
    output_ordinal             bigint NOT NULL DEFAULT 1,
    source_kind                text NOT NULL,
    status                     text NOT NULL,
    reason                     text NOT NULL DEFAULT '',
    revision                   bigint NOT NULL,
    deadline_at                timestamptz NOT NULL,
    completed_at               timestamptz,
    action_count               bigint NOT NULL,
    failed_count               bigint NOT NULL,
    restricted                 boolean NOT NULL,
    trace                      bytea NOT NULL,
    cursor_cipher              bytea,
    key_version                bigint,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_execution PRIMARY KEY (id),
    CONSTRAINT ck_rule_execution_rev CHECK (revision > 0 AND binding_revision > 0 AND hop BETWEEN 0 AND 8),
    CONSTRAINT ck_rule_execution_counts CHECK (action_count >= failed_count AND failed_count >= 0),
    CONSTRAINT ck_rule_execution_cipher CHECK ((cursor_cipher IS NULL) = (key_version IS NULL))
);

CREATE UNIQUE INDEX uk_rule_execution_output ON rule_execution
    (tenant_id, input_id, binding_id, object_id, output_ordinal);
CREATE UNIQUE INDEX uk_rule_execution_revision ON rule_execution
    (tenant_id, state_id, state_revision, output_ordinal) WHERE state_id IS NOT NULL;
CREATE INDEX idx_rule_execution_rule ON rule_execution
    (tenant_id, rule_id, created_at, id);
CREATE INDEX idx_rule_execution_input ON rule_execution
    (tenant_id, input_mid, id);
CREATE INDEX idx_rule_execution_root ON rule_execution
    (tenant_id, root_mid, id);
CREATE INDEX idx_rule_execution_pending ON rule_execution
    (tenant_id, deadline_at, id) WHERE completed_at IS NULL;

COMMENT ON TABLE rule_execution IS '正式执行及分支汇合游标，重试和恢复均保留初次期限';
COMMENT ON COLUMN rule_execution.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_execution.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_execution.input_id IS '原始决定';
COMMENT ON COLUMN rule_execution.input_mid IS '输入事件';
COMMENT ON COLUMN rule_execution.root_mid IS '根因事件';
COMMENT ON COLUMN rule_execution.causation_mid IS '直接前因';
COMMENT ON COLUMN rule_execution.hop IS '链路深度';
COMMENT ON COLUMN rule_execution.rule_id IS '规则';
COMMENT ON COLUMN rule_execution.binding_id IS '绑定';
COMMENT ON COLUMN rule_execution.binding_revision IS '绑定修订';
COMMENT ON COLUMN rule_execution.version_id IS '版本';
COMMENT ON COLUMN rule_execution.release_id IS '发布代';
COMMENT ON COLUMN rule_execution.scope_revision IS '范围修订';
COMMENT ON COLUMN rule_execution.grant_id IS '原始授权';
COMMENT ON COLUMN rule_execution.object_type IS '对象类别';
COMMENT ON COLUMN rule_execution.object_id IS '对象编号';
COMMENT ON COLUMN rule_execution.state_id IS '产生本执行的状态键';
COMMENT ON COLUMN rule_execution.state_revision IS '产生本执行的状态修订';
COMMENT ON COLUMN rule_execution.output_ordinal IS '原决定中的输出序号';
COMMENT ON COLUMN rule_execution.source_kind IS '输入类型';
COMMENT ON COLUMN rule_execution.status IS '当前执行结论';
COMMENT ON COLUMN rule_execution.reason IS '脱敏原因码';
COMMENT ON COLUMN rule_execution.revision IS '运行修订';
COMMENT ON COLUMN rule_execution.deadline_at IS '执行总截止';
COMMENT ON COLUMN rule_execution.completed_at IS '完成时间';
COMMENT ON COLUMN rule_execution.action_count IS '动作数量';
COMMENT ON COLUMN rule_execution.failed_count IS '失败数量';
COMMENT ON COLUMN rule_execution.restricted IS '仅授权全量可见';
COMMENT ON COLUMN rule_execution.trace IS '脱敏分支轨迹';
COMMENT ON COLUMN rule_execution.cursor_cipher IS '原始执行游标密文';
COMMENT ON COLUMN rule_execution.key_version IS '数据密钥版本';
COMMENT ON COLUMN rule_execution.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_execution.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_execution.created_by IS '创建主体';
COMMENT ON COLUMN rule_execution.updated_by IS '最近更新主体';

ALTER TABLE rule_execution ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_execution FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_execution_tenant ON rule_execution
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_branch (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    execution_id               uuid NOT NULL,
    branch_path                text NOT NULL,
    action_id                  uuid NOT NULL,
    completion                 text NOT NULL,
    gate_status                text NOT NULL DEFAULT '',
    gate_satisfied_at          timestamptz,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_branch PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_branch_branch ON rule_branch
    (tenant_id, execution_id, branch_path);
CREATE UNIQUE INDEX uk_rule_branch_action ON rule_branch
    (tenant_id, action_id);

COMMENT ON TABLE rule_branch IS '每个已选择分支的门槛和放行证据';
COMMENT ON COLUMN rule_branch.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_branch.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_branch.execution_id IS '原执行';
COMMENT ON COLUMN rule_branch.branch_path IS '固定分支路径';
COMMENT ON COLUMN rule_branch.action_id IS '对应动作';
COMMENT ON COLUMN rule_branch.completion IS '门槛';
COMMENT ON COLUMN rule_branch.gate_status IS '门槛结论';
COMMENT ON COLUMN rule_branch.gate_satisfied_at IS '首次放行时刻';
COMMENT ON COLUMN rule_branch.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_branch.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_branch.created_by IS '创建主体';
COMMENT ON COLUMN rule_branch.updated_by IS '最近更新主体';

ALTER TABLE rule_branch ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_branch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_branch_tenant ON rule_branch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_action (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    execution_id               uuid NOT NULL,
    node_id                    text NOT NULL,
    kind                       text NOT NULL,
    work_class                 text NOT NULL,
    step_path                  text NOT NULL,
    review_key                 uuid,
    review_cursor_id           uuid,
    prepare_failure            text NOT NULL DEFAULT '',
    request_id                 uuid NOT NULL,
    retry_id                   uuid,
    status                     text NOT NULL,
    reason                     text NOT NULL DEFAULT '',
    revision                   bigint NOT NULL DEFAULT 1,
    downstream_id              text NOT NULL DEFAULT '',
    downstream_revision        bigint NOT NULL DEFAULT 0,
    attempts                   bigint NOT NULL DEFAULT 0,
    attempt_id                 uuid,
    deadline_at                timestamptz NOT NULL,
    accepted_at                timestamptz,
    completed_at               timestamptz,
    gate_satisfied_at          timestamptz,
    reconcile_until            timestamptz,
    retryable                  boolean NOT NULL DEFAULT false,
    armed                      boolean NOT NULL DEFAULT false,
    next_attempt_at            timestamptz,
    lease                      bigint NOT NULL DEFAULT 0,
    lease_until                timestamptz,
    material                   bytea NOT NULL,
    material_digest            bytea NOT NULL,
    key_version                bigint NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_action PRIMARY KEY (id),
    CONSTRAINT ck_rule_action_version CHECK (revision > 0 AND lease >= 0 AND downstream_revision >= 0 AND attempts >= 0),
    CONSTRAINT ck_rule_action_cipher CHECK (octet_length(material_digest) = 32 AND key_version > 0)
);

CREATE UNIQUE INDEX uk_rule_action_path ON rule_action
    (tenant_id, execution_id, step_path);
CREATE UNIQUE INDEX uk_rule_action_review ON rule_action
    (tenant_id, review_key) WHERE review_key IS NOT NULL;
CREATE INDEX idx_rule_action_review_cursor ON rule_action
    (tenant_id, review_cursor_id, id) WHERE review_cursor_id IS NOT NULL;
CREATE UNIQUE INDEX uk_rule_action_request ON rule_action
    (tenant_id, request_id);
CREATE INDEX idx_rule_action_claims ON rule_action
    (tenant_id, work_class, next_attempt_at, id) WHERE next_attempt_at IS NOT NULL;
CREATE INDEX idx_rule_action_leases ON rule_action
    (tenant_id, lease_until, id) WHERE lease_until IS NOT NULL;
CREATE INDEX idx_rule_action_execution ON rule_action
    (tenant_id, execution_id, id);

COMMENT ON TABLE rule_action IS '可领取的固定派发动作与下游结果投影';
COMMENT ON COLUMN rule_action.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_action.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_action.execution_id IS '关联执行';
COMMENT ON COLUMN rule_action.node_id IS '节点标识';
COMMENT ON COLUMN rule_action.kind IS '实际动作类型';
COMMENT ON COLUMN rule_action.work_class IS '工作池';
COMMENT ON COLUMN rule_action.step_path IS '不可变分支路径';
COMMENT ON COLUMN rule_action.review_key IS '托管首次进入受限时的唯一活动键';
COMMENT ON COLUMN rule_action.review_cursor_id IS '未编号信号当前待复核的策略游标';
COMMENT ON COLUMN rule_action.prepare_failure IS '已确定的目标拒绝原因';
COMMENT ON COLUMN rule_action.request_id IS '原业务请求';
COMMENT ON COLUMN rule_action.retry_id IS '本次人工重试请求';
COMMENT ON COLUMN rule_action.status IS '业务状态';
COMMENT ON COLUMN rule_action.reason IS '状态原因';
COMMENT ON COLUMN rule_action.revision IS '本地修订';
COMMENT ON COLUMN rule_action.downstream_id IS '下游业务标识';
COMMENT ON COLUMN rule_action.downstream_revision IS '已核实的下游修订';
COMMENT ON COLUMN rule_action.attempts IS '领取次数';
COMMENT ON COLUMN rule_action.attempt_id IS '当次独立领取编号';
COMMENT ON COLUMN rule_action.deadline_at IS '原始业务截止';
COMMENT ON COLUMN rule_action.accepted_at IS '下游受理证据';
COMMENT ON COLUMN rule_action.completed_at IS '真实完成时刻';
COMMENT ON COLUMN rule_action.gate_satisfied_at IS '首次放行时刻';
COMMENT ON COLUMN rule_action.reconcile_until IS '最迟自动核实时刻';
COMMENT ON COLUMN rule_action.retryable IS '明确可重试';
COMMENT ON COLUMN rule_action.armed IS '已登记即将进行外部操作';
COMMENT ON COLUMN rule_action.next_attempt_at IS '下次领取时刻';
COMMENT ON COLUMN rule_action.lease IS '租约代';
COMMENT ON COLUMN rule_action.lease_until IS '当前领取截止';
COMMENT ON COLUMN rule_action.material IS '冻结动作与原权限材料密文';
COMMENT ON COLUMN rule_action.material_digest IS '动作材料摘要';
COMMENT ON COLUMN rule_action.key_version IS '数据密钥版本';
COMMENT ON COLUMN rule_action.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_action.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_action.created_by IS '创建主体';
COMMENT ON COLUMN rule_action.updated_by IS '最近更新主体';

ALTER TABLE rule_action ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_action FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_action_tenant ON rule_action
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_action_scope (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    action_id                  uuid NOT NULL,
    role                       text NOT NULL,
    binding_id                 uuid NOT NULL,
    binding_revision           bigint NOT NULL,
    selector_id                uuid,
    device_id                  uuid NOT NULL,
    membership_segment_id      uuid NOT NULL,
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_action_scope PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_action_scope_role ON rule_action_scope
    (tenant_id, action_id, role, binding_id, selector_id, device_id);
CREATE INDEX idx_rule_action_scope_membership ON rule_action_scope
    (tenant_id, membership_segment_id, action_id);

COMMENT ON TABLE rule_action_scope IS '动作依赖的完整成员段及原选择依据';
COMMENT ON COLUMN rule_action_scope.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_action_scope.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_action_scope.action_id IS '所属动作';
COMMENT ON COLUMN rule_action_scope.role IS '关联角色';
COMMENT ON COLUMN rule_action_scope.binding_id IS '固定绑定';
COMMENT ON COLUMN rule_action_scope.binding_revision IS '绑定修订';
COMMENT ON COLUMN rule_action_scope.selector_id IS '原选择器';
COMMENT ON COLUMN rule_action_scope.device_id IS '设备';
COMMENT ON COLUMN rule_action_scope.membership_segment_id IS '连续成员段';
COMMENT ON COLUMN rule_action_scope.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_action_scope.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_action_scope.created_by IS '创建主体';
COMMENT ON COLUMN rule_action_scope.updated_by IS '最近更新主体';

ALTER TABLE rule_action_scope ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_action_scope FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_action_scope_tenant ON rule_action_scope
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_execution_log (
    id                         uuid NOT NULL,
    tenant_id                  uuid NOT NULL,
    execution_id               uuid NOT NULL,
    action_id                  uuid,
    revision                   bigint NOT NULL,
    operation                  text NOT NULL,
    status                     text NOT NULL,
    reason                     text NOT NULL DEFAULT '',
    created_at                 timestamptz NOT NULL,
    updated_at                 timestamptz NOT NULL,
    created_by                 text NOT NULL DEFAULT 'system:rule',
    updated_by                 text NOT NULL DEFAULT 'system:rule',
    CONSTRAINT pk_rule_execution_log PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_rule_execution_log_execution ON rule_execution_log
    (tenant_id, execution_id, created_at, id);

COMMENT ON TABLE rule_execution_log IS '执行与分支尝试的脱敏流水，按 UTC 月分区';
COMMENT ON COLUMN rule_execution_log.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_execution_log.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_execution_log.execution_id IS '关联执行';
COMMENT ON COLUMN rule_execution_log.action_id IS '可选分支';
COMMENT ON COLUMN rule_execution_log.revision IS '执行或动作修订';
COMMENT ON COLUMN rule_execution_log.operation IS '操作种类';
COMMENT ON COLUMN rule_execution_log.status IS '本次结论';
COMMENT ON COLUMN rule_execution_log.reason IS '原因码';
COMMENT ON COLUMN rule_execution_log.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_execution_log.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_execution_log.created_by IS '创建主体';
COMMENT ON COLUMN rule_execution_log.updated_by IS '最近更新主体';

ALTER TABLE rule_execution_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_execution_log FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_execution_log_tenant ON rule_execution_log
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE IF EXISTS rule_execution_log;
DROP TABLE IF EXISTS rule_action_scope;
DROP TABLE IF EXISTS rule_action;
DROP TABLE IF EXISTS rule_branch;
DROP TABLE IF EXISTS rule_execution;
DROP TABLE IF EXISTS rule_path;
DROP TABLE IF EXISTS rule_guard;
DROP TABLE IF EXISTS rule_state;
DROP TABLE IF EXISTS rule_state_head;
DROP TABLE IF EXISTS rule_input;
