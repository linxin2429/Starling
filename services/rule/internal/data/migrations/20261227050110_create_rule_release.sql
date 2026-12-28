-- 规则发布与生效区间。绑定、成员和交接序号受同一租户目录锁保护。
-- +goose Up
CREATE TABLE rule_release (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    version_id                uuid NOT NULL,
    task_id                   uuid NOT NULL,
    batch_index               bigint NOT NULL,
    grant_id                  uuid NOT NULL,
    operation                 text NOT NULL,
    control                   bytea NOT NULL,
    base_generation           bigint NOT NULL,
    generation                bigint,
    digest                    bytea NOT NULL,
    reason                    text NOT NULL,
    state                     text NOT NULL,
    effective_at              timestamptz,
    ready_count               bigint NOT NULL,
    failure_reason            text NOT NULL,
    policy_id                 uuid,
    policy_revision           bigint,
    previous_revision         bigint,
    request_hash              bytea NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_release PRIMARY KEY (id),
    CONSTRAINT ck_rule_release_batch CHECK (batch_index=0 OR (batch_index BETWEEN 1 AND 99 AND operation IN ('ENABLE','DISABLE'))),
    CONSTRAINT ck_rule_release_digest CHECK (octet_length(digest) = 32 AND octet_length(request_hash) = 32),
    CONSTRAINT ck_rule_release_state CHECK (state IN ('PREPARING','COMMITTED','CANCELED','FAILED')),
    CONSTRAINT ck_rule_release_active CHECK ((state = 'COMMITTED') = (effective_at IS NOT NULL AND generation IS NOT NULL)),
    CONSTRAINT ck_rule_release_policy CHECK ((policy_id IS NULL) = (policy_revision IS NULL))
);

CREATE INDEX idx_rule_release_rule ON rule_release (tenant_id, rule_id, created_at, id);
CREATE UNIQUE INDEX uk_rule_release_preparing ON rule_release (tenant_id, rule_id) WHERE state = 'PREPARING' AND batch_index=0;
CREATE UNIQUE INDEX uk_rule_release_task ON rule_release (tenant_id, task_id, batch_index);
CREATE UNIQUE INDEX uk_rule_release_policy ON rule_release (tenant_id, policy_id, policy_revision) WHERE policy_id IS NOT NULL;
CREATE INDEX idx_rule_release_version ON rule_release (tenant_id, version_id, id);
CREATE INDEX idx_rule_release_grant ON rule_release (tenant_id, grant_id, id);

COMMENT ON TABLE rule_release IS '发布候选、准备进度和原子切换结果（租户级，强制 RLS）';
COMMENT ON COLUMN rule_release.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_release.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_release.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_release.version_id IS '逻辑版本 UUID';
COMMENT ON COLUMN rule_release.batch_index IS '同一启停任务下保留不同逻辑版本的发布项序号，0 为主发布';
COMMENT ON COLUMN rule_release.task_id IS '发布任务 UUID';
COMMENT ON COLUMN rule_release.grant_id IS '原始授权 UUID';
COMMENT ON COLUMN rule_release.control IS '受控场景启停来源与原授权，不含载荷';
COMMENT ON COLUMN rule_release.operation IS '发布、启停、回滚或托管变更类型';
COMMENT ON COLUMN rule_release.base_generation IS '提交候选时的目录代';
COMMENT ON COLUMN rule_release.generation IS '切换提交后的目录代';
COMMENT ON COLUMN rule_release.digest IS '候选内容及预览的摘要';
COMMENT ON COLUMN rule_release.reason IS '经授权的变更理由';
COMMENT ON COLUMN rule_release.state IS '准备、提交、失败或取消';
COMMENT ON COLUMN rule_release.effective_at IS '统一生效时刻';
COMMENT ON COLUMN rule_release.ready_count IS '生效前确认的副本数量';
COMMENT ON COLUMN rule_release.failure_reason IS '受控失败原因码';
COMMENT ON COLUMN rule_release.policy_id IS '托管策略 UUID';
COMMENT ON COLUMN rule_release.policy_revision IS '目标策略修订';
COMMENT ON COLUMN rule_release.previous_revision IS '交接时实际封存的前代修订';
COMMENT ON COLUMN rule_release.request_hash IS '受理请求规范摘要，托管修订去重依据';
COMMENT ON COLUMN rule_release.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_release.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_release.created_by IS '创建主体';
COMMENT ON COLUMN rule_release.updated_by IS '最近更新主体';

ALTER TABLE rule_release ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_release FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_release_tenant ON rule_release
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_release_item (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    binding_id                uuid NOT NULL,
    release_id                uuid NOT NULL,
    version_id                uuid NOT NULL,
    binding_revision_id       uuid NOT NULL,
    enabled                   boolean NOT NULL,
    from_at                   timestamptz,
    to_at                     timestamptz,
    bands                     bytea NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_release_item PRIMARY KEY (id),
    CONSTRAINT ck_rule_release_item_span CHECK (to_at IS NULL OR (from_at IS NOT NULL AND from_at < to_at))
);

CREATE UNIQUE INDEX uk_rule_release_item_release ON rule_release_item (tenant_id, release_id, binding_id);
CREATE UNIQUE INDEX uk_rule_release_item_binding ON rule_release_item (tenant_id, binding_id, from_at) WHERE from_at IS NOT NULL;
CREATE UNIQUE INDEX uk_rule_release_item_current ON rule_release_item (tenant_id, binding_id) WHERE from_at IS NOT NULL AND to_at IS NULL;
CREATE INDEX idx_rule_release_item_version ON rule_release_item (tenant_id, version_id, binding_id);
CREATE INDEX idx_rule_release_item_rule ON rule_release_item (tenant_id, rule_id, from_at, id);
CREATE INDEX idx_rule_release_item_revision ON rule_release_item (tenant_id, binding_revision_id, id);

COMMENT ON TABLE rule_release_item IS '绑定的不可变发布区间，准备完成前不分配起点（租户级，强制 RLS）';
COMMENT ON COLUMN rule_release_item.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_release_item.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_release_item.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_release_item.binding_id IS '所属绑定 UUID';
COMMENT ON COLUMN rule_release_item.release_id IS '发布批次 UUID';
COMMENT ON COLUMN rule_release_item.version_id IS '逻辑版本 UUID';
COMMENT ON COLUMN rule_release_item.binding_revision_id IS '冻结的绑定版本 UUID';
COMMENT ON COLUMN rule_release_item.enabled IS '此区间是否允许新触发';
COMMENT ON COLUMN rule_release_item.from_at IS '半开区间起点';
COMMENT ON COLUMN rule_release_item.to_at IS '半开区间终点';
COMMENT ON COLUMN rule_release_item.bands IS '默认与稀疏参数状态段，禁止共用运行时对象';
COMMENT ON COLUMN rule_release_item.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_release_item.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_release_item.created_by IS '创建主体';
COMMENT ON COLUMN rule_release_item.updated_by IS '最近更新主体';

ALTER TABLE rule_release_item ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_release_item FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_release_item_tenant ON rule_release_item
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_scope (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    scope_kind                text NOT NULL,
    scope_id                  uuid NOT NULL,
    subject_id                uuid NOT NULL,
    segment_id                uuid NOT NULL,
    scope_seq                 bigint NOT NULL,
    from_at                   timestamptz NOT NULL,
    to_at                     timestamptz,
    content                   bytea NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_scope PRIMARY KEY (id),
    CONSTRAINT ck_rule_scope_span CHECK (to_at IS NULL OR to_at >= from_at),
    CONSTRAINT ck_rule_scope_kind CHECK (scope_kind IN ('DEVICE','GROUP','MEMBER','DYNAMIC') OR
        (scope_kind = 'GAP' AND scope_id = tenant_id AND subject_id = tenant_id AND to_at IS NOT NULL AND to_at > from_at))
);

CREATE UNIQUE INDEX uk_rule_scope_current ON rule_scope (tenant_id, scope_kind, scope_id, subject_id) WHERE to_at IS NULL;
CREATE INDEX idx_rule_scope_history ON rule_scope (tenant_id, subject_id, scope_kind, from_at, id);
CREATE INDEX idx_rule_scope_segment ON rule_scope (tenant_id, segment_id, id);
CREATE INDEX idx_rule_scope_parent ON rule_scope (tenant_id, scope_id, subject_id);

COMMENT ON TABLE rule_scope IS '授权设备、分组和静态或动态成员的生效区间（租户级，强制 RLS）';
COMMENT ON COLUMN rule_scope.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_scope.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_scope.scope_kind IS '对象、组定义、组成员关系或不可推断的范围缺口 GAP';
COMMENT ON COLUMN rule_scope.scope_id IS '直接对象 UUID 或组 UUID';
COMMENT ON COLUMN rule_scope.subject_id IS '成员关系取设备，其他取对象自身';
COMMENT ON COLUMN rule_scope.segment_id IS '本次连续成员段 UUID';
COMMENT ON COLUMN rule_scope.scope_seq IS '已追赶的设备范围事务序号';
COMMENT ON COLUMN rule_scope.from_at IS '区间起点';
COMMENT ON COLUMN rule_scope.to_at IS '区间终点';
COMMENT ON COLUMN rule_scope.content IS '成员投影与已验证的稳定元数据，不含密钥';
COMMENT ON COLUMN rule_scope.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_scope.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_scope.created_by IS '创建主体';
COMMENT ON COLUMN rule_scope.updated_by IS '最近更新主体';

ALTER TABLE rule_scope ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_scope FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_scope_tenant ON rule_scope
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_stage (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    release_id                uuid NOT NULL,
    binding_id                uuid NOT NULL,
    object_id                 uuid NOT NULL,
    membership_segment_id     uuid NOT NULL,
    activate_at               timestamptz,
    cancel_wait               boolean NOT NULL DEFAULT false,
    completed_at              timestamptz,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_stage PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_stage_object ON rule_stage (tenant_id, release_id, binding_id, object_id, membership_segment_id, cancel_wait);
CREATE INDEX idx_rule_stage_pending ON rule_stage (tenant_id, release_id, id) WHERE completed_at IS NULL;
CREATE INDEX idx_rule_stage_binding ON rule_stage (tenant_id, binding_id, id);

COMMENT ON TABLE rule_stage IS '显式需要首报等待的设备清单，按批准备及接管（租户级，强制 RLS）';
COMMENT ON COLUMN rule_stage.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_stage.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_stage.release_id IS '发布批次 UUID';
COMMENT ON COLUMN rule_stage.binding_id IS '所属绑定 UUID';
COMMENT ON COLUMN rule_stage.object_id IS '设备或绑定 UUID';
COMMENT ON COLUMN rule_stage.membership_segment_id IS '重复入组时独立创建首报检查';
COMMENT ON COLUMN rule_stage.cancel_wait IS '退组时仅取消所属成员段的旧等待';
COMMENT ON COLUMN rule_stage.activate_at IS '成员加入或发布切换的生效时刻（UTC）';
COMMENT ON COLUMN rule_stage.completed_at IS '交给持久等待机制的时刻';
COMMENT ON COLUMN rule_stage.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_stage.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_stage.created_by IS '创建主体';
COMMENT ON COLUMN rule_stage.updated_by IS '最近更新主体';

ALTER TABLE rule_stage ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_stage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_stage_tenant ON rule_stage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_signal_head (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    policy_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    binding_id                uuid NOT NULL,
    revision                  bigint NOT NULL,
    active_revision           bigint NOT NULL,
    enabled                   boolean NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_signal_head PRIMARY KEY (id),
    CONSTRAINT ck_rule_signal_head_revision CHECK (revision >= active_revision AND active_revision >= 0)
);

CREATE UNIQUE INDEX uk_rule_signal_head_policy ON rule_signal_head (tenant_id, policy_id);
CREATE UNIQUE INDEX uk_rule_signal_head_rule ON rule_signal_head (tenant_id, rule_id);
CREATE UNIQUE INDEX uk_rule_signal_head_binding ON rule_signal_head (tenant_id, binding_id);

COMMENT ON TABLE rule_signal_head IS '托管告警修订，按策略串行封闭旧序号前缀（租户级，强制 RLS）';
COMMENT ON COLUMN rule_signal_head.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_signal_head.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_signal_head.policy_id IS '托管策略 UUID';
COMMENT ON COLUMN rule_signal_head.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_signal_head.binding_id IS '所属绑定 UUID';
COMMENT ON COLUMN rule_signal_head.revision IS '最后受理的策略修订';
COMMENT ON COLUMN rule_signal_head.active_revision IS '已完成切换的策略修订';
COMMENT ON COLUMN rule_signal_head.enabled IS '新信号是否允许分配';
COMMENT ON COLUMN rule_signal_head.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_signal_head.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_signal_head.created_by IS '创建主体';
COMMENT ON COLUMN rule_signal_head.updated_by IS '最近更新主体';

ALTER TABLE rule_signal_head ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_signal_head FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_signal_head_tenant ON rule_signal_head
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_signal_fence (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    policy_id                 uuid NOT NULL,
    revision                  bigint NOT NULL,
    object_type               text NOT NULL,
    object_id                 uuid NOT NULL,
    tuple_digest              bytea NOT NULL,
    dedup_values              bytea NOT NULL,
    compatible                boolean NOT NULL,
    state_epoch               uuid,
    final_signal_seq          bigint NOT NULL,
    membership_segment_id     uuid,
    grant_id                  uuid,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_signal_fence PRIMARY KEY (id),
    CONSTRAINT ck_rule_signal_fence_seq CHECK (final_signal_seq >= 0)
);

CREATE UNIQUE INDEX uk_rule_signal_fence_identity ON rule_signal_fence (tenant_id, policy_id, revision, object_type, object_id, tuple_digest);
CREATE INDEX idx_rule_signal_fence_page ON rule_signal_fence (tenant_id, policy_id, revision, id);
CREATE INDEX idx_rule_signal_fence_object ON rule_signal_fence (tenant_id, object_id, policy_id);
CREATE INDEX idx_rule_signal_fence_grant ON rule_signal_fence (tenant_id, grant_id, id);

COMMENT ON TABLE rule_signal_fence IS '已封存的策略对象序号上界，同一次交接的清单不可变（租户级，强制 RLS）';
COMMENT ON COLUMN rule_signal_fence.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_signal_fence.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_signal_fence.policy_id IS '托管策略 UUID';
COMMENT ON COLUMN rule_signal_fence.revision IS '新修订';
COMMENT ON COLUMN rule_signal_fence.object_type IS '告警对象类型';
COMMENT ON COLUMN rule_signal_fence.object_id IS '告警对象 UUID';
COMMENT ON COLUMN rule_signal_fence.tuple_digest IS '去重元组摘要';
COMMENT ON COLUMN rule_signal_fence.dedup_values IS '有序的规范去重分量';
COMMENT ON COLUMN rule_signal_fence.compatible IS '前后修订能否沿用该对象的状态段';
COMMENT ON COLUMN rule_signal_fence.state_epoch IS '封存状态代';
COMMENT ON COLUMN rule_signal_fence.final_signal_seq IS '旧修订最后已分配信号序号';
COMMENT ON COLUMN rule_signal_fence.membership_segment_id IS '原始连续成员段';
COMMENT ON COLUMN rule_signal_fence.grant_id IS '原发布授权';
COMMENT ON COLUMN rule_signal_fence.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_signal_fence.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_signal_fence.created_by IS '创建主体';
COMMENT ON COLUMN rule_signal_fence.updated_by IS '最近更新主体';

ALTER TABLE rule_signal_fence ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_signal_fence FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_signal_fence_tenant ON rule_signal_fence
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地及测试环境。生产只前滚。
DROP TABLE IF EXISTS rule_signal_fence;
DROP TABLE IF EXISTS rule_signal_head;
DROP TABLE IF EXISTS rule_stage;
DROP TABLE IF EXISTS rule_scope;
DROP TABLE IF EXISTS rule_release_item;
DROP TABLE IF EXISTS rule_release;
