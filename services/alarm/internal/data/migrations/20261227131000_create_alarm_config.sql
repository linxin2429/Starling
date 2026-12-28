-- +goose Up
CREATE TABLE alarm_template (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    display_name             text NOT NULL,
    status                   text NOT NULL,
    revision                 bigint NOT NULL,
    desired_revision         bigint NOT NULL,
    active_revision          bigint NOT NULL,
    effective_at             timestamptz,
    binding_id               uuid,
    version_id               uuid,
    diagnostic               text NOT NULL,
    definition               jsonb,
    product_id               uuid,
    template_id              uuid,
    policy_id                uuid,
    platform                 boolean NOT NULL,
    start_at                 timestamptz,
    end_at                   timestamptz,
    deleted                  boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_template PRIMARY KEY (id),
    CONSTRAINT ck_alarm_template_revision CHECK (revision > 0 AND desired_revision >= active_revision AND active_revision >= 0),
    CONSTRAINT ck_alarm_template_name CHECK (char_length(display_name) BETWEEN 1 AND 128)
);

CREATE INDEX idx_alarm_template_updated ON alarm_template (tenant_id, updated_at DESC, id DESC) WHERE NOT deleted;
CREATE INDEX idx_alarm_template_created ON alarm_template (tenant_id, created_at DESC, id DESC) WHERE NOT deleted;
CREATE UNIQUE INDEX uk_alarm_template_name ON alarm_template (tenant_id, product_id, display_name) WHERE NOT deleted;

COMMENT ON TABLE alarm_template IS '告警模板草稿和发布指针（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_template.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_template.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_template.display_name IS '资源显示名';
COMMENT ON COLUMN alarm_template.status IS '发布状态';
COMMENT ON COLUMN alarm_template.revision IS '草稿控制版本';
COMMENT ON COLUMN alarm_template.desired_revision IS '最新期望发布修订';
COMMENT ON COLUMN alarm_template.active_revision IS '已确认活动修订，零表示未激活';
COMMENT ON COLUMN alarm_template.effective_at IS '已确认的生效时刻';
COMMENT ON COLUMN alarm_template.binding_id IS '规则绑定';
COMMENT ON COLUMN alarm_template.version_id IS '规则版本';
COMMENT ON COLUMN alarm_template.diagnostic IS '脱敏诊断码';
COMMENT ON COLUMN alarm_template.definition IS '规范化草稿，过大时引用独立分页';
COMMENT ON COLUMN alarm_template.product_id IS '所属产品';
COMMENT ON COLUMN alarm_template.template_id IS '模板引用';
COMMENT ON COLUMN alarm_template.policy_id IS '关联或父策略';
COMMENT ON COLUMN alarm_template.platform IS '是否为平台安全策略';
COMMENT ON COLUMN alarm_template.start_at IS '静默生效时间';
COMMENT ON COLUMN alarm_template.end_at IS '静默失效时间';
COMMENT ON COLUMN alarm_template.deleted IS '墓碑标志';
COMMENT ON COLUMN alarm_template.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_template.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_template.created_by IS '创建主体';
COMMENT ON COLUMN alarm_template.updated_by IS '最后修改主体';

ALTER TABLE alarm_template ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_template FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_template_tenant ON alarm_template
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_template_revision (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    resource_id              uuid NOT NULL,
    revision                 bigint NOT NULL,
    previous_revision        bigint NOT NULL,
    status                   text NOT NULL,
    spec_digest              bytea NOT NULL,
    request_id               uuid NOT NULL,
    grant_snapshot           jsonb NOT NULL,
    definition               jsonb,
    template_id              uuid,
    template_revision        bigint NOT NULL,
    binding_id               uuid,
    version_id               uuid,
    release_id               uuid,
    effective_at             timestamptz,
    disabled                 boolean NOT NULL,
    page_token               text NOT NULL,
    sealed                   boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_template_revision PRIMARY KEY (id),
    CONSTRAINT ck_alarm_template_revision_revision CHECK (revision > 0),
    CONSTRAINT ck_alarm_template_revision_digest CHECK (octet_length(spec_digest) = 32)
);

CREATE UNIQUE INDEX uk_alarm_template_revision_revision ON alarm_template_revision (tenant_id, resource_id, revision);
CREATE INDEX idx_alarm_template_revision_effective ON alarm_template_revision (tenant_id, resource_id, effective_at DESC, revision DESC);

COMMENT ON TABLE alarm_template_revision IS '告警模板不可变发布修订（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_template_revision.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_template_revision.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_template_revision.resource_id IS '资源标识';
COMMENT ON COLUMN alarm_template_revision.revision IS '不可变的发布修订';
COMMENT ON COLUMN alarm_template_revision.previous_revision IS '曾经生效的前版';
COMMENT ON COLUMN alarm_template_revision.status IS '同步或交接状态';
COMMENT ON COLUMN alarm_template_revision.spec_digest IS '定义与覆盖集的规范摘要';
COMMENT ON COLUMN alarm_template_revision.request_id IS '同步请求幂等键';
COMMENT ON COLUMN alarm_template_revision.grant_snapshot IS '原始发布授权引用，不含令牌';
COMMENT ON COLUMN alarm_template_revision.definition IS '完整的不可变配置，过大时引用独立分页';
COMMENT ON COLUMN alarm_template_revision.template_id IS '冻结的模板标识';
COMMENT ON COLUMN alarm_template_revision.template_revision IS '模板修订';
COMMENT ON COLUMN alarm_template_revision.binding_id IS '托管绑定标识';
COMMENT ON COLUMN alarm_template_revision.version_id IS '不可变的规则版本';
COMMENT ON COLUMN alarm_template_revision.release_id IS '规则发布记录';
COMMENT ON COLUMN alarm_template_revision.effective_at IS '激活或停用时刻';
COMMENT ON COLUMN alarm_template_revision.disabled IS '是否为停用修订';
COMMENT ON COLUMN alarm_template_revision.page_token IS '封存交接清单的下一页';
COMMENT ON COLUMN alarm_template_revision.sealed IS '是否已经读完清单';
COMMENT ON COLUMN alarm_template_revision.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_template_revision.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_template_revision.created_by IS '创建主体';
COMMENT ON COLUMN alarm_template_revision.updated_by IS '最后修改主体';

ALTER TABLE alarm_template_revision ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_template_revision FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_template_revision_tenant ON alarm_template_revision
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_policy (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    display_name             text NOT NULL,
    status                   text NOT NULL,
    revision                 bigint NOT NULL,
    desired_revision         bigint NOT NULL,
    active_revision          bigint NOT NULL,
    effective_at             timestamptz,
    binding_id               uuid,
    version_id               uuid,
    diagnostic               text NOT NULL,
    definition               jsonb,
    product_id               uuid,
    template_id              uuid,
    policy_id                uuid,
    platform                 boolean NOT NULL,
    start_at                 timestamptz,
    end_at                   timestamptz,
    deleted                  boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_policy PRIMARY KEY (id),
    CONSTRAINT ck_alarm_policy_revision CHECK (revision > 0 AND desired_revision >= active_revision AND active_revision >= 0),
    CONSTRAINT ck_alarm_policy_name CHECK (char_length(display_name) BETWEEN 1 AND 128)
);

CREATE INDEX idx_alarm_policy_updated ON alarm_policy (tenant_id, updated_at DESC, id DESC) WHERE NOT deleted;
CREATE INDEX idx_alarm_policy_created ON alarm_policy (tenant_id, created_at DESC, id DESC) WHERE NOT deleted;
CREATE UNIQUE INDEX uk_alarm_policy_name ON alarm_policy (tenant_id, display_name) WHERE NOT deleted;
CREATE INDEX idx_alarm_policy_product ON alarm_policy (tenant_id, product_id, status, updated_at DESC) WHERE NOT deleted;
CREATE INDEX idx_alarm_policy_template ON alarm_policy (tenant_id, template_id) WHERE NOT deleted;
CREATE INDEX idx_alarm_policy_parent ON alarm_policy (tenant_id, policy_id) WHERE NOT deleted;

COMMENT ON TABLE alarm_policy IS '告警策略草稿和发布指针（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_policy.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_policy.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_policy.display_name IS '资源显示名';
COMMENT ON COLUMN alarm_policy.status IS '发布状态';
COMMENT ON COLUMN alarm_policy.revision IS '草稿控制版本';
COMMENT ON COLUMN alarm_policy.desired_revision IS '最新期望发布修订';
COMMENT ON COLUMN alarm_policy.active_revision IS '已确认活动修订，零表示未激活';
COMMENT ON COLUMN alarm_policy.effective_at IS '已确认的生效时刻';
COMMENT ON COLUMN alarm_policy.binding_id IS '规则绑定';
COMMENT ON COLUMN alarm_policy.version_id IS '规则版本';
COMMENT ON COLUMN alarm_policy.diagnostic IS '脱敏诊断码';
COMMENT ON COLUMN alarm_policy.definition IS '规范化草稿，过大时引用独立分页';
COMMENT ON COLUMN alarm_policy.product_id IS '所属产品';
COMMENT ON COLUMN alarm_policy.template_id IS '模板引用';
COMMENT ON COLUMN alarm_policy.policy_id IS '关联或父策略';
COMMENT ON COLUMN alarm_policy.platform IS '是否为平台安全策略';
COMMENT ON COLUMN alarm_policy.start_at IS '静默生效时间';
COMMENT ON COLUMN alarm_policy.end_at IS '静默失效时间';
COMMENT ON COLUMN alarm_policy.deleted IS '墓碑标志';
COMMENT ON COLUMN alarm_policy.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_policy.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_policy.created_by IS '创建主体';
COMMENT ON COLUMN alarm_policy.updated_by IS '最后修改主体';

ALTER TABLE alarm_policy ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_policy FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_policy_tenant ON alarm_policy
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_policy_revision (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    resource_id              uuid NOT NULL,
    revision                 bigint NOT NULL,
    previous_revision        bigint NOT NULL,
    status                   text NOT NULL,
    spec_digest              bytea NOT NULL,
    request_id               uuid NOT NULL,
    grant_snapshot           jsonb NOT NULL,
    definition               jsonb,
    template_id              uuid,
    template_revision        bigint NOT NULL,
    binding_id               uuid,
    version_id               uuid,
    release_id               uuid,
    effective_at             timestamptz,
    disabled                 boolean NOT NULL,
    page_token               text NOT NULL,
    sealed                   boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_policy_revision PRIMARY KEY (id),
    CONSTRAINT ck_alarm_policy_revision_revision CHECK (revision > 0),
    CONSTRAINT ck_alarm_policy_revision_digest CHECK (octet_length(spec_digest) = 32)
);

CREATE UNIQUE INDEX uk_alarm_policy_revision_revision ON alarm_policy_revision (tenant_id, resource_id, revision);
CREATE INDEX idx_alarm_policy_revision_effective ON alarm_policy_revision (tenant_id, resource_id, effective_at DESC, revision DESC);
CREATE INDEX idx_alarm_policy_revision_template ON alarm_policy_revision (tenant_id, template_id, template_revision);
CREATE INDEX idx_alarm_policy_revision_binding ON alarm_policy_revision (tenant_id, binding_id, version_id);

COMMENT ON TABLE alarm_policy_revision IS '告警策略不可变发布修订（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_policy_revision.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_policy_revision.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_policy_revision.resource_id IS '资源标识';
COMMENT ON COLUMN alarm_policy_revision.revision IS '不可变的发布修订';
COMMENT ON COLUMN alarm_policy_revision.previous_revision IS '曾经生效的前版';
COMMENT ON COLUMN alarm_policy_revision.status IS '同步或交接状态';
COMMENT ON COLUMN alarm_policy_revision.spec_digest IS '定义与覆盖集的规范摘要';
COMMENT ON COLUMN alarm_policy_revision.request_id IS '同步请求幂等键';
COMMENT ON COLUMN alarm_policy_revision.grant_snapshot IS '原始发布授权引用，不含令牌';
COMMENT ON COLUMN alarm_policy_revision.definition IS '完整的不可变配置，过大时引用独立分页';
COMMENT ON COLUMN alarm_policy_revision.template_id IS '冻结的模板标识';
COMMENT ON COLUMN alarm_policy_revision.template_revision IS '模板修订';
COMMENT ON COLUMN alarm_policy_revision.binding_id IS '托管绑定标识';
COMMENT ON COLUMN alarm_policy_revision.version_id IS '不可变的规则版本';
COMMENT ON COLUMN alarm_policy_revision.release_id IS '规则发布记录';
COMMENT ON COLUMN alarm_policy_revision.effective_at IS '激活或停用时刻';
COMMENT ON COLUMN alarm_policy_revision.disabled IS '是否为停用修订';
COMMENT ON COLUMN alarm_policy_revision.page_token IS '封存交接清单的下一页';
COMMENT ON COLUMN alarm_policy_revision.sealed IS '是否已经读完清单';
COMMENT ON COLUMN alarm_policy_revision.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_policy_revision.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_policy_revision.created_by IS '创建主体';
COMMENT ON COLUMN alarm_policy_revision.updated_by IS '最后修改主体';

ALTER TABLE alarm_policy_revision ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_policy_revision FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_policy_revision_tenant ON alarm_policy_revision
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_on_call_group (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    display_name             text NOT NULL,
    status                   text NOT NULL,
    revision                 bigint NOT NULL,
    desired_revision         bigint NOT NULL,
    active_revision          bigint NOT NULL,
    effective_at             timestamptz,
    binding_id               uuid,
    version_id               uuid,
    diagnostic               text NOT NULL,
    definition               jsonb,
    product_id               uuid,
    template_id              uuid,
    policy_id                uuid,
    platform                 boolean NOT NULL,
    start_at                 timestamptz,
    end_at                   timestamptz,
    deleted                  boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_on_call_group PRIMARY KEY (id),
    CONSTRAINT ck_alarm_on_call_group_revision CHECK (revision > 0 AND desired_revision >= active_revision AND active_revision >= 0),
    CONSTRAINT ck_alarm_on_call_group_name CHECK (char_length(display_name) BETWEEN 1 AND 128)
);

CREATE INDEX idx_alarm_on_call_group_updated ON alarm_on_call_group (tenant_id, updated_at DESC, id DESC) WHERE NOT deleted;
CREATE INDEX idx_alarm_on_call_group_created ON alarm_on_call_group (tenant_id, created_at DESC, id DESC) WHERE NOT deleted;
CREATE UNIQUE INDEX uk_alarm_on_call_group_name ON alarm_on_call_group (tenant_id, display_name) WHERE NOT deleted;

COMMENT ON TABLE alarm_on_call_group IS '值班组草稿和发布指针（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_on_call_group.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_on_call_group.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_on_call_group.display_name IS '资源显示名';
COMMENT ON COLUMN alarm_on_call_group.status IS '发布状态';
COMMENT ON COLUMN alarm_on_call_group.revision IS '草稿控制版本';
COMMENT ON COLUMN alarm_on_call_group.desired_revision IS '最新期望发布修订';
COMMENT ON COLUMN alarm_on_call_group.active_revision IS '已确认活动修订，零表示未激活';
COMMENT ON COLUMN alarm_on_call_group.effective_at IS '已确认的生效时刻';
COMMENT ON COLUMN alarm_on_call_group.binding_id IS '规则绑定';
COMMENT ON COLUMN alarm_on_call_group.version_id IS '规则版本';
COMMENT ON COLUMN alarm_on_call_group.diagnostic IS '脱敏诊断码';
COMMENT ON COLUMN alarm_on_call_group.definition IS '规范化草稿，过大时引用独立分页';
COMMENT ON COLUMN alarm_on_call_group.product_id IS '所属产品';
COMMENT ON COLUMN alarm_on_call_group.template_id IS '模板引用';
COMMENT ON COLUMN alarm_on_call_group.policy_id IS '关联或父策略';
COMMENT ON COLUMN alarm_on_call_group.platform IS '是否为平台安全策略';
COMMENT ON COLUMN alarm_on_call_group.start_at IS '静默生效时间';
COMMENT ON COLUMN alarm_on_call_group.end_at IS '静默失效时间';
COMMENT ON COLUMN alarm_on_call_group.deleted IS '墓碑标志';
COMMENT ON COLUMN alarm_on_call_group.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_on_call_group.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_on_call_group.created_by IS '创建主体';
COMMENT ON COLUMN alarm_on_call_group.updated_by IS '最后修改主体';

ALTER TABLE alarm_on_call_group ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_on_call_group FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_on_call_group_tenant ON alarm_on_call_group
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_schedule (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    resource_id              uuid NOT NULL,
    revision                 bigint NOT NULL,
    previous_revision        bigint NOT NULL,
    status                   text NOT NULL,
    spec_digest              bytea NOT NULL,
    request_id               uuid NOT NULL,
    grant_snapshot           jsonb NOT NULL,
    definition               jsonb,
    template_id              uuid,
    template_revision        bigint NOT NULL,
    binding_id               uuid,
    version_id               uuid,
    release_id               uuid,
    effective_at             timestamptz,
    disabled                 boolean NOT NULL,
    page_token               text NOT NULL,
    sealed                   boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_schedule PRIMARY KEY (id),
    CONSTRAINT ck_alarm_schedule_revision CHECK (revision > 0),
    CONSTRAINT ck_alarm_schedule_digest CHECK (octet_length(spec_digest) = 32)
);

CREATE UNIQUE INDEX uk_alarm_schedule_revision ON alarm_schedule (tenant_id, resource_id, revision);
CREATE INDEX idx_alarm_schedule_effective ON alarm_schedule (tenant_id, resource_id, effective_at DESC, revision DESC);

COMMENT ON TABLE alarm_schedule IS '值班组不可变发布修订（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_schedule.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_schedule.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_schedule.resource_id IS '资源标识';
COMMENT ON COLUMN alarm_schedule.revision IS '不可变的发布修订';
COMMENT ON COLUMN alarm_schedule.previous_revision IS '曾经生效的前版';
COMMENT ON COLUMN alarm_schedule.status IS '同步或交接状态';
COMMENT ON COLUMN alarm_schedule.spec_digest IS '定义与覆盖集的规范摘要';
COMMENT ON COLUMN alarm_schedule.request_id IS '同步请求幂等键';
COMMENT ON COLUMN alarm_schedule.grant_snapshot IS '原始发布授权引用，不含令牌';
COMMENT ON COLUMN alarm_schedule.definition IS '完整的不可变配置，过大时引用独立分页';
COMMENT ON COLUMN alarm_schedule.template_id IS '冻结的模板标识';
COMMENT ON COLUMN alarm_schedule.template_revision IS '模板修订';
COMMENT ON COLUMN alarm_schedule.binding_id IS '托管绑定标识';
COMMENT ON COLUMN alarm_schedule.version_id IS '不可变的规则版本';
COMMENT ON COLUMN alarm_schedule.release_id IS '规则发布记录';
COMMENT ON COLUMN alarm_schedule.effective_at IS '激活或停用时刻';
COMMENT ON COLUMN alarm_schedule.disabled IS '是否为停用修订';
COMMENT ON COLUMN alarm_schedule.page_token IS '封存交接清单的下一页';
COMMENT ON COLUMN alarm_schedule.sealed IS '是否已经读完清单';
COMMENT ON COLUMN alarm_schedule.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_schedule.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_schedule.created_by IS '创建主体';
COMMENT ON COLUMN alarm_schedule.updated_by IS '最后修改主体';

ALTER TABLE alarm_schedule ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_schedule FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_schedule_tenant ON alarm_schedule
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_silence (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    display_name             text NOT NULL,
    status                   text NOT NULL,
    revision                 bigint NOT NULL,
    desired_revision         bigint NOT NULL,
    active_revision          bigint NOT NULL,
    effective_at             timestamptz,
    binding_id               uuid,
    version_id               uuid,
    diagnostic               text NOT NULL,
    definition               jsonb,
    product_id               uuid,
    template_id              uuid,
    policy_id                uuid,
    platform                 boolean NOT NULL,
    start_at                 timestamptz,
    end_at                   timestamptz,
    deleted                  boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_silence PRIMARY KEY (id),
    CONSTRAINT ck_alarm_silence_revision CHECK (revision > 0 AND desired_revision >= active_revision AND active_revision >= 0),
    CONSTRAINT ck_alarm_silence_name CHECK (char_length(display_name) BETWEEN 1 AND 128)
);

CREATE INDEX idx_alarm_silence_updated ON alarm_silence (tenant_id, updated_at DESC, id DESC) WHERE NOT deleted;
CREATE INDEX idx_alarm_silence_created ON alarm_silence (tenant_id, created_at DESC, id DESC) WHERE NOT deleted;
CREATE INDEX idx_alarm_silence_policy ON alarm_silence (tenant_id, policy_id, start_at) WHERE NOT deleted;
CREATE INDEX idx_alarm_silence_expires ON alarm_silence (tenant_id, end_at) WHERE NOT deleted;

COMMENT ON TABLE alarm_silence IS '静默计划草稿和发布指针（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_silence.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_silence.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_silence.display_name IS '资源显示名';
COMMENT ON COLUMN alarm_silence.status IS '发布状态';
COMMENT ON COLUMN alarm_silence.revision IS '草稿控制版本';
COMMENT ON COLUMN alarm_silence.desired_revision IS '最新期望发布修订';
COMMENT ON COLUMN alarm_silence.active_revision IS '已确认活动修订，零表示未激活';
COMMENT ON COLUMN alarm_silence.effective_at IS '已确认的生效时刻';
COMMENT ON COLUMN alarm_silence.binding_id IS '规则绑定';
COMMENT ON COLUMN alarm_silence.version_id IS '规则版本';
COMMENT ON COLUMN alarm_silence.diagnostic IS '脱敏诊断码';
COMMENT ON COLUMN alarm_silence.definition IS '规范化草稿，过大时引用独立分页';
COMMENT ON COLUMN alarm_silence.product_id IS '所属产品';
COMMENT ON COLUMN alarm_silence.template_id IS '模板引用';
COMMENT ON COLUMN alarm_silence.policy_id IS '关联或父策略';
COMMENT ON COLUMN alarm_silence.platform IS '是否为平台安全策略';
COMMENT ON COLUMN alarm_silence.start_at IS '静默生效时间';
COMMENT ON COLUMN alarm_silence.end_at IS '静默失效时间';
COMMENT ON COLUMN alarm_silence.deleted IS '墓碑标志';
COMMENT ON COLUMN alarm_silence.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_silence.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_silence.created_by IS '创建主体';
COMMENT ON COLUMN alarm_silence.updated_by IS '最后修改主体';

ALTER TABLE alarm_silence ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_silence FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_silence_tenant ON alarm_silence
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_override (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    revision_id              uuid NOT NULL,
    device_id                uuid NOT NULL,
    parameters               jsonb NOT NULL,
    effective_digest         bytea NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_override PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_override_revision ON alarm_override (tenant_id, revision_id, device_id);
CREATE INDEX idx_alarm_override_device ON alarm_override (tenant_id, device_id);

COMMENT ON TABLE alarm_override IS '策略的设备级参数差异和明确的继承关系（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_override.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_override.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_override.revision_id IS '草稿标识或不可变策略修订标识';
COMMENT ON COLUMN alarm_override.device_id IS '覆盖设备';
COMMENT ON COLUMN alarm_override.parameters IS '差异参数';
COMMENT ON COLUMN alarm_override.effective_digest IS '有效参数摘要';
COMMENT ON COLUMN alarm_override.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_override.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_override.created_by IS '创建主体';
COMMENT ON COLUMN alarm_override.updated_by IS '最后修改主体';

ALTER TABLE alarm_override ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_override FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_override_tenant ON alarm_override
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_definition_part (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    owner_id                 uuid NOT NULL,
    part_no                  bigint NOT NULL,
    body                     bytea NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_definition_part PRIMARY KEY (id),
    CONSTRAINT ck_alarm_definition_part_size CHECK (octet_length(body) <= 65536)
);

CREATE UNIQUE INDEX uk_alarm_definition_part_owner ON alarm_definition_part (tenant_id, owner_id, part_no);

COMMENT ON TABLE alarm_definition_part IS '超出单对象限制的配置快照分页（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_definition_part.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_definition_part.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_definition_part.owner_id IS '草稿或修订标识';
COMMENT ON COLUMN alarm_definition_part.part_no IS '有序分页号';
COMMENT ON COLUMN alarm_definition_part.body IS '每页不超过六十四千字节的 JSON 片段';
COMMENT ON COLUMN alarm_definition_part.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_definition_part.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_definition_part.created_by IS '创建主体';
COMMENT ON COLUMN alarm_definition_part.updated_by IS '最后修改主体';

ALTER TABLE alarm_definition_part ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_definition_part FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_definition_part_tenant ON alarm_definition_part
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_silence_target (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    silence_id               uuid NOT NULL,
    device_id                uuid NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_silence_target PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_silence_target_target ON alarm_silence_target (tenant_id, silence_id, device_id);
CREATE INDEX idx_alarm_silence_target_device ON alarm_silence_target (tenant_id, device_id, silence_id);

COMMENT ON TABLE alarm_silence_target IS '指定设备的静默范围（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_silence_target.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_silence_target.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_silence_target.silence_id IS '静默计划标识';
COMMENT ON COLUMN alarm_silence_target.device_id IS '对象设备';
COMMENT ON COLUMN alarm_silence_target.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_silence_target.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_silence_target.created_by IS '创建主体';
COMMENT ON COLUMN alarm_silence_target.updated_by IS '最后修改主体';

ALTER TABLE alarm_silence_target ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_silence_target FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_silence_target_tenant ON alarm_silence_target
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_inhibition (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    parent_policy_id         uuid NOT NULL,
    parent_device_id         uuid NOT NULL,
    policy_id                uuid NOT NULL,
    revision                 bigint NOT NULL,
    device_id                uuid NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_inhibition PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_inhibition_target ON alarm_inhibition (tenant_id, policy_id, revision, device_id);
CREATE INDEX idx_alarm_inhibition_parent ON alarm_inhibition (tenant_id, parent_policy_id, parent_device_id);

COMMENT ON TABLE alarm_inhibition IS '发布修订的离线父子抑制关系（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_inhibition.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_inhibition.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_inhibition.parent_policy_id IS '离线父策略';
COMMENT ON COLUMN alarm_inhibition.parent_device_id IS '父设备';
COMMENT ON COLUMN alarm_inhibition.policy_id IS '子策略';
COMMENT ON COLUMN alarm_inhibition.revision IS '子策略修订';
COMMENT ON COLUMN alarm_inhibition.device_id IS '子设备';
COMMENT ON COLUMN alarm_inhibition.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_inhibition.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_inhibition.created_by IS '创建主体';
COMMENT ON COLUMN alarm_inhibition.updated_by IS '最后修改主体';

ALTER TABLE alarm_inhibition ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_inhibition FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_inhibition_tenant ON alarm_inhibition
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅本地与测试环境回退。生产环境只前滚。
DROP TABLE IF EXISTS alarm_inhibition;
DROP TABLE IF EXISTS alarm_silence_target;
DROP TABLE IF EXISTS alarm_definition_part;
DROP TABLE IF EXISTS alarm_override;
DROP TABLE IF EXISTS alarm_silence;
DROP TABLE IF EXISTS alarm_schedule;
DROP TABLE IF EXISTS alarm_on_call_group;
DROP TABLE IF EXISTS alarm_policy_revision;
DROP TABLE IF EXISTS alarm_policy;
DROP TABLE IF EXISTS alarm_template_revision;
DROP TABLE IF EXISTS alarm_template;
