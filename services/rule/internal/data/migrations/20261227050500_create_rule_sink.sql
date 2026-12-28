-- +goose Up
CREATE TABLE rule_sink_route (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    group_name                   text NOT NULL,
    route_revision               bigint NOT NULL,
    slots                        bigint NOT NULL,
    used_slots                   bigint NOT NULL,
    probe_bucket                 timestamptz NOT NULL,
    probe_count                  bigint NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_route PRIMARY KEY (id),
    CONSTRAINT ck_rule_sink_route_slots CHECK (slots BETWEEN 1 AND 256 AND used_slots BETWEEN 0 AND slots)
);

CREATE UNIQUE INDEX uk_rule_sink_route_tenant ON rule_sink_route
    (tenant_id);

COMMENT ON TABLE rule_sink_route IS '出站租户与工作组清单，只有 eval 能登记或调整';
COMMENT ON COLUMN rule_sink_route.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_route.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_route.group_name IS '受信登录角色所在的唯一出站组';
COMMENT ON COLUMN rule_sink_route.route_revision IS '固定的租户路由修订';
COMMENT ON COLUMN rule_sink_route.slots IS '本租户预留目标槽数，组内总量不超过流容量';
COMMENT ON COLUMN rule_sink_route.used_slots IS '占用槽数，含未删除的停用目标';
COMMENT ON COLUMN rule_sink_route.probe_bucket IS '连接测试限流窗口起点（UTC）';
COMMENT ON COLUMN rule_sink_route.probe_count IS '该窗口中已经受理的连接测试数量';
COMMENT ON COLUMN rule_sink_route.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_route.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_route.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_route.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_route ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_route FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_route_tenant ON rule_sink_route
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    display_name                 text NOT NULL,
    protocol                     text NOT NULL,
    state                        text NOT NULL,
    revision                     bigint NOT NULL,
    active_revision              bigint NOT NULL,
    draft_revision               bigint NOT NULL,
    send_epoch                   bigint NOT NULL,
    active_credential            bigint NOT NULL,
    latest_credential            bigint NOT NULL,
    rotated_at                   timestamptz,
    deleted_at                   timestamptz,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink PRIMARY KEY (id),
    CONSTRAINT ck_rule_sink_revisions CHECK (revision > 0 AND send_epoch > 0 AND active_revision >= 0 AND draft_revision >= 0)
);

CREATE UNIQUE INDEX uk_rule_sink_name ON rule_sink
    (tenant_id, display_name) WHERE deleted_at IS NULL;
CREATE INDEX idx_rule_sink_list ON rule_sink
    (tenant_id, created_at DESC, id DESC) WHERE deleted_at IS NULL;
CREATE INDEX idx_rule_sink_protocol ON rule_sink
    (tenant_id, protocol, created_at DESC, id DESC) WHERE deleted_at IS NULL;
CREATE INDEX idx_rule_sink_state ON rule_sink
    (tenant_id, state, created_at DESC, id DESC) WHERE deleted_at IS NULL;

COMMENT ON TABLE rule_sink IS '转发目标元数据。端点配置和凭据单独加密保存';
COMMENT ON COLUMN rule_sink.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink.display_name IS '租户内唯一显示名';
COMMENT ON COLUMN rule_sink.protocol IS '最新可见配置的协议类型';
COMMENT ON COLUMN rule_sink.state IS '当前状态，按控制面状态机推进';
COMMENT ON COLUMN rule_sink.revision IS '编辑乐观锁';
COMMENT ON COLUMN rule_sink.active_revision IS '已发布修订，0 表示尚未发布';
COMMENT ON COLUMN rule_sink.draft_revision IS '候选配置修订，0 表示没有草稿';
COMMENT ON COLUMN rule_sink.send_epoch IS '启停与地址切换的发送代次，失效的旧代不可复活';
COMMENT ON COLUMN rule_sink.active_credential IS '已激活凭据代次，0 表示尚未激活或已撤销';
COMMENT ON COLUMN rule_sink.latest_credential IS '目标内已分配的最大凭据代次';
COMMENT ON COLUMN rule_sink.rotated_at IS '最近激活时间，空表示尚未激活';
COMMENT ON COLUMN rule_sink.deleted_at IS '软删除时间，空表示可见';
COMMENT ON COLUMN rule_sink.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink.updated_by IS '最近变更主体';

ALTER TABLE rule_sink ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_tenant ON rule_sink
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink_version (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    target_id                    uuid NOT NULL,
    target_revision              bigint NOT NULL,
    config_cipher                bytea NOT NULL,
    -- PG-57 与 PG-63 要求密钥列严格匹配 tenant_data_key.version，独立保持整数。
    -- squawk-ignore prefer-bigint-over-int
    key_version                  integer NOT NULL,
    config_digest                bytea NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_version PRIMARY KEY (id),
    CONSTRAINT ck_rule_sink_version_digest CHECK (octet_length(config_digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_sink_version_revision ON rule_sink_version
    (tenant_id, target_id, target_revision);

COMMENT ON TABLE rule_sink_version IS '不可变配置和映射，密文用本记录 ID 绑定 AAD';
COMMENT ON COLUMN rule_sink_version.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_version.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_version.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_sink_version.target_revision IS '固定目标业务修订';
COMMENT ON COLUMN rule_sink_version.config_cipher IS '配置和投影的信封密文';
COMMENT ON COLUMN rule_sink_version.key_version IS '信封加密 DEK 版本号';
COMMENT ON COLUMN rule_sink_version.config_digest IS '确定性配置编码的 SHA-256 摘要';
COMMENT ON COLUMN rule_sink_version.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_version.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_version.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_version.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_version ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_version FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_version_tenant ON rule_sink_version
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink_credential (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    target_id                    uuid NOT NULL,
    target_revision              bigint NOT NULL,
    credential_version           bigint NOT NULL,
    state                        text NOT NULL,
    approved_route               bigint DEFAULT 0 NOT NULL,
    approved_policy              bigint DEFAULT 0 NOT NULL,
    signing_tag                  bytea NOT NULL,
    endpoint_tag                 bytea NOT NULL,
    secret_cipher                bytea NOT NULL,
    -- PG-57 与 PG-63 要求密钥列严格匹配 tenant_data_key.version，独立保持整数。
    -- squawk-ignore prefer-bigint-over-int
    key_version                  integer NOT NULL,
    revoked_at                   timestamptz,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_credential PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_sink_credential_generation ON rule_sink_credential
    (tenant_id, target_id, credential_version);
CREATE INDEX idx_rule_sink_credential_signing ON rule_sink_credential
    (tenant_id, signing_tag);
CREATE UNIQUE INDEX uk_rule_sink_credential_active ON rule_sink_credential
    (tenant_id, target_id, target_revision) WHERE state = 'ACTIVE';

COMMENT ON TABLE rule_sink_credential IS '单独绑定目标和修订的认证材料，运行组无权读取';
COMMENT ON COLUMN rule_sink_credential.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_credential.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_credential.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_sink_credential.target_revision IS '固定目标业务修订';
COMMENT ON COLUMN rule_sink_credential.credential_version IS '凭据代次，0 表示未获许可';
COMMENT ON COLUMN rule_sink_credential.state IS '当前状态，按控制面状态机推进';
COMMENT ON COLUMN rule_sink_credential.approved_route IS '最近激活时的路由代次，空审批为零';
COMMENT ON COLUMN rule_sink_credential.approved_policy IS '最近激活时的出站策略代次，空审批为零';
COMMENT ON COLUMN rule_sink_credential.signing_tag IS '只用于检测同租户跨目标复用的独立 HMAC 标签';
COMMENT ON COLUMN rule_sink_credential.endpoint_tag IS '获准的主机、端口与协议组合摘要';
COMMENT ON COLUMN rule_sink_credential.secret_cipher IS '独立签名密钥及协议身份的信封密文';
COMMENT ON COLUMN rule_sink_credential.key_version IS '信封加密 DEK 版本号';
COMMENT ON COLUMN rule_sink_credential.revoked_at IS '撤销时间，空表示未撤销';
COMMENT ON COLUMN rule_sink_credential.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_credential.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_credential.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_credential.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_credential ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_credential FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_credential_tenant ON rule_sink_credential
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink_request (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    operation                    text NOT NULL,
    request_id                   uuid NOT NULL,
    request_digest               bytea NOT NULL,
    response_cipher              bytea NOT NULL,
    -- PG-57 与 PG-63 要求密钥列严格匹配 tenant_data_key.version，独立保持整数。
    -- squawk-ignore prefer-bigint-over-int
    key_version                  integer NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_request PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_sink_request_request ON rule_sink_request
    (tenant_id, operation, request_id);
CREATE INDEX idx_rule_sink_request_cleanup ON rule_sink_request
    (tenant_id, created_at, id);

COMMENT ON TABLE rule_sink_request IS '按方法、租户和请求键保存脱敏幂等结果，保留至少 24 小时';
COMMENT ON COLUMN rule_sink_request.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_request.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_request.operation IS '审计动作与方法幂等作用域';
COMMENT ON COLUMN rule_sink_request.request_id IS '客户端请求 UUIDv4';
COMMENT ON COLUMN rule_sink_request.request_digest IS '请求确定性编码摘要';
COMMENT ON COLUMN rule_sink_request.response_cipher IS '不含凭据的结果信封密文';
COMMENT ON COLUMN rule_sink_request.key_version IS '信封加密 DEK 版本号';
COMMENT ON COLUMN rule_sink_request.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_request.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_request.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_request.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_request_tenant ON rule_sink_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink_test (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    group_name                   text NOT NULL,
    target_id                    uuid NOT NULL,
    target_revision              bigint NOT NULL,
    credential_version           bigint NOT NULL,
    policy_revision              bigint NOT NULL,
    route_revision               bigint NOT NULL,
    state                        text NOT NULL,
    tenant_epoch                 bigint NOT NULL,
    principal_epoch              bigint NOT NULL,
    grant_epoch                  bigint NOT NULL,
    deadline                     timestamptz NOT NULL,
    lease_generation             bigint NOT NULL,
    lease_until                  timestamptz,
    attempt_id                   uuid,
    request_id                   uuid,
    authorized_at                timestamptz,
    permit_until                 timestamptz,
    audit_id                     uuid,
    started_at                   timestamptz,
    phases                       jsonb NOT NULL,
    reason                       text NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_test PRIMARY KEY (id)
);

CREATE INDEX idx_rule_sink_test_list ON rule_sink_test
    (tenant_id, target_id, created_at DESC, id DESC);
CREATE UNIQUE INDEX uk_rule_sink_test_inflight ON rule_sink_test
    (tenant_id, target_id) WHERE state IN ('QUEUED', 'RUNNING');
CREATE INDEX idx_rule_sink_test_ready ON rule_sink_test
    (tenant_id, group_name, created_at, id) WHERE state = 'QUEUED';
CREATE INDEX idx_rule_sink_test_expired ON rule_sink_test
    (tenant_id, deadline) WHERE state IN ('QUEUED', 'RUNNING');
CREATE INDEX idx_rule_sink_test_unaudited ON rule_sink_test
    (tenant_id, updated_at, id) WHERE audit_id IS NULL AND state IN ('PASSED','FAILED','EXPIRED');
CREATE INDEX idx_rule_sink_test_verified ON rule_sink_test
    (tenant_id, target_id, target_revision, policy_revision, credential_version, updated_at DESC) WHERE state = 'PASSED';

COMMENT ON TABLE rule_sink_test IS '只读试连，单目标至多一个在途，发起方及权限代次提前固化';
COMMENT ON COLUMN rule_sink_test.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_test.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_test.group_name IS '受信登录角色所在的唯一出站组';
COMMENT ON COLUMN rule_sink_test.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_sink_test.target_revision IS '固定目标业务修订';
COMMENT ON COLUMN rule_sink_test.credential_version IS '凭据代次，0 表示未获许可';
COMMENT ON COLUMN rule_sink_test.policy_revision IS '固定的出站策略修订';
COMMENT ON COLUMN rule_sink_test.route_revision IS '固定的租户路由修订';
COMMENT ON COLUMN rule_sink_test.state IS '当前状态，按控制面状态机推进';
COMMENT ON COLUMN rule_sink_test.tenant_epoch IS '发起时租户代次';
COMMENT ON COLUMN rule_sink_test.principal_epoch IS '发起时用户代次';
COMMENT ON COLUMN rule_sink_test.grant_epoch IS '发起时权限代次';
COMMENT ON COLUMN rule_sink_test.deadline IS '从登记开始三十秒的总时限';
COMMENT ON COLUMN rule_sink_test.lease_generation IS '每次领取递增的租约代次';
COMMENT ON COLUMN rule_sink_test.lease_until IS '租约截止时间，空表示未领取';
COMMENT ON COLUMN rule_sink_test.attempt_id IS '本次尝试 ID，空表示未领取';
COMMENT ON COLUMN rule_sink_test.request_id IS '一次性材料请求键，空表示未领取';
COMMENT ON COLUMN rule_sink_test.authorized_at IS '签发时间，空表示尚未签发';
COMMENT ON COLUMN rule_sink_test.permit_until IS '材料许可截止时间，空表示尚未签发';
COMMENT ON COLUMN rule_sink_test.audit_id IS '试连终结审计的事件 ID，空表示尚未移交';
COMMENT ON COLUMN rule_sink_test.started_at IS '许可领取后开始只读测试的时刻';
COMMENT ON COLUMN rule_sink_test.phases IS '分阶段受控原因和耗时，不含 DNS 地址与接收方正文';
COMMENT ON COLUMN rule_sink_test.reason IS '白名单原因，空字符串表示无';
COMMENT ON COLUMN rule_sink_test.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_test.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_test.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_test.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_test ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_test FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_test_tenant ON rule_sink_test
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink_budget (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    group_name                   text NOT NULL,
    scope_kind                   text NOT NULL,
    scope_id                     uuid NOT NULL,
    pending_count                bigint NOT NULL,
    pending_bytes                bigint NOT NULL,
    publish_count                bigint NOT NULL,
    publish_bytes                bigint NOT NULL,
    degraded_at                  timestamptz,
    is_paused                    boolean NOT NULL,
    available_at                 timestamptz NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_budget PRIMARY KEY (id),
    CONSTRAINT ck_rule_sink_budget_balance CHECK (pending_count >= 0 AND pending_bytes >= 0 AND publish_count >= 0 AND publish_bytes >= 0)
);

CREATE UNIQUE INDEX uk_rule_sink_budget_scope ON rule_sink_budget
    (tenant_id, scope_kind, scope_id);

COMMENT ON TABLE rule_sink_budget IS '每租户与每目标独立的预算，实际发送在途量由同一锁内的活动租约计数';
COMMENT ON COLUMN rule_sink_budget.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_budget.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_budget.group_name IS '受信登录角色所在的唯一出站组';
COMMENT ON COLUMN rule_sink_budget.scope_kind IS 'TENANT 或 TARGET';
COMMENT ON COLUMN rule_sink_budget.scope_id IS '租户或目标 ID';
COMMENT ON COLUMN rule_sink_budget.pending_count IS '尚未一次性释放的责任条数';
COMMENT ON COLUMN rule_sink_budget.pending_bytes IS '尚未释放的业务密文字节数';
COMMENT ON COLUMN rule_sink_budget.publish_count IS '尚未完成双证移交的条数';
COMMENT ON COLUMN rule_sink_budget.publish_bytes IS '尚未完成双证移交的密文字节数';
COMMENT ON COLUMN rule_sink_budget.degraded_at IS '共享依赖异常时间，空表示正常';
COMMENT ON COLUMN rule_sink_budget.is_paused IS '共享背压期间停止新决定';
COMMENT ON COLUMN rule_sink_budget.available_at IS '限速器的理论下一条发送时间（UTC）';
COMMENT ON COLUMN rule_sink_budget.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_budget.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_budget.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_budget.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_budget ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_budget FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_budget_tenant ON rule_sink_budget
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink_runtime (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    group_name                   text NOT NULL,
    target_id                    uuid NOT NULL,
    target_revision              bigint NOT NULL,
    send_epoch                   bigint NOT NULL,
    protocol                     text NOT NULL,
    is_enabled                   boolean NOT NULL,
    is_serial                    boolean NOT NULL,
    max_inflight                 bigint NOT NULL,
    rate_limit                   bigint NOT NULL,
    sequence_no                  bigint NOT NULL,
    serial_stop                  bigint DEFAULT 0 NOT NULL,
    last_ns                      bigint NOT NULL,
    circuit                      text NOT NULL,
    failures                     bigint NOT NULL,
    trips                        bigint NOT NULL,
    probe_at                     timestamptz,
    probe_until                  timestamptz,
    probe_id                     uuid,
    recovered_at                 timestamptz,
    polled_at                    timestamptz NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_runtime PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_sink_runtime_target ON rule_sink_runtime
    (tenant_id, target_id);
CREATE INDEX idx_rule_sink_runtime_poll ON rule_sink_runtime
    (tenant_id, group_name, polled_at, target_id);

COMMENT ON TABLE rule_sink_runtime IS '目标窄行，协调跨副本排序、轮询、断路与试探恢复';
COMMENT ON COLUMN rule_sink_runtime.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_runtime.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_runtime.group_name IS '受信登录角色所在的唯一出站组';
COMMENT ON COLUMN rule_sink_runtime.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_sink_runtime.target_revision IS '固定目标业务修订';
COMMENT ON COLUMN rule_sink_runtime.send_epoch IS '启停与地址切换的发送代次，失效的旧代不可复活';
COMMENT ON COLUMN rule_sink_runtime.protocol IS '已发布协议，未发布时为空';
COMMENT ON COLUMN rule_sink_runtime.is_enabled IS '当前可否接受外部动作';
COMMENT ON COLUMN rule_sink_runtime.is_serial IS '按目标内序号阻塞所有未确定前序';
COMMENT ON COLUMN rule_sink_runtime.max_inflight IS '并发批次上限';
COMMENT ON COLUMN rule_sink_runtime.rate_limit IS '每秒条数上限';
COMMENT ON COLUMN rule_sink_runtime.sequence_no IS '最后一次分配的目标内序号';
COMMENT ON COLUMN rule_sink_runtime.serial_stop IS '已移交未知的串行修订，0 表示未因顺序暂停';
COMMENT ON COLUMN rule_sink_runtime.last_ns IS 'InfluxDB 独占序列上次分配的纳秒时间';
COMMENT ON COLUMN rule_sink_runtime.circuit IS 'CLOSED、OPEN、HALF_OPEN 或 BLOCKED';
COMMENT ON COLUMN rule_sink_runtime.failures IS '可归属该目标的连续故障数';
COMMENT ON COLUMN rule_sink_runtime.trips IS '连续断路次数，冷却最长五分钟';
COMMENT ON COLUMN rule_sink_runtime.probe_at IS '下次半开时刻，空表示无待探测';
COMMENT ON COLUMN rule_sink_runtime.probe_until IS '半开独占租约时限，空表示无探测';
COMMENT ON COLUMN rule_sink_runtime.probe_id IS '半开的尝试 ID，空表示当前未探测';
COMMENT ON COLUMN rule_sink_runtime.recovered_at IS '阶梯恢复开始时间，空表示正常速率';
COMMENT ON COLUMN rule_sink_runtime.polled_at IS '最近选中该目标的时刻，用于分组内轮询';
COMMENT ON COLUMN rule_sink_runtime.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_runtime.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_runtime.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_runtime.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_runtime ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_runtime FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_runtime_tenant ON rule_sink_runtime
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sink_dispatch (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    group_name                   text NOT NULL,
    route_revision               bigint NOT NULL,
    policy_revision              bigint NOT NULL,
    target_id                    uuid NOT NULL,
    target_revision              bigint NOT NULL,
    send_epoch                   bigint NOT NULL,
    action_id                    uuid NOT NULL,
    trace_parent                 text NOT NULL,
    retry_id                     uuid,
    grant_id                     uuid NOT NULL,
    sequence_no                  bigint NOT NULL,
    write_ns                     bigint NOT NULL,
    is_queryable                 boolean NOT NULL,
    is_deduplicated              boolean NOT NULL,
    signature_version            bigint NOT NULL,
    wire                         bytea NOT NULL,
    wire_digest                  bytea NOT NULL,
    payload_cipher               bytea,
    -- PG-57 与 PG-63 要求密钥列严格匹配 tenant_data_key.version，独立保持整数。
    -- squawk-ignore prefer-bigint-over-int
    key_version                  integer NOT NULL,
    payload_digest               bytea NOT NULL,
    payload_size                 bigint NOT NULL,
    reserved_bytes               bigint NOT NULL,
    event_time                   timestamptz NOT NULL,
    deadline                     timestamptz NOT NULL,
    state                        text NOT NULL,
    reason                       text NOT NULL,
    publish_seq                  bigint NOT NULL,
    published_at                 timestamptz,
    stream_created_ns            bigint NOT NULL,
    replay_count                 bigint NOT NULL,
    has_uncertain                boolean NOT NULL,
    lease_generation             bigint NOT NULL,
    lease_until                  timestamptz,
    next_attempt_at              timestamptz NOT NULL,
    handoff_at                   timestamptz,
    released_at                  timestamptz,
    transport_revision           bigint NOT NULL,
    applied_revision             bigint NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_sink_dispatch PRIMARY KEY (id),
    CONSTRAINT ck_rule_sink_dispatch_digests CHECK (octet_length(wire_digest) = 32 AND octet_length(payload_digest) = 32),
    CONSTRAINT ck_rule_sink_dispatch_sizes CHECK (payload_size BETWEEN 1 AND 32768 AND reserved_bytes >= 0 AND octet_length(wire) <= 4096)
);

CREATE UNIQUE INDEX uk_rule_sink_dispatch_action ON rule_sink_dispatch
    (tenant_id, action_id);
CREATE UNIQUE INDEX uk_rule_sink_dispatch_target_order ON rule_sink_dispatch
    (tenant_id, target_id, sequence_no);
CREATE INDEX idx_rule_sink_dispatch_grant ON rule_sink_dispatch
    (tenant_id, grant_id);
CREATE INDEX idx_rule_sink_dispatch_pending ON rule_sink_dispatch
    (tenant_id, group_name, next_attempt_at, target_id, id) WHERE handoff_at IS NULL;
CREATE INDEX idx_rule_sink_dispatch_published ON rule_sink_dispatch
    (tenant_id, published_at, id) WHERE publish_seq > 0 AND handoff_at IS NULL;
CREATE INDEX idx_rule_sink_dispatch_expiry ON rule_sink_dispatch
    (tenant_id, deadline, id) WHERE payload_cipher IS NOT NULL;
CREATE INDEX idx_rule_sink_dispatch_cleanup ON rule_sink_dispatch
    (tenant_id, released_at, id) WHERE released_at IS NOT NULL;
CREATE INDEX idx_rule_sink_dispatch_held ON rule_sink_dispatch
    (tenant_id, target_id, created_at, id) WHERE released_at IS NULL;

COMMENT ON TABLE rule_sink_dispatch IS 'SINK 专用发布意图，业务密文不可被出站工作组直接读取';
COMMENT ON COLUMN rule_sink_dispatch.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_sink_dispatch.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_sink_dispatch.group_name IS '受信登录角色所在的唯一出站组';
COMMENT ON COLUMN rule_sink_dispatch.route_revision IS '固定的租户路由修订';
COMMENT ON COLUMN rule_sink_dispatch.policy_revision IS '固定的出站策略修订';
COMMENT ON COLUMN rule_sink_dispatch.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_sink_dispatch.target_revision IS '固定目标业务修订';
COMMENT ON COLUMN rule_sink_dispatch.send_epoch IS '启停与地址切换的发送代次，失效的旧代不可复活';
COMMENT ON COLUMN rule_sink_dispatch.action_id IS '稳定动作 ID，逻辑关联 rule_action';
COMMENT ON COLUMN rule_sink_dispatch.trace_parent IS '服务端生成的链路上下文，不对外转发';
COMMENT ON COLUMN rule_sink_dispatch.retry_id IS '已执行的最后一次授权重试请求，空表示从未执行';
COMMENT ON COLUMN rule_sink_dispatch.grant_id IS '原授权 ID，复核使用动作库的同代授权与连续成员段';
COMMENT ON COLUMN rule_sink_dispatch.sequence_no IS '目标内意图顺序';
COMMENT ON COLUMN rule_sink_dispatch.write_ns IS '生成时冻结的独占写入时间，纳秒';
COMMENT ON COLUMN rule_sink_dispatch.is_queryable IS '冻结的只读核对能力';
COMMENT ON COLUMN rule_sink_dispatch.is_deduplicated IS '冻结的业务去重能力';
COMMENT ON COLUMN rule_sink_dispatch.signature_version IS '固定存储签名的凭据版本，紧急吊销后失效';
COMMENT ON COLUMN rule_sink_dispatch.wire IS '精确序列化的传输指针，不含载荷';
COMMENT ON COLUMN rule_sink_dispatch.wire_digest IS '传输指针的 SHA-256 摘要';
COMMENT ON COLUMN rule_sink_dispatch.payload_cipher IS '业务字节和原始签名的信封密文，终结不可重试后清空';
COMMENT ON COLUMN rule_sink_dispatch.key_version IS '信封加密 DEK 版本号';
COMMENT ON COLUMN rule_sink_dispatch.payload_digest IS '业务字节 SHA-256 摘要';
COMMENT ON COLUMN rule_sink_dispatch.payload_size IS '原始字节数，用于只读核对';
COMMENT ON COLUMN rule_sink_dispatch.reserved_bytes IS '冻结的密文字节预算，释放时只扣一次';
COMMENT ON COLUMN rule_sink_dispatch.event_time IS '原始事件时刻，消息头按毫秒发送';
COMMENT ON COLUMN rule_sink_dispatch.deadline IS '最迟派发时间';
COMMENT ON COLUMN rule_sink_dispatch.state IS '当前状态，按控制面状态机推进';
COMMENT ON COLUMN rule_sink_dispatch.reason IS '白名单原因，空字符串表示无';
COMMENT ON COLUMN rule_sink_dispatch.publish_seq IS '已核实的流序号，0 表示未确认';
COMMENT ON COLUMN rule_sink_dispatch.published_at IS '收到 PubAck 时刻，空表示未确认';
COMMENT ON COLUMN rule_sink_dispatch.stream_created_ns IS '发布时确认的原流创建时间，纳秒。零表示无有效流身份证明';
COMMENT ON COLUMN rule_sink_dispatch.replay_count IS '发布时分配的补偿序号，首次为零';
COMMENT ON COLUMN rule_sink_dispatch.has_uncertain IS '曾经存在无法证明未接收的尝试，不允许据后续拒绝断言未接收';
COMMENT ON COLUMN rule_sink_dispatch.lease_generation IS '每次领取递增的租约代次';
COMMENT ON COLUMN rule_sink_dispatch.lease_until IS '租约截止时间，空表示未领取';
COMMENT ON COLUMN rule_sink_dispatch.next_attempt_at IS '下次允许领取发布租约的时刻';
COMMENT ON COLUMN rule_sink_dispatch.handoff_at IS '完成双证交接或明确放弃，空表示尚未移交';
COMMENT ON COLUMN rule_sink_dispatch.released_at IS '责任预算释放时间，空表示仍需跟进责任';
COMMENT ON COLUMN rule_sink_dispatch.transport_revision IS '接管前的本地发布状态修订，从一开始';
COMMENT ON COLUMN rule_sink_dispatch.applied_revision IS 'eval 端已应用投递结果的最大修订，防止重复释放和重做后继';
COMMENT ON COLUMN rule_sink_dispatch.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_sink_dispatch.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_sink_dispatch.created_by IS '创建主体';
COMMENT ON COLUMN rule_sink_dispatch.updated_by IS '最近变更主体';

ALTER TABLE rule_sink_dispatch ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sink_dispatch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sink_dispatch_tenant ON rule_sink_dispatch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_delivery (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    group_name                   text NOT NULL,
    route_revision               bigint NOT NULL,
    target_id                    uuid NOT NULL,
    target_revision              bigint NOT NULL,
    send_epoch                   bigint NOT NULL,
    action_id                    uuid NOT NULL,
    stream_seq                   bigint NOT NULL,
    sequence_no                  bigint NOT NULL,
    state                        text NOT NULL,
    reason                       text NOT NULL,
    result_revision              bigint NOT NULL,
    write_count                  bigint NOT NULL,
    query_count                  bigint NOT NULL,
    delay_count                  bigint NOT NULL,
    retry_not_before             timestamptz,
    is_manual_query              boolean NOT NULL,
    has_unresolved               boolean NOT NULL,
    is_queryable                 boolean NOT NULL,
    is_deduplicated              boolean NOT NULL,
    deadline                     timestamptz NOT NULL,
    first_write_at               timestamptz,
    last_write_at                timestamptz,
    next_attempt_at              timestamptz,
    lease_generation             bigint NOT NULL,
    lease_until                  timestamptz,
    attempt_id                   uuid,
    request_id                   uuid,
    attempt_at                   timestamptz,
    purpose                      text NOT NULL,
    work_deadline                timestamptz,
    closed_at                    timestamptz,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_delivery PRIMARY KEY (id),
    CONSTRAINT ck_rule_delivery_writes CHECK (write_count BETWEEN 0 AND 16),
    CONSTRAINT ck_rule_delivery_revision CHECK (result_revision > 0)
);

CREATE UNIQUE INDEX uk_rule_delivery_action ON rule_delivery
    (tenant_id, action_id);
CREATE INDEX idx_rule_delivery_report ON rule_delivery
    (tenant_id, updated_at, id);
CREATE INDEX idx_rule_delivery_list ON rule_delivery
    (tenant_id, target_id, created_at DESC, id DESC);
CREATE INDEX idx_rule_delivery_ready ON rule_delivery
    (tenant_id, group_name, target_id, next_attempt_at, id) WHERE state IN ('READY', 'RETRY_WAIT', 'VERIFYING');
CREATE INDEX idx_rule_delivery_inflight ON rule_delivery
    (tenant_id, group_name, target_id, lease_until, id) WHERE state IN ('CLAIMED', 'SENDING');
CREATE INDEX idx_rule_delivery_uncertain ON rule_delivery
    (tenant_id, last_write_at, id) WHERE has_unresolved AND closed_at IS NULL;

COMMENT ON TABLE rule_delivery IS '唯一动作的本地接管和外发事实，PubAck 与接管齐全才可领取';
COMMENT ON COLUMN rule_delivery.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_delivery.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_delivery.group_name IS '受信登录角色所在的唯一出站组';
COMMENT ON COLUMN rule_delivery.route_revision IS '固定的租户路由修订';
COMMENT ON COLUMN rule_delivery.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_delivery.target_revision IS '固定目标业务修订';
COMMENT ON COLUMN rule_delivery.send_epoch IS '启停与地址切换的发送代次，失效的旧代不可复活';
COMMENT ON COLUMN rule_delivery.action_id IS '稳定动作 ID，逻辑关联 rule_action';
COMMENT ON COLUMN rule_delivery.stream_seq IS '接管时流序号，与首个 PubAck 分别取证';
COMMENT ON COLUMN rule_delivery.sequence_no IS '目标内序号，禁止串行越过未决项';
COMMENT ON COLUMN rule_delivery.state IS '当前状态，按控制面状态机推进';
COMMENT ON COLUMN rule_delivery.reason IS '白名单原因，空字符串表示无';
COMMENT ON COLUMN rule_delivery.result_revision IS '单调递增的投递修订';
COMMENT ON COLUMN rule_delivery.write_count IS '实际写出次数，最多十六次';
COMMENT ON COLUMN rule_delivery.query_count IS '最后一次业务写入后的只读核对次数';
COMMENT ON COLUMN rule_delivery.delay_count IS '退避次数，包含未取得授权的延迟';
COMMENT ON COLUMN rule_delivery.retry_not_before IS '对端 Retry-After 规定的后续尝试下界，空为未指定';
COMMENT ON COLUMN rule_delivery.is_manual_query IS '人工申请核对，禁止再次写入';
COMMENT ON COLUMN rule_delivery.has_unresolved IS '存在无法排除的写出结果';
COMMENT ON COLUMN rule_delivery.is_queryable IS '原目标支持按键只读查证';
COMMENT ON COLUMN rule_delivery.is_deduplicated IS '原目标具备经核验的持久去重或条件写';
COMMENT ON COLUMN rule_delivery.deadline IS '不受核对延长的业务写出时限';
COMMENT ON COLUMN rule_delivery.first_write_at IS '首次可能写出时刻，空表示从未写出';
COMMENT ON COLUMN rule_delivery.last_write_at IS '最晚可能写出时刻，空表示从未写出';
COMMENT ON COLUMN rule_delivery.next_attempt_at IS '下次调度时间，终态为空';
COMMENT ON COLUMN rule_delivery.lease_generation IS '每次领取递增的租约代次';
COMMENT ON COLUMN rule_delivery.lease_until IS '租约截止时间，空表示未领取';
COMMENT ON COLUMN rule_delivery.attempt_id IS '本次尝试 ID，空表示未领取';
COMMENT ON COLUMN rule_delivery.request_id IS '一次性材料请求键，空表示未领取';
COMMENT ON COLUMN rule_delivery.attempt_at IS '当前尝试创建时间，定位跨月回写，空表示未领取';
COMMENT ON COLUMN rule_delivery.purpose IS 'SEND 或 QUERY，未领取时为空';
COMMENT ON COLUMN rule_delivery.work_deadline IS '本次领取截止时间，未领取时为空';
COMMENT ON COLUMN rule_delivery.closed_at IS '未知记录受控关闭时刻，空表示尚未关闭';
COMMENT ON COLUMN rule_delivery.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_delivery.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_delivery.created_by IS '创建主体';
COMMENT ON COLUMN rule_delivery.updated_by IS '最近变更主体';

ALTER TABLE rule_delivery ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_delivery FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_delivery_tenant ON rule_delivery
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_delivery_attempt (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    group_name                   text NOT NULL,
    target_id                    uuid NOT NULL,
    action_id                    uuid NOT NULL,
    delivery_id                  uuid NOT NULL,
    lease_generation             bigint NOT NULL,
    purpose                      text NOT NULL,
    credential_version           bigint DEFAULT 0 NOT NULL,
    request_id                   uuid NOT NULL,
    authorized_at                timestamptz,
    permit_until                 timestamptz,
    started_at                   timestamptz,
    revoked_at                   timestamptz,
    late_at                      timestamptz,
    late_outcome                 text,
    late_digest                  bytea,
    finished_at                  timestamptz,
    outcome                      text NOT NULL,
    reason                       text NOT NULL,
    evidence_digest              bytea,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_delivery_attempt PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_rule_delivery_attempt_list ON rule_delivery_attempt
    (tenant_id, delivery_id, created_at DESC, id DESC);
CREATE INDEX idx_rule_delivery_attempt_action ON rule_delivery_attempt
    (tenant_id, action_id, created_at DESC);

COMMENT ON TABLE rule_delivery_attempt IS '受租约代次保护的尝试证据，UTC 月分区';
COMMENT ON COLUMN rule_delivery_attempt.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_delivery_attempt.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_delivery_attempt.group_name IS '受信登录角色所在的唯一出站组';
COMMENT ON COLUMN rule_delivery_attempt.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_delivery_attempt.action_id IS '稳定动作 ID，逻辑关联 rule_action';
COMMENT ON COLUMN rule_delivery_attempt.delivery_id IS '接管 ID，逻辑关联 rule_delivery';
COMMENT ON COLUMN rule_delivery_attempt.lease_generation IS '每次领取递增的租约代次';
COMMENT ON COLUMN rule_delivery_attempt.purpose IS 'SEND 或 QUERY，用途不可由客户端选择';
COMMENT ON COLUMN rule_delivery_attempt.credential_version IS '签发方填写的凭据版本，0 表示未授权';
COMMENT ON COLUMN rule_delivery_attempt.request_id IS '一次性签发键';
COMMENT ON COLUMN rule_delivery_attempt.authorized_at IS '签发时间，空表示尚未签发';
COMMENT ON COLUMN rule_delivery_attempt.permit_until IS '材料许可截止时间，空表示尚未签发';
COMMENT ON COLUMN rule_delivery_attempt.started_at IS '成功提交写出许可消费时间，空表示没有开始';
COMMENT ON COLUMN rule_delivery_attempt.revoked_at IS '紧急吊销在途许可的时刻，空表示未吊销';
COMMENT ON COLUMN rule_delivery_attempt.late_at IS '迟到证据登记时间，不推进投递状态';
COMMENT ON COLUMN rule_delivery_attempt.late_outcome IS '失租后收到的协议结论，空表示无迟到结果';
COMMENT ON COLUMN rule_delivery_attempt.late_digest IS '迟到外部凭证的摘要';
COMMENT ON COLUMN rule_delivery_attempt.finished_at IS '记账时刻，空表示尚未记账';
COMMENT ON COLUMN rule_delivery_attempt.outcome IS '白名单结论，空表示在途';
COMMENT ON COLUMN rule_delivery_attempt.reason IS '白名单原因，空字符串表示无';
COMMENT ON COLUMN rule_delivery_attempt.evidence_digest IS '受控证据的 SHA-256 摘要，空表示无外部凭证';
COMMENT ON COLUMN rule_delivery_attempt.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_delivery_attempt.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_delivery_attempt.created_by IS '创建主体';
COMMENT ON COLUMN rule_delivery_attempt.updated_by IS '最近变更主体';

ALTER TABLE rule_delivery_attempt ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_delivery_attempt FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_delivery_attempt_tenant ON rule_delivery_attempt
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_delivery_closure (
    id                           uuid NOT NULL,
    tenant_id                    uuid NOT NULL,
    target_id                    uuid NOT NULL,
    target_revision              bigint NOT NULL,
    action_id                    uuid NOT NULL,
    delivery_id                  uuid NOT NULL,
    grant_id                     uuid NOT NULL,
    payload_digest               bytea NOT NULL,
    attempt_id                   uuid NOT NULL,
    reason                       text NOT NULL,
    evidence_digest              bytea,
    closed_at                    timestamptz NOT NULL,
    audit_id                     uuid NOT NULL,
    created_at                   timestamptz NOT NULL,
    updated_at                   timestamptz NOT NULL,
    created_by                   text NOT NULL,
    updated_by                   text NOT NULL,
    CONSTRAINT pk_rule_delivery_closure PRIMARY KEY (id, closed_at)
) PARTITION BY RANGE (closed_at);

CREATE INDEX idx_rule_delivery_closure_action ON rule_delivery_closure
    (tenant_id, action_id, closed_at DESC);
CREATE INDEX idx_rule_delivery_closure_delivery ON rule_delivery_closure
    (tenant_id, delivery_id, closed_at DESC);

COMMENT ON TABLE rule_delivery_closure IS '未知结果的受审计移交记录，移交后仍为 UNKNOWN';
COMMENT ON COLUMN rule_delivery_closure.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_delivery_closure.tenant_id IS '租户 UUID';
COMMENT ON COLUMN rule_delivery_closure.target_id IS '目标 ID，逻辑关联 rule_sink';
COMMENT ON COLUMN rule_delivery_closure.target_revision IS '固定目标业务修订';
COMMENT ON COLUMN rule_delivery_closure.action_id IS '稳定动作 ID，逻辑关联 rule_action';
COMMENT ON COLUMN rule_delivery_closure.delivery_id IS '接管 ID，逻辑关联 rule_delivery';
COMMENT ON COLUMN rule_delivery_closure.grant_id IS '原动作授权 ID';
COMMENT ON COLUMN rule_delivery_closure.payload_digest IS '冻结原文的 SHA-256 摘要';
COMMENT ON COLUMN rule_delivery_closure.attempt_id IS '最后一次关联尝试';
COMMENT ON COLUMN rule_delivery_closure.reason IS '白名单原因，空字符串表示无';
COMMENT ON COLUMN rule_delivery_closure.evidence_digest IS '受控证据的 SHA-256 摘要，空表示无外部凭证';
COMMENT ON COLUMN rule_delivery_closure.closed_at IS '受控移交时间';
COMMENT ON COLUMN rule_delivery_closure.audit_id IS '同一事务 outbox 审计记录标识';
COMMENT ON COLUMN rule_delivery_closure.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN rule_delivery_closure.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN rule_delivery_closure.created_by IS '创建主体';
COMMENT ON COLUMN rule_delivery_closure.updated_by IS '最近变更主体';

ALTER TABLE rule_delivery_closure ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_delivery_closure FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_delivery_closure_tenant ON rule_delivery_closure
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE rule_delivery_closure;
DROP TABLE rule_delivery_attempt;
DROP TABLE rule_delivery;
DROP TABLE rule_sink_dispatch;
DROP TABLE rule_sink_runtime;
DROP TABLE rule_sink_budget;
DROP TABLE rule_sink_test;
DROP TABLE rule_sink_request;
DROP TABLE rule_sink_credential;
DROP TABLE rule_sink_version;
DROP TABLE rule_sink;
DROP TABLE rule_sink_route;
