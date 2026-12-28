-- 隔离出口。发送、只读查证分属不同工作代次，按尝试号定位月分区，回证只追加摘要。
-- +goose Up

CREATE TABLE notify_dispatch (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    object_id                   uuid NOT NULL,
    channel_id                  uuid NOT NULL,
    channel_revision            bigint NOT NULL,
    policy_revision             bigint NOT NULL,
    protocol                    text NOT NULL,
    purpose                     text NOT NULL,
    member_count                bigint NOT NULL,
    eligible_at                 timestamptz NOT NULL,
    expires_at                  timestamptz NOT NULL,
    body_hmac                   bytea NOT NULL,
    body_cipher                 bytea,
    -- PG-57、PG-63：信封版本与租户密钥表保持一致，约束为正整数。
    -- squawk-ignore prefer-bigint-over-int
    key_version                 integer,
    identity_hmac               bytea NOT NULL,
    account_hmac                bytea NOT NULL,
    target_hmac                 bytea NOT NULL,
    state                       text NOT NULL,
    reason                      text NOT NULL,
    evidence_kind               text NOT NULL,
    accepted_at                 timestamptz,
    delivered_at                timestamptz,
    retryable                   boolean NOT NULL,
    receipt_pending             boolean NOT NULL,
    can_query                   boolean NOT NULL,
    observe_from                timestamptz,
    reconcile_until             timestamptz,
    send_attempt_id             uuid,
    send_attempt_at             timestamptz,
    auto_limit                  bigint NOT NULL,
    manual_limit                bigint NOT NULL,
    attempt_count               bigint NOT NULL,
    query_count                 bigint NOT NULL,
    manual_count                bigint NOT NULL,
    retry_ids                   uuid[] NOT NULL,
    first_started_at            timestamptz,
    sli_due_at                  timestamptz,
    sli_settled_at              timestamptz,
    sli_result                  text,
    sli_elapsed_us              bigint,
    disputed                    boolean NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_dispatch PRIMARY KEY (id),
    CONSTRAINT ck_notify_dispatch_identity CHECK (octet_length(body_hmac) = 32 AND octet_length(identity_hmac) = 32 AND octet_length(account_hmac) = 32 AND octet_length(target_hmac) = 32),
    CONSTRAINT ck_notify_dispatch_count CHECK (auto_limit BETWEEN 1 AND 4 AND manual_limit BETWEEN 0 AND 2 AND member_count BETWEEN 1 AND 50 AND attempt_count BETWEEN 0 AND 6 AND manual_count BETWEEN 0 AND 2 AND query_count >= 0),
    CONSTRAINT ck_notify_dispatch_revision CHECK (channel_revision > 0 AND policy_revision > 0),
    CONSTRAINT ck_notify_dispatch_purpose CHECK (purpose IN ('BUSINESS', 'SEND_TEST', 'PROBE', 'VERIFY')),
    CONSTRAINT ck_notify_dispatch_state CHECK (state IN ('', 'ACCEPTED', 'DELIVERED', 'FAILED', 'UNKNOWN', 'SUPPRESSED', 'CONNECTED')),
    CONSTRAINT ck_notify_dispatch_key_version CHECK ((body_cipher IS NULL) = (key_version IS NULL) AND key_version > 0),
    CONSTRAINT ck_notify_dispatch_sli CHECK ((sli_due_at IS NOT NULL) = (purpose = 'BUSINESS') AND (sli_settled_at IS NULL) = (sli_result IS NULL) AND (sli_elapsed_us IS NULL) = (sli_result IS NULL) AND sli_elapsed_us >= 0 AND sli_result IN ('ok', 'error', 'timeout', 'excluded'))
);

CREATE INDEX idx_notify_dispatch_tenant_object ON notify_dispatch (tenant_id, object_id);
CREATE INDEX idx_notify_dispatch_tenant_channel_pending ON notify_dispatch (tenant_id, channel_id) INCLUDE (member_count) WHERE state = '';
CREATE INDEX idx_notify_dispatch_tenant_send ON notify_dispatch (tenant_id, send_attempt_id) WHERE send_attempt_id IS NOT NULL;
CREATE INDEX idx_notify_dispatch_tenant_created ON notify_dispatch (tenant_id, created_at);
CREATE INDEX idx_notify_dispatch_tenant_pending ON notify_dispatch (tenant_id, protocol, state) WHERE receipt_pending;
CREATE INDEX idx_notify_dispatch_tenant_sli ON notify_dispatch (tenant_id, sli_due_at, id) WHERE sli_due_at IS NOT NULL AND sli_settled_at IS NULL;

COMMENT ON TABLE notify_dispatch IS '封口后固定的投递及其当前结论，完成自动与补偿重试后清理加密正文';
COMMENT ON COLUMN notify_dispatch.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_dispatch.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_dispatch.object_id IS '目标、挑战或探测对象';
COMMENT ON COLUMN notify_dispatch.channel_id IS '固定渠道';
COMMENT ON COLUMN notify_dispatch.channel_revision IS '授权渠道修订';
COMMENT ON COLUMN notify_dispatch.policy_revision IS '出口策略代次';
COMMENT ON COLUMN notify_dispatch.protocol IS '协议类别';
COMMENT ON COLUMN notify_dispatch.purpose IS '授权用途';
COMMENT ON COLUMN notify_dispatch.member_count IS '已封口目标数';
COMMENT ON COLUMN notify_dispatch.eligible_at IS '计划发送时间，仅显式免打扰时段可延后';
COMMENT ON COLUMN notify_dispatch.expires_at IS '最晚允许起发时刻';
COMMENT ON COLUMN notify_dispatch.body_hmac IS '整份冻结意图的租户盲索引';
COMMENT ON COLUMN notify_dispatch.body_cipher IS '仅待发阶段保留的内容信封';
COMMENT ON COLUMN notify_dispatch.key_version IS '内容信封密钥版本';
COMMENT ON COLUMN notify_dispatch.identity_hmac IS '预期渠道主体与协议身份盲索引';
COMMENT ON COLUMN notify_dispatch.account_hmac IS '提供商账号盲索引';
COMMENT ON COLUMN notify_dispatch.target_hmac IS '地址或固定端点盲索引';
COMMENT ON COLUMN notify_dispatch.state IS '当前最终阶段，空串表示仍待处理';
COMMENT ON COLUMN notify_dispatch.reason IS '有限原因';
COMMENT ON COLUMN notify_dispatch.evidence_kind IS '最近有效证据类别';
COMMENT ON COLUMN notify_dispatch.accepted_at IS '首次确认受理';
COMMENT ON COLUMN notify_dispatch.delivered_at IS '首次确认送达';
COMMENT ON COLUMN notify_dispatch.retryable IS '是否仍准许人工补偿';
COMMENT ON COLUMN notify_dispatch.receipt_pending IS '是否仍需查证或等待迟报';
COMMENT ON COLUMN notify_dispatch.can_query IS '是否有可精确匹配的查询键';
COMMENT ON COLUMN notify_dispatch.observe_from IS '最近物理发送写出时刻，失联按发放时刻保守裁剪';
COMMENT ON COLUMN notify_dispatch.reconcile_until IS '原始查证截止';
COMMENT ON COLUMN notify_dispatch.send_attempt_id IS '最近物理发送';
COMMENT ON COLUMN notify_dispatch.send_attempt_at IS '对应发送的精确月分区键';
COMMENT ON COLUMN notify_dispatch.auto_limit IS '创建时冻结的自动发送上限，含首次';
COMMENT ON COLUMN notify_dispatch.manual_limit IS '创建时冻结的显式补偿上限';
COMMENT ON COLUMN notify_dispatch.attempt_count IS '发送次数，含自动重试与补偿';
COMMENT ON COLUMN notify_dispatch.query_count IS '独立查证次数';
COMMENT ON COLUMN notify_dispatch.manual_count IS '已登记人工补偿次数';
COMMENT ON COLUMN notify_dispatch.retry_ids IS '已登记人工补偿幂等键';
COMMENT ON COLUMN notify_dispatch.first_started_at IS '首次已核实的真实发送时刻，独立于调度超时结论';
COMMENT ON COLUMN notify_dispatch.sli_due_at IS '首次合规外发应开始写出的截止时间';
COMMENT ON COLUMN notify_dispatch.sli_settled_at IS '抢占首次调度时延计量权的时刻';
COMMENT ON COLUMN notify_dispatch.sli_result IS '持久化首次调度结论，供对账并排除抑制项';
COMMENT ON COLUMN notify_dispatch.sli_elapsed_us IS '自最早合规外发时刻起的微秒延迟';
COMMENT ON COLUMN notify_dispatch.disputed IS '是否暂停自动查证等待核查';
COMMENT ON COLUMN notify_dispatch.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_dispatch.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_dispatch.created_by IS '创建主体';
COMMENT ON COLUMN notify_dispatch.updated_by IS '修改主体';

ALTER TABLE notify_dispatch ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_dispatch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_dispatch_tenant ON notify_dispatch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_dispatch_work (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    dispatch_id                 uuid NOT NULL,
    operation                   text NOT NULL,
    state                       text NOT NULL,
    due_at                      timestamptz,
    deadline                    timestamptz NOT NULL,
    local_only                  boolean NOT NULL,
    generation                  bigint NOT NULL,
    lease_until                 timestamptz,
    attempt_id                  uuid,
    failures                    bigint NOT NULL,
    wait_hmac                   bytea,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_dispatch_work PRIMARY KEY (id),
    CONSTRAINT ck_notify_dispatch_work_operation CHECK (operation IN ('SEND', 'PROBE', 'QUERY')),
    CONSTRAINT ck_notify_dispatch_work_state CHECK (state IN ('PENDING', 'LEASED', 'SENDING', 'CLOSED')),
    CONSTRAINT ck_notify_dispatch_work_generation CHECK (generation >= 0 AND failures >= 0),
    CONSTRAINT ck_notify_dispatch_work_wait CHECK (octet_length(wait_hmac) = 32)
);

CREATE UNIQUE INDEX uk_notify_dispatch_work_tenant_dispatch_operation ON notify_dispatch_work (tenant_id, dispatch_id, operation);
CREATE INDEX idx_notify_dispatch_work_tenant_due ON notify_dispatch_work (tenant_id, due_at, id) WHERE due_at IS NOT NULL;
CREATE INDEX idx_notify_dispatch_work_tenant_attempt ON notify_dispatch_work (tenant_id, attempt_id) WHERE attempt_id IS NOT NULL;
CREATE INDEX idx_notify_dispatch_work_tenant_wait ON notify_dispatch_work (tenant_id, wait_hmac, due_at, id) WHERE wait_hmac IS NOT NULL;

COMMENT ON TABLE notify_dispatch_work IS '单次操作工作项。已写出可能失联的发送禁止换代重领';
COMMENT ON COLUMN notify_dispatch_work.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_dispatch_work.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_dispatch_work.dispatch_id IS '冻结投递标识';
COMMENT ON COLUMN notify_dispatch_work.operation IS '固定操作';
COMMENT ON COLUMN notify_dispatch_work.state IS '工作阶段';
COMMENT ON COLUMN notify_dispatch_work.due_at IS '下次到期回收、查证或材料销毁时刻';
COMMENT ON COLUMN notify_dispatch_work.deadline IS '操作绝对截止';
COMMENT ON COLUMN notify_dispatch_work.local_only IS '仅对本地账本操作';
COMMENT ON COLUMN notify_dispatch_work.generation IS '工作领取代次';
COMMENT ON COLUMN notify_dispatch_work.lease_until IS '当前代次到期时间';
COMMENT ON COLUMN notify_dispatch_work.attempt_id IS '已获准的尝试';
COMMENT ON COLUMN notify_dispatch_work.failures IS '连续授权依赖故障次数';
COMMENT ON COLUMN notify_dispatch_work.wait_hmac IS '暂态授权依赖或熔断窗口的精准恢复键';
COMMENT ON COLUMN notify_dispatch_work.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_dispatch_work.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_dispatch_work.created_by IS '创建主体';
COMMENT ON COLUMN notify_dispatch_work.updated_by IS '修改主体';

ALTER TABLE notify_dispatch_work ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_dispatch_work FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_dispatch_work_tenant ON notify_dispatch_work
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_dispatch_due (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    shard                       bigint NOT NULL,
    due_at                      timestamptz,
    turn                        timestamptz NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_dispatch_due PRIMARY KEY (id),
    CONSTRAINT ck_notify_dispatch_due_shard CHECK (shard BETWEEN 0 AND 31)
);

CREATE UNIQUE INDEX uk_notify_dispatch_due_tenant_id ON notify_dispatch_due (tenant_id);
CREATE INDEX idx_notify_dispatch_due_shard_due ON notify_dispatch_due (shard, due_at, tenant_id) WHERE due_at IS NOT NULL;
CREATE INDEX idx_notify_dispatch_due_turn_due ON notify_dispatch_due (turn, due_at, tenant_id) WHERE due_at IS NOT NULL;

COMMENT ON TABLE notify_dispatch_due IS '隔离派发轮转索引，平台只读账号仅可读取无内容的候选列';
COMMENT ON COLUMN notify_dispatch_due.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_dispatch_due.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_dispatch_due.shard IS '稳定租户分片';
COMMENT ON COLUMN notify_dispatch_due.due_at IS '租户全部非终结待办中的最早时刻';
COMMENT ON COLUMN notify_dispatch_due.turn IS '上次领取轮转时间';
COMMENT ON COLUMN notify_dispatch_due.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_dispatch_due.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_dispatch_due.created_by IS '创建主体';
COMMENT ON COLUMN notify_dispatch_due.updated_by IS '修改主体';

ALTER TABLE notify_dispatch_due ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_dispatch_due FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_dispatch_due_tenant ON notify_dispatch_due
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_attempt_key (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    dispatch_id                 uuid NOT NULL,
    operation                   text NOT NULL,
    sequence                    bigint NOT NULL,
    attempt_at                  timestamptz NOT NULL,
    arm_request_id              uuid NOT NULL,
    arm_digest                  bytea NOT NULL,
    start_before                timestamptz NOT NULL,
    report_request_id           uuid,
    report_digest               bytea,
    account_hmac                bytea NOT NULL,
    provider_ref_hmac           bytea,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_attempt_key PRIMARY KEY (id),
    CONSTRAINT ck_notify_attempt_key_sequence CHECK (sequence > 0),
    CONSTRAINT ck_notify_attempt_key_digest CHECK (octet_length(arm_digest) = 32 AND octet_length(account_hmac) = 32)
);

CREATE UNIQUE INDEX uk_notify_attempt_key_tenant_dispatch_operation_sequence ON notify_attempt_key (tenant_id, dispatch_id, operation, sequence);
CREATE UNIQUE INDEX uk_notify_attempt_key_tenant_arm ON notify_attempt_key (tenant_id, arm_request_id);
CREATE UNIQUE INDEX uk_notify_attempt_key_tenant_report ON notify_attempt_key (tenant_id, report_request_id) WHERE report_request_id IS NOT NULL;
CREATE INDEX idx_notify_attempt_key_tenant_provider ON notify_attempt_key (tenant_id, account_hmac, provider_ref_hmac) WHERE provider_ref_hmac IS NOT NULL;
CREATE INDEX idx_notify_attempt_key_tenant_time ON notify_attempt_key (tenant_id, attempt_at);

COMMENT ON TABLE notify_attempt_key IS '尝试跨月唯一键和授权请求重放索引，主键与物理尝试相同';
COMMENT ON COLUMN notify_attempt_key.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_attempt_key.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_attempt_key.dispatch_id IS '冻结投递';
COMMENT ON COLUMN notify_attempt_key.operation IS '操作类别';
COMMENT ON COLUMN notify_attempt_key.sequence IS '操作内递增序号';
COMMENT ON COLUMN notify_attempt_key.attempt_at IS '尝试分区时刻';
COMMENT ON COLUMN notify_attempt_key.arm_request_id IS '许可请求幂等键';
COMMENT ON COLUMN notify_attempt_key.arm_digest IS '含证明摘要的授权请求摘要';
COMMENT ON COLUMN notify_attempt_key.start_before IS '不得延长的写出许可截止';
COMMENT ON COLUMN notify_attempt_key.report_request_id IS '首次被接受的报告请求键';
COMMENT ON COLUMN notify_attempt_key.report_digest IS '固定观测摘要，排除当前到达时间';
COMMENT ON COLUMN notify_attempt_key.account_hmac IS '提供商账户指纹';
COMMENT ON COLUMN notify_attempt_key.provider_ref_hmac IS '精确已发流水指纹';
COMMENT ON COLUMN notify_attempt_key.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_attempt_key.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_attempt_key.created_by IS '创建主体';
COMMENT ON COLUMN notify_attempt_key.updated_by IS '修改主体';

ALTER TABLE notify_attempt_key ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_attempt_key FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_attempt_key_tenant ON notify_attempt_key
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_attempt (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    dispatch_id                 uuid NOT NULL,
    sequence                    bigint NOT NULL,
    operation                   text NOT NULL,
    job_id                      uuid NOT NULL,
    generation                  bigint NOT NULL,
    proof_hash                  bytea NOT NULL,
    credential_revision         bigint NOT NULL,
    circuit_hmac                bytea NOT NULL,
    query_grant_hmac            bytea,
    material_cipher             bytea,
    -- PG-57、PG-63：信封版本与租户密钥表保持一致，约束为正整数。
    -- squawk-ignore prefer-bigint-over-int
    key_version                 integer,
    material_at                 timestamptz,
    provider_ref_cipher         bytea,
    -- PG-57、PG-63：信封版本与租户密钥表保持一致，约束为正整数。
    -- squawk-ignore prefer-bigint-over-int
    provider_ref_key_version    integer,
    state                       text NOT NULL,
    reason                      text NOT NULL,
    evidence_kind               text NOT NULL,
    armed_at                    timestamptz NOT NULL,
    start_before                timestamptz NOT NULL,
    started_at                  timestamptz,
    finished_at                 timestamptz,
    observed_at                 timestamptz,
    observe_until               timestamptz,
    send_attempt_id             uuid,
    send_attempt_at             timestamptz,
    is_disputed                 boolean NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_attempt PRIMARY KEY (id, created_at),
    CONSTRAINT ck_notify_attempt_proof CHECK (octet_length(proof_hash) = 32 AND octet_length(circuit_hmac) = 32),
    CONSTRAINT ck_notify_attempt_permit CHECK (start_before > armed_at AND start_before <= armed_at + INTERVAL '1 second'),
    CONSTRAINT ck_notify_attempt_key_version CHECK ((material_cipher IS NULL) = (key_version IS NULL) AND key_version > 0),
    CONSTRAINT ck_notify_attempt_provider_version CHECK ((provider_ref_cipher IS NULL) = (provider_ref_key_version IS NULL) AND provider_ref_key_version > 0),
    CONSTRAINT ck_notify_attempt_query_grant CHECK (octet_length(query_grant_hmac) = 32 AND (operation <> 'QUERY' OR query_grant_hmac IS NOT NULL))
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_notify_attempt_tenant_dispatch ON notify_attempt (tenant_id, dispatch_id, created_at, sequence);
CREATE INDEX idx_notify_attempt_tenant_send ON notify_attempt (tenant_id, send_attempt_id, send_attempt_at) WHERE send_attempt_id IS NOT NULL;
CREATE INDEX idx_notify_attempt_tenant_job ON notify_attempt (tenant_id, job_id, generation);

COMMENT ON TABLE notify_attempt IS '一次物理操作，唯一授权事务生成，取用或截止后销毁发送凭据';
COMMENT ON COLUMN notify_attempt.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_attempt.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_attempt.dispatch_id IS '投递标识';
COMMENT ON COLUMN notify_attempt.sequence IS '操作序号';
COMMENT ON COLUMN notify_attempt.operation IS '固定操作类别';
COMMENT ON COLUMN notify_attempt.job_id IS '工作标识';
COMMENT ON COLUMN notify_attempt.generation IS '获准代次';
COMMENT ON COLUMN notify_attempt.proof_hash IS '256位执行槽证明的摘要';
COMMENT ON COLUMN notify_attempt.credential_revision IS '许可所用凭据代次';
COMMENT ON COLUMN notify_attempt.circuit_hmac IS '端点及凭据代次的熔断键';
COMMENT ON COLUMN notify_attempt.query_grant_hmac IS '原物理发送绑定的渠道修订只读授权摘要';
COMMENT ON COLUMN notify_attempt.material_cipher IS '单次短时授权材料信封';
COMMENT ON COLUMN notify_attempt.key_version IS '短时材料信封版本';
COMMENT ON COLUMN notify_attempt.material_at IS '单次取用时刻';
COMMENT ON COLUMN notify_attempt.provider_ref_cipher IS '最少精确查询依据与独立验签密钥信封';
COMMENT ON COLUMN notify_attempt.provider_ref_key_version IS '最小查证信封版本';
COMMENT ON COLUMN notify_attempt.state IS '有限尝试结果';
COMMENT ON COLUMN notify_attempt.reason IS '有限原因';
COMMENT ON COLUMN notify_attempt.evidence_kind IS '已复核协议证据类别';
COMMENT ON COLUMN notify_attempt.armed_at IS '发放许可时刻';
COMMENT ON COLUMN notify_attempt.start_before IS '实际写出最晚时刻';
COMMENT ON COLUMN notify_attempt.started_at IS '实际写出时刻';
COMMENT ON COLUMN notify_attempt.finished_at IS '失联回收或结算时刻';
COMMENT ON COLUMN notify_attempt.observed_at IS '出口观测时刻';
COMMENT ON COLUMN notify_attempt.observe_until IS '封账截止';
COMMENT ON COLUMN notify_attempt.send_attempt_id IS '查询关联的原发送尝试';
COMMENT ON COLUMN notify_attempt.send_attempt_at IS '原发送尝试的月分区时刻';
COMMENT ON COLUMN notify_attempt.is_disputed IS '是否有冲突证据';
COMMENT ON COLUMN notify_attempt.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_attempt.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_attempt.created_by IS '创建主体';
COMMENT ON COLUMN notify_attempt.updated_by IS '修改主体';

ALTER TABLE notify_attempt ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_attempt FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_attempt_tenant ON notify_attempt
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_receipt_key (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    attempt_id                  uuid NOT NULL,
    evidence_digest             bytea NOT NULL,
    receipt_at                  timestamptz NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_receipt_key PRIMARY KEY (id),
    CONSTRAINT ck_notify_receipt_key_digest CHECK (octet_length(evidence_digest) = 32)
);

CREATE UNIQUE INDEX uk_notify_receipt_key_tenant_attempt_digest ON notify_receipt_key (tenant_id, attempt_id, evidence_digest);
CREATE INDEX idx_notify_receipt_key_tenant_receipt_at ON notify_receipt_key (tenant_id, receipt_at);

COMMENT ON TABLE notify_receipt_key IS '按原物理发送和证据摘要去重，主键与回证相同';
COMMENT ON COLUMN notify_receipt_key.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_receipt_key.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_receipt_key.attempt_id IS '关联物理发送或没有原发送的操作';
COMMENT ON COLUMN notify_receipt_key.evidence_digest IS '账号、流水、证据与厂商时间的租户摘要';
COMMENT ON COLUMN notify_receipt_key.receipt_at IS '回证分区时刻';
COMMENT ON COLUMN notify_receipt_key.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_receipt_key.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_receipt_key.created_by IS '创建主体';
COMMENT ON COLUMN notify_receipt_key.updated_by IS '修改主体';

ALTER TABLE notify_receipt_key ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_receipt_key FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_receipt_key_tenant ON notify_receipt_key
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_receipt (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    attempt_id                  uuid NOT NULL,
    attempt_at                  timestamptz NOT NULL,
    source_attempt_id           uuid NOT NULL,
    evidence_kind               text NOT NULL,
    evidence_digest             bytea NOT NULL,
    reported_at                 timestamptz,
    observed_at                 timestamptz NOT NULL,
    provider_status             text NOT NULL,
    is_disputed                 boolean NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_receipt PRIMARY KEY (id, created_at),
    CONSTRAINT ck_notify_receipt_digest CHECK (octet_length(evidence_digest) = 32)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_notify_receipt_tenant_attempt ON notify_receipt (tenant_id, attempt_id, created_at, id);
CREATE INDEX idx_notify_receipt_tenant_source ON notify_receipt (tenant_id, source_attempt_id);

COMMENT ON TABLE notify_receipt IS '只追加受限结果与证据摘要，禁止存储上游原始响应';
COMMENT ON COLUMN notify_receipt.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_receipt.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_receipt.attempt_id IS '原始尝试';
COMMENT ON COLUMN notify_receipt.attempt_at IS '原始尝试的分区时刻';
COMMENT ON COLUMN notify_receipt.source_attempt_id IS '实际提供观测的发送或查证尝试';
COMMENT ON COLUMN notify_receipt.evidence_kind IS '已核验证据类别';
COMMENT ON COLUMN notify_receipt.evidence_digest IS '逻辑证据摘要，排除重复拉取时间';
COMMENT ON COLUMN notify_receipt.reported_at IS '厂商原始回报时间';
COMMENT ON COLUMN notify_receipt.observed_at IS '出口观测时刻';
COMMENT ON COLUMN notify_receipt.provider_status IS '协议结果';
COMMENT ON COLUMN notify_receipt.is_disputed IS '是否与已有终局冲突';
COMMENT ON COLUMN notify_receipt.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_receipt.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_receipt.created_by IS '创建主体';
COMMENT ON COLUMN notify_receipt.updated_by IS '修改主体';

ALTER TABLE notify_receipt ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_receipt FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_receipt_tenant ON notify_receipt
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_budget (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    dimension                   text NOT NULL,
    subject_hmac                bytea NOT NULL,
    window_start                timestamptz NOT NULL,
    window_end                  timestamptz NOT NULL,
    units                       bigint NOT NULL,
    hits                        jsonb NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_budget PRIMARY KEY (id),
    CONSTRAINT ck_notify_budget_units CHECK (units >= 0 AND octet_length(subject_hmac) = 32)
);

CREATE UNIQUE INDEX uk_notify_budget_tenant_subject_window ON notify_budget (tenant_id, dimension, subject_hmac, window_start);
CREATE INDEX idx_notify_budget_tenant_end ON notify_budget (tenant_id, window_end);

COMMENT ON TABLE notify_budget IS '租户内分层额度，与派发许可同事务预扣，未知结果不退还';
COMMENT ON COLUMN notify_budget.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_budget.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_budget.dimension IS '限额类别';
COMMENT ON COLUMN notify_budget.subject_hmac IS '租户域内受限主体盲索引';
COMMENT ON COLUMN notify_budget.window_start IS '计费日UTC起点或滑动窗口固定键';
COMMENT ON COLUMN notify_budget.window_end IS '当前窗口最晚到期时刻';
COMMENT ON COLUMN notify_budget.units IS '已预扣日费用单位';
COMMENT ON COLUMN notify_budget.hits IS '滑动窗口内的有界命中时刻';
COMMENT ON COLUMN notify_budget.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_budget.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_budget.created_by IS '创建主体';
COMMENT ON COLUMN notify_budget.updated_by IS '修改主体';

ALTER TABLE notify_budget ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_budget FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_budget_tenant ON notify_budget
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_slot (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    attempt_id                  uuid NOT NULL,
    dimension                   text NOT NULL,
    subject_hmac                bytea NOT NULL,
    expires_at                  timestamptz NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_slot PRIMARY KEY (id),
    CONSTRAINT ck_notify_slot_dimension CHECK (dimension IN ('SEND','PROBE','QUERY'))
);

CREATE UNIQUE INDEX uk_notify_slot_tenant_attempt_dimension ON notify_slot (tenant_id, attempt_id, dimension);
CREATE INDEX idx_notify_slot_tenant_active ON notify_slot (tenant_id, dimension, expires_at) INCLUDE (subject_hmac);

COMMENT ON TABLE notify_slot IS '在途槽与尝试绑定，回报、失联或过期后释放';
COMMENT ON COLUMN notify_slot.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_slot.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_slot.attempt_id IS '唯一尝试标识';
COMMENT ON COLUMN notify_slot.dimension IS '发送、连接探测或查证';
COMMENT ON COLUMN notify_slot.subject_hmac IS '固定目标盲索引';
COMMENT ON COLUMN notify_slot.expires_at IS '槽位过期时刻';
COMMENT ON COLUMN notify_slot.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_slot.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_slot.created_by IS '创建主体';
COMMENT ON COLUMN notify_slot.updated_by IS '修改主体';

ALTER TABLE notify_slot ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_slot FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_slot_tenant ON notify_slot
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_circuit (
    id                          uuid NOT NULL,
    tenant_id                   uuid NOT NULL,
    subject_hmac                bytea NOT NULL,
    open_until                  timestamptz,
    holder                      uuid,
    blocked                     boolean NOT NULL,
    streak                      bigint NOT NULL,
    cooldown                    bigint NOT NULL,
    samples                     jsonb NOT NULL,
    created_at                  timestamptz NOT NULL,
    updated_at                  timestamptz NOT NULL,
    created_by                  text NOT NULL,
    updated_by                  text NOT NULL,
    CONSTRAINT pk_notify_circuit PRIMARY KEY (id),
    CONSTRAINT ck_notify_circuit_cooldown CHECK (cooldown BETWEEN 0 AND 600 AND streak >= 0)
);

CREATE UNIQUE INDEX uk_notify_circuit_tenant_subject ON notify_circuit (tenant_id, subject_hmac);
CREATE INDEX idx_notify_circuit_tenant_updated ON notify_circuit (tenant_id, updated_at);

COMMENT ON TABLE notify_circuit IS '按账号、渠道、固定端点、凭据代次及操作隔离的短期故障窗口';
COMMENT ON COLUMN notify_circuit.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN notify_circuit.tenant_id IS '所属租户';
COMMENT ON COLUMN notify_circuit.subject_hmac IS '端点和代次盲索引';
COMMENT ON COLUMN notify_circuit.open_until IS '不早于此时允许一次半开试探';
COMMENT ON COLUMN notify_circuit.holder IS '半开试探所绑定的尝试';
COMMENT ON COLUMN notify_circuit.blocked IS '当代配置必须修复后才能恢复';
COMMENT ON COLUMN notify_circuit.streak IS '连续传输或服务故障数';
COMMENT ON COLUMN notify_circuit.cooldown IS '递增冷却秒数';
COMMENT ON COLUMN notify_circuit.samples IS '最近一分钟内的有界成功和故障样本';
COMMENT ON COLUMN notify_circuit.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_circuit.updated_at IS '最近修改时间（UTC）';
COMMENT ON COLUMN notify_circuit.created_by IS '创建主体';
COMMENT ON COLUMN notify_circuit.updated_by IS '修改主体';

ALTER TABLE notify_circuit ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_circuit FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_circuit_tenant ON notify_circuit
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅本地和测试环境允许回退，生产只前滚。
DROP TABLE IF EXISTS notify_circuit;
DROP TABLE IF EXISTS notify_slot;
DROP TABLE IF EXISTS notify_budget;
DROP TABLE IF EXISTS notify_receipt;
DROP TABLE IF EXISTS notify_receipt_key;
DROP TABLE IF EXISTS notify_attempt;
DROP TABLE IF EXISTS notify_attempt_key;
DROP TABLE IF EXISTS notify_dispatch_due;
DROP TABLE IF EXISTS notify_dispatch_work;
DROP TABLE IF EXISTS notify_dispatch;
