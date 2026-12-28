-- +goose Up
CREATE TABLE alarm_request (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    method                   text NOT NULL,
    request_id               uuid NOT NULL,
    digest                   bytea NOT NULL,
    response                 bytea,
    sensitive                boolean NOT NULL,
    expires_at               timestamptz NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_request PRIMARY KEY (id),
    CONSTRAINT ck_alarm_request_digest CHECK (octet_length(digest) = 32)
);

CREATE UNIQUE INDEX uk_alarm_request_method ON alarm_request (tenant_id, method, request_id);
CREATE INDEX idx_alarm_request_expiry ON alarm_request (tenant_id, expires_at);

COMMENT ON TABLE alarm_request IS '服务请求级二十四小时幂等快照（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_request.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_request.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_request.method IS '完整方法';
COMMENT ON COLUMN alarm_request.request_id IS '请求标识';
COMMENT ON COLUMN alarm_request.digest IS '原始请求摘要';
COMMENT ON COLUMN alarm_request.response IS '不可变响应，敏感方法不保存';
COMMENT ON COLUMN alarm_request.sensitive IS '只保留不可回放标记';
COMMENT ON COLUMN alarm_request.expires_at IS '幂等到期时间';
COMMENT ON COLUMN alarm_request.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_request.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_request.created_by IS '创建主体';
COMMENT ON COLUMN alarm_request.updated_by IS '最后修改主体';

ALTER TABLE alarm_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_request_tenant ON alarm_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_usage (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    kind                     text NOT NULL,
    used                     bigint NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_usage PRIMARY KEY (id),
    CONSTRAINT ck_alarm_usage_nonnegative CHECK (used >= 0)
);

CREATE UNIQUE INDEX uk_alarm_usage_kind ON alarm_usage (tenant_id, kind);

COMMENT ON TABLE alarm_usage IS '租户对象、暂存、当日及并发任务配额（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_usage.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_usage.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_usage.kind IS '额度类别及时间段';
COMMENT ON COLUMN alarm_usage.used IS '已占用额度';
COMMENT ON COLUMN alarm_usage.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_usage.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_usage.created_by IS '创建主体';
COMMENT ON COLUMN alarm_usage.updated_by IS '最后修改主体';

ALTER TABLE alarm_usage ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_usage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_usage_tenant ON alarm_usage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_work (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    kind                     text NOT NULL,
    target_id                uuid NOT NULL,
    version                  bigint NOT NULL,
    generation               bigint NOT NULL,
    attempt                  bigint NOT NULL,
    cursor_id                uuid,
    due_at                   timestamptz,
    lease_until              timestamptz,
    last_reason              text NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_work PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_work_kind ON alarm_work (tenant_id, kind, target_id, version);
CREATE INDEX idx_alarm_work_ready ON alarm_work (due_at, tenant_id, id) WHERE due_at IS NOT NULL;
CREATE INDEX idx_alarm_work_tenant ON alarm_work (tenant_id, due_at, id) WHERE due_at IS NOT NULL;
CREATE INDEX idx_alarm_work_cleanup ON alarm_work (tenant_id, updated_at) WHERE due_at IS NULL;

COMMENT ON TABLE alarm_work IS '可抢占并以领取代隔离的后台任务（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_work.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_work.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_work.kind IS '业务类型';
COMMENT ON COLUMN alarm_work.target_id IS '业务主键';
COMMENT ON COLUMN alarm_work.version IS '业务代次';
COMMENT ON COLUMN alarm_work.generation IS '领取代次';
COMMENT ON COLUMN alarm_work.attempt IS '连续失败次数';
COMMENT ON COLUMN alarm_work.cursor_id IS '中断后继续的键集游标';
COMMENT ON COLUMN alarm_work.due_at IS '下次尝试';
COMMENT ON COLUMN alarm_work.lease_until IS '领取有效期';
COMMENT ON COLUMN alarm_work.last_reason IS '最近脱敏故障分类';
COMMENT ON COLUMN alarm_work.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_work.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_work.created_by IS '创建主体';
COMMENT ON COLUMN alarm_work.updated_by IS '最后修改主体';

ALTER TABLE alarm_work ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_work FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_work_tenant ON alarm_work
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_inspection (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    run_day                  bigint NOT NULL,
    position_no              bigint NOT NULL DEFAULT 0,
    cursor_id                uuid,
    pages                    bigint NOT NULL DEFAULT 0,
    generation               bigint NOT NULL DEFAULT 0,
    lease_until              timestamptz,
    gap_from                 bigint,
    scanned                  bigint NOT NULL,
    violations               bigint NOT NULL,
    reason                   text NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_inspection PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_inspection_day ON alarm_inspection (tenant_id, run_day);

COMMENT ON TABLE alarm_inspection IS '每日孤儿巡检租户级结果（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_inspection.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_inspection.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_inspection.run_day IS '巡检计划日期';
COMMENT ON COLUMN alarm_inspection.position_no IS '已检查的关系种类数';
COMMENT ON COLUMN alarm_inspection.cursor_id IS '上一页最后一项，平台进度使用租户标识';
COMMENT ON COLUMN alarm_inspection.pages IS '已提交的检查页数';
COMMENT ON COLUMN alarm_inspection.generation IS '领取代次';
COMMENT ON COLUMN alarm_inspection.lease_until IS '当前领取截止时刻';
COMMENT ON COLUMN alarm_inspection.gap_from IS '上次已完成的计划日';
COMMENT ON COLUMN alarm_inspection.scanned IS '已检查的引用数量';
COMMENT ON COLUMN alarm_inspection.violations IS '需人工核实的异常数量';
COMMENT ON COLUMN alarm_inspection.reason IS '受限诊断';
COMMENT ON COLUMN alarm_inspection.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_inspection.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_inspection.created_by IS '创建主体';
COMMENT ON COLUMN alarm_inspection.updated_by IS '最后修改主体';

ALTER TABLE alarm_inspection ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_inspection FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_inspection_tenant ON alarm_inspection
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_replay (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    original_mid             uuid NOT NULL,
    original_subject         text NOT NULL,
    headers                  jsonb NOT NULL,
    body                     bytea NOT NULL,
    digest                   bytea NOT NULL,
    reference_id             uuid NOT NULL,
    approval_id              uuid NOT NULL,
    approval                 jsonb NOT NULL,
    pub_seq                  bigint,
    published_at             timestamptz,
    replay_no                bigint NOT NULL,
    state                    text NOT NULL,
    next_attempt_at          timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_replay PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_replay_attempt ON alarm_replay (tenant_id, original_mid, replay_no);
CREATE UNIQUE INDEX uk_alarm_replay_approval ON alarm_replay (tenant_id, approval_id);
CREATE UNIQUE INDEX uk_alarm_replay_pending ON alarm_replay (tenant_id, original_mid) WHERE state = 'PENDING';
CREATE INDEX idx_alarm_replay_retry ON alarm_replay (tenant_id, next_attempt_at) WHERE next_attempt_at IS NOT NULL;

COMMENT ON TABLE alarm_replay IS '经批准的死信补偿证据及对账结果（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_replay.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_replay.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_replay.original_mid IS '原始消息';
COMMENT ON COLUMN alarm_replay.original_subject IS '原始主题';
COMMENT ON COLUMN alarm_replay.headers IS '经校验的业务消息头';
COMMENT ON COLUMN alarm_replay.body IS '原始消息内容';
COMMENT ON COLUMN alarm_replay.digest IS '原始摘要';
COMMENT ON COLUMN alarm_replay.reference_id IS '业务引用';
COMMENT ON COLUMN alarm_replay.approval_id IS '不可重复使用的双人审批标识';
COMMENT ON COLUMN alarm_replay.pub_seq IS '补偿首次可靠获知的流内发布序号';
COMMENT ON COLUMN alarm_replay.published_at IS '补偿发布确认时间';
COMMENT ON COLUMN alarm_replay.approval IS '批准依据';
COMMENT ON COLUMN alarm_replay.replay_no IS '补偿批次';
COMMENT ON COLUMN alarm_replay.state IS '当前处置状态';
COMMENT ON COLUMN alarm_replay.next_attempt_at IS '下次核对时间';
COMMENT ON COLUMN alarm_replay.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_replay.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_replay.created_by IS '创建主体';
COMMENT ON COLUMN alarm_replay.updated_by IS '最后修改主体';

ALTER TABLE alarm_replay ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_replay FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_replay_tenant ON alarm_replay
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_export_spec (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    task_id                  uuid NOT NULL,
    digest                   bytea NOT NULL,
    spec                     jsonb NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_export_spec PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_export_spec_task ON alarm_export_spec (tenant_id, task_id);

COMMENT ON TABLE alarm_export_spec IS '导出任务的不可变查询快照（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_export_spec.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_export_spec.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_export_spec.task_id IS '任务';
COMMENT ON COLUMN alarm_export_spec.digest IS '查询和授权的规范摘要';
COMMENT ON COLUMN alarm_export_spec.spec IS '时间、过滤、范围及授权';
COMMENT ON COLUMN alarm_export_spec.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_export_spec.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_export_spec.created_by IS '创建主体';
COMMENT ON COLUMN alarm_export_spec.updated_by IS '最后修改主体';

ALTER TABLE alarm_export_spec ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_export_spec FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_export_spec_tenant ON alarm_export_spec
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_export_row (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    task_id                  uuid NOT NULL,
    part_no                  bigint NOT NULL,
    row_no                   bigint NOT NULL,
    record_id                uuid,
    record_created_at        timestamptz,
    body                     bytea NOT NULL,
    digest                   bytea NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_export_row PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_export_row_part ON alarm_export_row (tenant_id, task_id, part_no, row_no);
CREATE UNIQUE INDEX uk_alarm_export_row_record ON alarm_export_row (tenant_id, task_id, record_created_at, record_id) WHERE record_id IS NOT NULL;
CREATE INDEX idx_alarm_export_row_partition ON alarm_export_row (record_created_at) WHERE record_created_at IS NOT NULL;

COMMENT ON TABLE alarm_export_row IS '已冻结的 CSV 分片输入，取消后按任务清理（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_export_row.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_export_row.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_export_row.task_id IS '任务';
COMMENT ON COLUMN alarm_export_row.part_no IS '上传分片号';
COMMENT ON COLUMN alarm_export_row.row_no IS '片内行号';
COMMENT ON COLUMN alarm_export_row.record_id IS '关联流水';
COMMENT ON COLUMN alarm_export_row.record_created_at IS '关联流水的分区键';
COMMENT ON COLUMN alarm_export_row.body IS '固化的可重放 CSV 内容';
COMMENT ON COLUMN alarm_export_row.digest IS '行内容摘要';
COMMENT ON COLUMN alarm_export_row.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_export_row.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_export_row.created_by IS '创建主体';
COMMENT ON COLUMN alarm_export_row.updated_by IS '最后修改主体';

ALTER TABLE alarm_export_row ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_export_row FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_export_row_tenant ON alarm_export_row
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅本地与测试环境回退。生产环境只前滚。
DROP TABLE IF EXISTS alarm_export_row;
DROP TABLE IF EXISTS alarm_export_spec;
DROP TABLE IF EXISTS alarm_replay;
DROP TABLE IF EXISTS alarm_inspection;
DROP TABLE IF EXISTS alarm_work;
DROP TABLE IF EXISTS alarm_usage;
DROP TABLE IF EXISTS alarm_request;
