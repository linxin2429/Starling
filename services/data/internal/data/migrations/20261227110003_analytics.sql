-- +goose Up
ALTER TABLE data_tenant_usage
    ADD COLUMN active_export_count bigint NOT NULL DEFAULT 0 CHECK(active_export_count>=0),
    ADD COLUMN export_count bigint NOT NULL DEFAULT 0 CHECK(export_count>=0),
    ADD COLUMN export_period date,
    ADD COLUMN active_policies bigint NOT NULL DEFAULT 0 CHECK(active_policies>=0),
    ADD COLUMN reserved_series bigint NOT NULL DEFAULT 0 CHECK(reserved_series>=0);
COMMENT ON COLUMN data_tenant_usage.active_export_count IS '未结束导出数，不含重放';
COMMENT ON COLUMN data_tenant_usage.export_count IS '配额日内已受理导出数';
COMMENT ON COLUMN data_tenant_usage.export_period IS '最近受理过导出的 UTC 日期，首次前为空';
COMMENT ON COLUMN data_tenant_usage.active_policies IS '已启用或启用中的产品策略数';
COMMENT ON COLUMN data_tenant_usage.reserved_series IS '所有活动策略累计预留的设备路径组合数';

CREATE TABLE data_request (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    method text NOT NULL,
    request_id uuid NOT NULL,
    principal text NOT NULL,
    params_digest bytea NOT NULL,
    result_type text NOT NULL DEFAULT 'pending',
    response bytea,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_request PRIMARY KEY (id),
    CONSTRAINT ck_data_request_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_data_request_params CHECK (octet_length(params_digest)=32 AND char_length(principal) BETWEEN 1 AND 64),
    CONSTRAINT ck_data_request_method CHECK (method IN ('create_policy','update_policy','create_export','cancel_export','sign_export') AND substring(request_id::text,15,1)='4' AND substring(request_id::text,20,1) IN ('8','9','a','b')),
    CONSTRAINT ck_data_request_result CHECK (result_type IN ('pending','response','issued') AND (result_type='response')=(response IS NOT NULL) AND octet_length(response)<=65536)
);
CREATE UNIQUE INDEX uk_data_request_request ON data_request (tenant_id,method,request_id);
CREATE INDEX idx_data_request_expiry ON data_request (tenant_id,expires_at,id);
COMMENT ON TABLE data_request IS '数据服务带请求号写操作的安全结果登记，不含签名下载地址';
COMMENT ON COLUMN data_request.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN data_request.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN data_request.method IS '写入 RPC 的稳定短名';
COMMENT ON COLUMN data_request.request_id IS '客户端 UUIDv4';
COMMENT ON COLUMN data_request.principal IS '主体类型和内部 ID';
COMMENT ON COLUMN data_request.params_digest IS '规范请求 SHA-256 摘要';
COMMENT ON COLUMN data_request.result_type IS '占位、安全响应或已签发不可回放';
COMMENT ON COLUMN data_request.response IS '不含明文凭据的安全响应，不可回放时为空';
COMMENT ON COLUMN data_request.expires_at IS '允许回收时刻';
COMMENT ON COLUMN data_request.created_at IS '创建时刻';
COMMENT ON COLUMN data_request.updated_at IS '最后变更时刻';
COMMENT ON COLUMN data_request.created_by IS '创建主体';
COMMENT ON COLUMN data_request.updated_by IS '最后变更主体';
ALTER TABLE data_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_request_tenant ON data_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE data_export_spec (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    task_id uuid NOT NULL,
    version bigint NOT NULL,
    selection jsonb NOT NULL,
    permission jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_export_spec PRIMARY KEY (id),
    CONSTRAINT ck_data_export_spec_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_data_export_spec_version CHECK (version>0),
    CONSTRAINT ck_data_export_spec_selection CHECK (jsonb_typeof(selection)='object' AND octet_length(selection::text)<=32768),
    CONSTRAINT ck_data_export_spec_permission CHECK (jsonb_typeof(permission)='object' AND octet_length(permission::text)<=32768)
);
CREATE UNIQUE INDEX uk_data_export_spec_task ON data_export_spec (tenant_id,task_id);
CREATE INDEX idx_data_export_spec_expiry ON data_export_spec (tenant_id,created_at,id);
COMMENT ON TABLE data_export_spec IS '固定导出范围、查询条件和后台授权，不存用户令牌、采样值或下载凭据';
COMMENT ON COLUMN data_export_spec.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN data_export_spec.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN data_export_spec.task_id IS '导出任务 ID';
COMMENT ON COLUMN data_export_spec.version IS '不可变输入格式版本';
COMMENT ON COLUMN data_export_spec.selection IS '完整设备、模型映射和覆盖证明的摘要、查询及格式';
COMMENT ON COLUMN data_export_spec.permission IS '主体、原始代次与授权范围';
COMMENT ON COLUMN data_export_spec.created_at IS '创建时刻';
COMMENT ON COLUMN data_export_spec.updated_at IS '最后变更时刻';
COMMENT ON COLUMN data_export_spec.created_by IS '创建主体';
COMMENT ON COLUMN data_export_spec.updated_by IS '最后变更主体';
ALTER TABLE data_export_spec ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_export_spec FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_export_spec_tenant ON data_export_spec
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rollup_schedule (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    state text NOT NULL,
    minute bigint NOT NULL,
    revision bigint NOT NULL DEFAULT 0,
    desired_enabled boolean NOT NULL DEFAULT false,
    request_id uuid NOT NULL,
    start_time timestamptz NOT NULL,
    settled_seq bigint NOT NULL DEFAULT 0,
    wake_seq bigint NOT NULL DEFAULT 0,
    pending_from timestamptz,
    pending_until timestamptz,
    scan_until timestamptz,
    scan_cursor uuid,
    reconcile_at timestamptz NOT NULL,
    next_attempt_at timestamptz NOT NULL,
    attempts bigint NOT NULL DEFAULT 0,
    lease_version bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rollup_schedule PRIMARY KEY (id),
    CONSTRAINT ck_rollup_schedule_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_rollup_schedule_state CHECK (state IN ('registering','active','disabling','disabled','frozen')),
    CONSTRAINT ck_rollup_schedule_minute CHECK (minute BETWEEN 5 AND 54),
    CONSTRAINT ck_rollup_schedule_counters CHECK (revision>=0 AND settled_seq>=0 AND wake_seq>=0 AND attempts>=0 AND lease_version>=0),
    CONSTRAINT ck_rollup_schedule_pending CHECK ((pending_from IS NULL)=(pending_until IS NULL) AND pending_until>=pending_from)
);
CREATE UNIQUE INDEX uk_rollup_schedule_tenant ON rollup_schedule (tenant_id);
CREATE INDEX idx_rollup_schedule_due ON rollup_schedule (next_attempt_at,tenant_id,id);
COMMENT ON TABLE rollup_schedule IS '每个租户唯一的 UTC 小时调度及已核对连续前缀';
COMMENT ON COLUMN rollup_schedule.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rollup_schedule.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rollup_schedule.state IS '本地计划状态';
COMMENT ON COLUMN rollup_schedule.minute IS '由租户 UUID 固定的分钟';
COMMENT ON COLUMN rollup_schedule.revision IS '计划修订水位，未启用时为零';
COMMENT ON COLUMN rollup_schedule.desired_enabled IS '本地执行开关';
COMMENT ON COLUMN rollup_schedule.request_id IS '本次远端变更幂等 UUIDv4';
COMMENT ON COLUMN rollup_schedule.start_time IS '本次启用的持久 UTC 原点';
COMMENT ON COLUMN rollup_schedule.settled_seq IS '已核对到的连续序号';
COMMENT ON COLUMN rollup_schedule.wake_seq IS '最近已登记的提示序号，仅用于唤醒';
COMMENT ON COLUMN rollup_schedule.pending_from IS '最早未展开的计划点，空表示无待处理';
COMMENT ON COLUMN rollup_schedule.pending_until IS '最近未展开的计划点，空表示无待处理';
COMMENT ON COLUMN rollup_schedule.scan_until IS '当前策略扫描轮次的计划点上界';
COMMENT ON COLUMN rollup_schedule.scan_cursor IS '当前上界下已处理的最后策略，起始为空';
COMMENT ON COLUMN rollup_schedule.reconcile_at IS '下次与调度器核对的时刻';
COMMENT ON COLUMN rollup_schedule.next_attempt_at IS '下次调度或维护尝试的时刻';
COMMENT ON COLUMN rollup_schedule.attempts IS '连续失败次数';
COMMENT ON COLUMN rollup_schedule.lease_version IS '当前领取代次';
COMMENT ON COLUMN rollup_schedule.lease_until IS '租约截止时刻，未领取时为空';
COMMENT ON COLUMN rollup_schedule.created_at IS '创建时刻';
COMMENT ON COLUMN rollup_schedule.updated_at IS '最后变更时刻';
COMMENT ON COLUMN rollup_schedule.created_by IS '创建主体';
COMMENT ON COLUMN rollup_schedule.updated_by IS '最后变更主体';
ALTER TABLE rollup_schedule ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollup_schedule FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rollup_schedule_tenant ON rollup_schedule
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rollup_occurrence (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    schedule_id uuid NOT NULL,
    seq bigint NOT NULL,
    cron_revision bigint NOT NULL,
    fire_id uuid,
    fire_time timestamptz NOT NULL,
    missing_end bigint CHECK(missing_end>=seq),
    gap_end timestamptz,
    state text NOT NULL,
    settled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rollup_occurrence PRIMARY KEY (id),
    CONSTRAINT ck_rollup_occurrence_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_rollup_occurrence_state CHECK (state IN ('hint','published','gap') AND (state='gap')=(fire_id IS NULL) AND (state='gap')=(gap_end IS NOT NULL) AND (state='hint')=(settled_at IS NULL)),
    CONSTRAINT ck_rollup_occurrence_seq CHECK (seq>0 AND cron_revision>0)
);
CREATE UNIQUE INDEX uk_rollup_occurrence_seq ON rollup_occurrence (tenant_id,schedule_id,seq);
CREATE UNIQUE INDEX uk_rollup_occurrence_fire ON rollup_occurrence (tenant_id,fire_id) WHERE fire_id IS NOT NULL;
CREATE INDEX idx_rollup_occurrence_settled ON rollup_occurrence (tenant_id,settled_at,id);
COMMENT ON TABLE rollup_occurrence IS '调度到期提示和已定案发生凭证，缺口占一个序号';
COMMENT ON COLUMN rollup_occurrence.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rollup_occurrence.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rollup_occurrence.schedule_id IS '租户计划 ID';
COMMENT ON COLUMN rollup_occurrence.seq IS '计划内递增序号';
COMMENT ON COLUMN rollup_occurrence.cron_revision IS '发生对应的计划修订';
COMMENT ON COLUMN rollup_occurrence.fire_id IS '已发布或收到提示的发生 ID，缺口时为空';
COMMENT ON COLUMN rollup_occurrence.fire_time IS '计划点或缺口起点';
COMMENT ON COLUMN rollup_occurrence.missing_end IS '调度历史已截断时的缺失尾序号，否则为空';
COMMENT ON COLUMN rollup_occurrence.gap_end IS '缺口终点，非缺口为空';
COMMENT ON COLUMN rollup_occurrence.state IS '到期提示、已定案或缺口';
COMMENT ON COLUMN rollup_occurrence.settled_at IS '核对定案时刻，未核对时为空';
COMMENT ON COLUMN rollup_occurrence.created_at IS '创建时刻';
COMMENT ON COLUMN rollup_occurrence.updated_at IS '最后变更时刻';
COMMENT ON COLUMN rollup_occurrence.created_by IS '创建主体';
COMMENT ON COLUMN rollup_occurrence.updated_by IS '最后变更主体';
ALTER TABLE rollup_occurrence ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollup_occurrence FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rollup_occurrence_tenant ON rollup_occurrence
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rollup_policy (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    schedule_id uuid NOT NULL,
    product_id uuid NOT NULL,
    product_key text NOT NULL,
    paths jsonb NOT NULL,
    permission jsonb,
    enabled boolean NOT NULL,
    state text NOT NULL,
    revision bigint NOT NULL,
    activated_at timestamptz,
    hour_start timestamptz,
    day_start timestamptz,
    hour_through timestamptz,
    day_through timestamptz,
    count_token text NOT NULL DEFAULT '',
    device_count bigint NOT NULL DEFAULT 0,
    series_count bigint NOT NULL DEFAULT 0,
    gap_count bigint NOT NULL DEFAULT 0,
    last_publish_time timestamptz,
    error_reason text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rollup_policy PRIMARY KEY (id),
    CONSTRAINT ck_rollup_policy_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_rollup_policy_state CHECK (state IN ('disabled','enabling','active','suspended') AND (state='disabled')=NOT enabled),
    CONSTRAINT ck_rollup_policy_paths CHECK (jsonb_typeof(paths)='array' AND jsonb_array_length(paths) BETWEEN 1 AND 10 AND octet_length(paths::text)<=8192),
    CONSTRAINT ck_rollup_policy_permission CHECK ((permission IS NULL)=NOT enabled AND jsonb_typeof(permission)='object' AND octet_length(permission::text)<=8192),
    CONSTRAINT ck_rollup_policy_counters CHECK (revision>0 AND device_count>=0 AND series_count>=0 AND gap_count>=0 AND octet_length(count_token)<=8192)
);
CREATE UNIQUE INDEX uk_rollup_policy_product ON rollup_policy (tenant_id,product_id);
CREATE INDEX idx_rollup_policy_schedule ON rollup_policy (tenant_id,schedule_id,id);
CREATE INDEX idx_rollup_policy_state ON rollup_policy (tenant_id,state,id);
CREATE INDEX idx_rollup_policy_created ON rollup_policy (tenant_id,created_at,id);
COMMENT ON TABLE rollup_policy IS '每个租户、产品唯一的小时和日汇总策略，停用保留历史';
COMMENT ON COLUMN rollup_policy.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rollup_policy.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rollup_policy.schedule_id IS '本租户调度计划';
COMMENT ON COLUMN rollup_policy.product_id IS '固定产品 ID';
COMMENT ON COLUMN rollup_policy.product_key IS '产品目录核实的不可变设备筛选键';
COMMENT ON COLUMN rollup_policy.paths IS '规范数值属性路径，按字节排序';
COMMENT ON COLUMN rollup_policy.permission IS '本次启用的后台授权快照，停用后为空';
COMMENT ON COLUMN rollup_policy.enabled IS '期望启用状态';
COMMENT ON COLUMN rollup_policy.state IS '实际执行状态';
COMMENT ON COLUMN rollup_policy.revision IS '用户变更修订';
COMMENT ON COLUMN rollup_policy.activated_at IS '本次生效时刻，未生效或停用为空';
COMMENT ON COLUMN rollup_policy.hour_start IS '本次授权的完整小时起点，未生效为空';
COMMENT ON COLUMN rollup_policy.day_start IS '本次授权的完整 UTC 日起点，未生效为空';
COMMENT ON COLUMN rollup_policy.hour_through IS '已安排的连续小时窗口上界，未生效为空';
COMMENT ON COLUMN rollup_policy.day_through IS '已安排的连续日窗口上界，未生效为空';
COMMENT ON COLUMN rollup_policy.count_token IS '启用计数的下一设备页';
COMMENT ON COLUMN rollup_policy.device_count IS '启用时累计核实的设备数';
COMMENT ON COLUMN rollup_policy.series_count IS '已预留序列数';
COMMENT ON COLUMN rollup_policy.gap_count IS '仍待修复的已知缺口窗口数';
COMMENT ON COLUMN rollup_policy.last_publish_time IS '最近成功发布时间，首次前为空';
COMMENT ON COLUMN rollup_policy.error_reason IS '最近故障的脱敏原因';
COMMENT ON COLUMN rollup_policy.created_at IS '创建时刻';
COMMENT ON COLUMN rollup_policy.updated_at IS '最后变更时刻';
COMMENT ON COLUMN rollup_policy.created_by IS '创建主体';
COMMENT ON COLUMN rollup_policy.updated_by IS '最后变更主体';
ALTER TABLE rollup_policy ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollup_policy FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rollup_policy_tenant ON rollup_policy
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rollup_window (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    policy_id uuid NOT NULL,
    product_id uuid NOT NULL,
    granularity text NOT NULL,
    window_start timestamptz NOT NULL,
    paths jsonb NOT NULL,
    policy_revision bigint NOT NULL,
    coverage_revision bytea,
    target_fire_at timestamptz NOT NULL,
    repair_seq bigint NOT NULL DEFAULT 0,
    state text NOT NULL,
    generation_id uuid,
    computing_fire_at timestamptz,
    computing_repair_seq bigint,
    page_token text NOT NULL DEFAULT '',
    page_count bigint NOT NULL DEFAULT 0,
    expected_rows bigint NOT NULL DEFAULT 0,
    confirmed_rows bigint NOT NULL DEFAULT 0,
    roster_digest bytea,
    roster_size bigint NOT NULL DEFAULT 0,
    roster_pages bigint NOT NULL DEFAULT 0,
    published_generation_id uuid,
    published_revision bigint NOT NULL DEFAULT 0,
    published_fire_at timestamptz,
    published_repair_seq bigint,
    published_roster_digest bytea,
    published_roster_size bigint NOT NULL DEFAULT 0,
    published_roster_pages bigint NOT NULL DEFAULT 0,
    published_paths jsonb,
    compute_time timestamptz,
    error_reason text NOT NULL DEFAULT '',
    attempts bigint NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL,
    lease_version bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rollup_window PRIMARY KEY (id),
    CONSTRAINT ck_rollup_window_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_rollup_window_state CHECK (state IN ('pending','reading','sealed','published','gap','canceled') AND granularity IN ('hour','day')),
    CONSTRAINT ck_rollup_window_paths CHECK (octet_length(paths::text)<=8192 AND octet_length(published_paths::text)<=8192 AND octet_length(page_token)<=8192),
    CONSTRAINT ck_rollup_window_counts CHECK (attempts>=0 AND lease_version>=0 AND page_count>=0 AND confirmed_rows>=0 AND confirmed_rows<=expected_rows AND repair_seq>=0 AND policy_revision>0),
    CONSTRAINT ck_rollup_window_published CHECK ((published_generation_id IS NULL)=(published_revision=0) AND (published_generation_id IS NULL)=(published_roster_digest IS NULL) AND published_revision>=0),
    CONSTRAINT ck_rollup_window_roster CHECK (octet_length(published_roster_digest)=32 AND octet_length(roster_digest)=32 AND roster_size BETWEEN 0 AND 100000 AND published_roster_size BETWEEN 0 AND 100000)
);
CREATE UNIQUE INDEX uk_rollup_window_window ON rollup_window (tenant_id,policy_id,granularity,window_start);
CREATE INDEX idx_rollup_window_due ON rollup_window (tenant_id,state,next_attempt_at,id);
CREATE INDEX idx_rollup_window_repair ON rollup_window (tenant_id,window_start,id);
CREATE INDEX idx_rollup_window_roster ON rollup_window (tenant_id,policy_id,roster_digest) WHERE roster_digest IS NOT NULL;
CREATE INDEX idx_rollup_window_published ON rollup_window (tenant_id,policy_id,published_roster_digest) WHERE published_roster_digest IS NOT NULL;
COMMENT ON TABLE rollup_window IS '汇总窗口的待完成目标、唯一候选代和可读的最后发布指针';
COMMENT ON COLUMN rollup_window.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rollup_window.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rollup_window.policy_id IS '所属策略';
COMMENT ON COLUMN rollup_window.product_id IS '所属产品';
COMMENT ON COLUMN rollup_window.granularity IS 'UTC 小时或日';
COMMENT ON COLUMN rollup_window.window_start IS '闭开窗口起点';
COMMENT ON COLUMN rollup_window.paths IS '排定窗口时的路径';
COMMENT ON COLUMN rollup_window.policy_revision IS '排定窗口时的策略修订';
COMMENT ON COLUMN rollup_window.coverage_revision IS '本代开始时逐路径覆盖、模型和路由修订摘要，未开始为空';
COMMENT ON COLUMN rollup_window.target_fire_at IS '必须处理的最近计划点';
COMMENT ON COLUMN rollup_window.repair_seq IS '必须处理的最新事故序号';
COMMENT ON COLUMN rollup_window.state IS '待计算、分页中、已封页、已发布、缺口或作废';
COMMENT ON COLUMN rollup_window.generation_id IS '唯一进行中候选代 ID，无候选时为空';
COMMENT ON COLUMN rollup_window.computing_fire_at IS '候选代所计算的计划点';
COMMENT ON COLUMN rollup_window.computing_repair_seq IS '候选代所计算的修复号';
COMMENT ON COLUMN rollup_window.page_token IS '下一设备页的不透明游标';
COMMENT ON COLUMN rollup_window.page_count IS '已提交的设备页数';
COMMENT ON COLUMN rollup_window.expected_rows IS '已提交页面合计计划行数';
COMMENT ON COLUMN rollup_window.confirmed_rows IS '封页汇总确认的成功行数';
COMMENT ON COLUMN rollup_window.roster_digest IS '候选名册摘要，尚未核准时为空';
COMMENT ON COLUMN rollup_window.roster_size IS '候选名册设备数';
COMMENT ON COLUMN rollup_window.roster_pages IS '候选名册页数';
COMMENT ON COLUMN rollup_window.published_generation_id IS '最后一次成功的代次，首次发布前为空';
COMMENT ON COLUMN rollup_window.published_revision IS '仅成功换代时推进的窗口修订';
COMMENT ON COLUMN rollup_window.published_fire_at IS '已发布代次对应的计划点';
COMMENT ON COLUMN rollup_window.published_repair_seq IS '已发布代次对应的修复号';
COMMENT ON COLUMN rollup_window.published_roster_digest IS '已发布名册摘要，未发布为空';
COMMENT ON COLUMN rollup_window.published_roster_size IS '已发布代次的名册设备数';
COMMENT ON COLUMN rollup_window.published_roster_pages IS '已发布代次的名册页数';
COMMENT ON COLUMN rollup_window.published_paths IS '发布时核实的路径清单';
COMMENT ON COLUMN rollup_window.compute_time IS '最近一次成功发布时间，未发布时为空';
COMMENT ON COLUMN rollup_window.error_reason IS '最近一次失败的脱敏原因';
COMMENT ON COLUMN rollup_window.attempts IS '连续失败次数';
COMMENT ON COLUMN rollup_window.next_attempt_at IS '下次尝试时刻';
COMMENT ON COLUMN rollup_window.lease_version IS '当前领取代次';
COMMENT ON COLUMN rollup_window.lease_until IS '未完成领取的租约截止时刻';
COMMENT ON COLUMN rollup_window.created_at IS '创建时刻';
COMMENT ON COLUMN rollup_window.updated_at IS '最后变更时刻';
COMMENT ON COLUMN rollup_window.created_by IS '创建主体';
COMMENT ON COLUMN rollup_window.updated_by IS '最后变更主体';
ALTER TABLE rollup_window ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollup_window FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rollup_window_tenant ON rollup_window
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rollup_batch (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    window_id uuid NOT NULL,
    product_id uuid NOT NULL,
    generation_id uuid NOT NULL,
    page_no bigint NOT NULL,
    device_ids bytea NOT NULL,
    object_digest bytea NOT NULL,
    object_size bigint NOT NULL,
    expected_rows bigint NOT NULL,
    confirmed_rows bigint NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'pending',
    attempts bigint NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL,
    lease_version bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    closed_at timestamptz,
    cleaned_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rollup_batch PRIMARY KEY (id),
    CONSTRAINT ck_rollup_batch_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_rollup_batch_state CHECK (state IN ('pending','writing','done','failed','canceled')),
    CONSTRAINT ck_rollup_batch_digest CHECK (octet_length(object_digest)=32 AND object_size BETWEEN 1 AND 1048576),
    CONSTRAINT ck_rollup_batch_devices CHECK (octet_length(device_ids) BETWEEN 16 AND 1600 AND octet_length(device_ids)%16=0),
    CONSTRAINT ck_rollup_batch_counts CHECK (page_no>0 AND attempts>=0 AND lease_version>=0 AND expected_rows BETWEEN 1 AND 1000 AND confirmed_rows BETWEEN 0 AND expected_rows)
);
CREATE UNIQUE INDEX uk_rollup_batch_batch ON rollup_batch (tenant_id,window_id,generation_id,page_no);
CREATE INDEX idx_rollup_batch_due ON rollup_batch (tenant_id,state,next_attempt_at,id);
CREATE INDEX idx_rollup_batch_cleanup ON rollup_batch (tenant_id,closed_at,id) WHERE closed_at IS NOT NULL;
COMMENT ON TABLE rollup_batch IS '候选代的不可变对象摘要、设备页与写入确认，不含统计值';
COMMENT ON COLUMN rollup_batch.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rollup_batch.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rollup_batch.window_id IS '汇总窗口';
COMMENT ON COLUMN rollup_batch.product_id IS '所属产品';
COMMENT ON COLUMN rollup_batch.generation_id IS '候选代次';
COMMENT ON COLUMN rollup_batch.page_no IS '从一开始的连续批号';
COMMENT ON COLUMN rollup_batch.device_ids IS '本批排序后的设备 UUID 字节串';
COMMENT ON COLUMN rollup_batch.object_digest IS '由租户、代次和批次 ID 定位的对象摘要';
COMMENT ON COLUMN rollup_batch.object_size IS '对象原始字节数';
COMMENT ON COLUMN rollup_batch.expected_rows IS '必须完整确认的行数';
COMMENT ON COLUMN rollup_batch.confirmed_rows IS '成功确认的行数';
COMMENT ON COLUMN rollup_batch.state IS '待写、写入中、成功、损坏或已废弃';
COMMENT ON COLUMN rollup_batch.attempts IS '失败次数';
COMMENT ON COLUMN rollup_batch.next_attempt_at IS '下次领取时刻';
COMMENT ON COLUMN rollup_batch.lease_version IS '写入租约代次';
COMMENT ON COLUMN rollup_batch.lease_until IS '写入租约截止时刻，未领取为空';
COMMENT ON COLUMN rollup_batch.closed_at IS '整代结束时刻，未结束为空';
COMMENT ON COLUMN rollup_batch.cleaned_at IS '提交后回收对象的时刻，未清理为空';
COMMENT ON COLUMN rollup_batch.created_at IS '创建时刻';
COMMENT ON COLUMN rollup_batch.updated_at IS '最后变更时刻';
COMMENT ON COLUMN rollup_batch.created_by IS '创建主体';
COMMENT ON COLUMN rollup_batch.updated_by IS '最后变更主体';
ALTER TABLE rollup_batch ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollup_batch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rollup_batch_tenant ON rollup_batch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rollup_roster_page (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    policy_id uuid NOT NULL,
    roster_digest bytea NOT NULL,
    page_no bigint NOT NULL,
    first_device_id uuid NOT NULL,
    last_device_id uuid NOT NULL,
    body_size bigint NOT NULL,
    page_digest bytea NOT NULL,
    members bytea NOT NULL,
    unreferenced_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rollup_roster_page PRIMARY KEY (id),
    CONSTRAINT ck_rollup_roster_page_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_rollup_roster_page_digest CHECK (octet_length(roster_digest)=32 AND octet_length(page_digest)=32),
    CONSTRAINT ck_rollup_roster_page_page CHECK (page_no BETWEEN 1 AND 100 AND first_device_id<=last_device_id AND body_size BETWEEN 16 AND 16000 AND body_size%16=0 AND octet_length(members)=body_size)
);
CREATE UNIQUE INDEX uk_rollup_roster_page_page ON rollup_roster_page (tenant_id,policy_id,roster_digest,page_no);
CREATE INDEX idx_rollup_roster_page_first ON rollup_roster_page (tenant_id,policy_id,roster_digest,first_device_id) INCLUDE (page_no,last_device_id,body_size,page_digest);
COMMENT ON TABLE rollup_roster_page IS '已核实的有序设备名册，同策略下按摘要复用';
COMMENT ON COLUMN rollup_roster_page.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rollup_roster_page.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rollup_roster_page.policy_id IS '唯一策略';
COMMENT ON COLUMN rollup_roster_page.roster_digest IS '完整有序设备 UUID 串的 SHA-256';
COMMENT ON COLUMN rollup_roster_page.page_no IS '从一开始的连续页号';
COMMENT ON COLUMN rollup_roster_page.first_device_id IS '本页最小 ID';
COMMENT ON COLUMN rollup_roster_page.last_device_id IS '本页最大 ID';
COMMENT ON COLUMN rollup_roster_page.body_size IS '成员字节数';
COMMENT ON COLUMN rollup_roster_page.page_digest IS '本页摘要';
COMMENT ON COLUMN rollup_roster_page.members IS '排序去重的设备 UUID 串';
COMMENT ON COLUMN rollup_roster_page.created_at IS '创建时刻';
CREATE INDEX idx_rollup_roster_page_prune ON rollup_roster_page (tenant_id,unreferenced_at,id);
COMMENT ON COLUMN rollup_roster_page.unreferenced_at IS '首次确认无正在计算和已发布代引用的时间，复用时清除';
COMMENT ON COLUMN rollup_roster_page.updated_at IS '最后变更时刻';
COMMENT ON COLUMN rollup_roster_page.created_by IS '创建主体';
COMMENT ON COLUMN rollup_roster_page.updated_by IS '最后变更主体';
ALTER TABLE rollup_roster_page ENABLE ROW LEVEL SECURITY;
ALTER TABLE rollup_roster_page FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rollup_roster_page_tenant ON rollup_roster_page
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE data_orphan_check (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    plan_day date NOT NULL,
    tenant_cursor uuid,
    page_cursor jsonb,
    started_at timestamptz,
    finished_at timestamptz,
    platform_table bigint NOT NULL DEFAULT 0 CHECK(platform_table BETWEEN 0 AND 5),
    platform_cursor uuid,
    platform_started_at timestamptz,
    platform_day date,
    platform_findings bigint NOT NULL DEFAULT 0,
    findings bigint NOT NULL DEFAULT 0,
    gap_days bigint NOT NULL DEFAULT 0,
    lease_version bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_orphan_check PRIMARY KEY (id),
    CONSTRAINT ck_data_orphan_check_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_data_orphan_check_counts CHECK (lease_version>=0 AND findings>=0 AND platform_findings>=0 AND gap_days>=0),
    CONSTRAINT ck_data_orphan_check_cursor CHECK (octet_length(page_cursor::text)<=8192)
);
CREATE UNIQUE INDEX uk_data_orphan_check_day ON data_orphan_check (tenant_id,plan_day);
COMMENT ON TABLE data_orphan_check IS '平台租户的 UTC 按日巡检登记和跨页进度';
COMMENT ON COLUMN data_orphan_check.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN data_orphan_check.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN data_orphan_check.plan_day IS '计划的 UTC 日期';
COMMENT ON COLUMN data_orphan_check.tenant_cursor IS '最近核对完成的租户 ID，首轮为空';
COMMENT ON COLUMN data_orphan_check.page_cursor IS '当前租户内分批位置，未开始为空';
COMMENT ON COLUMN data_orphan_check.started_at IS '本日最近一次开始时刻，未开始为空';
COMMENT ON COLUMN data_orphan_check.finished_at IS '全部完成时刻，未完成为空';
COMMENT ON COLUMN data_orphan_check.platform_table IS 'writer 已完成巡检的平台表个数';
COMMENT ON COLUMN data_orphan_check.platform_cursor IS 'writer 当前平台表已处理到的行 ID，首批为空';
COMMENT ON COLUMN data_orphan_check.platform_started_at IS 'writer 开始本日巡检时刻，未开始时为空';
COMMENT ON COLUMN data_orphan_check.platform_day IS 'writer 完成平台表核对的计划日，未核对为空';
COMMENT ON COLUMN data_orphan_check.platform_findings IS 'writer 发现的问题数';
COMMENT ON COLUMN data_orphan_check.findings IS '租户核对发现的问题数';
COMMENT ON COLUMN data_orphan_check.gap_days IS '历史未巡检日期数';
COMMENT ON COLUMN data_orphan_check.lease_version IS '巡检租约代次';
COMMENT ON COLUMN data_orphan_check.lease_until IS '巡检租约截止时刻，未领取为空';
COMMENT ON COLUMN data_orphan_check.created_at IS '创建时刻';
COMMENT ON COLUMN data_orphan_check.updated_at IS '最后变更时刻';
COMMENT ON COLUMN data_orphan_check.created_by IS '创建主体';
COMMENT ON COLUMN data_orphan_check.updated_by IS '最后变更主体';
ALTER TABLE data_orphan_check ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_orphan_check FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_orphan_check_tenant ON data_orphan_check
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE data_prefix_checkpoint (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    cut_at timestamptz NOT NULL,
    batch_id uuid NOT NULL,
    device_count bigint NOT NULL DEFAULT 0,
    finished_at timestamptz,
    lease_version bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    next_fold_at timestamptz NOT NULL,
    history_after uuid,
    fold_after uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_prefix_checkpoint PRIMARY KEY (id),
    CONSTRAINT ck_data_prefix_checkpoint_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_data_prefix_checkpoint_counts CHECK (lease_version>=0 AND device_count>=0)
);
CREATE UNIQUE INDEX uk_data_prefix_checkpoint_tenant ON data_prefix_checkpoint (tenant_id);
COMMENT ON TABLE data_prefix_checkpoint IS '静止切换批次与滚动连接前缀维护水位，不含连接观察值';
COMMENT ON COLUMN data_prefix_checkpoint.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN data_prefix_checkpoint.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN data_prefix_checkpoint.source_epoch IS '可信写入流代';
COMMENT ON COLUMN data_prefix_checkpoint.cut_at IS '已核实的静止切点';
COMMENT ON COLUMN data_prefix_checkpoint.batch_id IS '本次基线切换批号';
COMMENT ON COLUMN data_prefix_checkpoint.device_count IS '已核实设备数';
COMMENT ON COLUMN data_prefix_checkpoint.finished_at IS '基线核实完成时刻，未完成为空';
COMMENT ON COLUMN data_prefix_checkpoint.lease_version IS '租约代次';
COMMENT ON COLUMN data_prefix_checkpoint.lease_until IS '当前租约截止时刻，未领取为空';
COMMENT ON COLUMN data_prefix_checkpoint.next_fold_at IS '下次提前折叠连接前缀的时刻';
COMMENT ON COLUMN data_prefix_checkpoint.history_after IS '历史发布窗口巡检已处理的最后一行，首轮为空';
COMMENT ON COLUMN data_prefix_checkpoint.fold_after IS '当前滚动轮次已处理设备，首批为空';
COMMENT ON COLUMN data_prefix_checkpoint.created_at IS '创建时刻';
COMMENT ON COLUMN data_prefix_checkpoint.updated_at IS '最后变更时刻';
COMMENT ON COLUMN data_prefix_checkpoint.created_by IS '创建主体';
COMMENT ON COLUMN data_prefix_checkpoint.updated_by IS '最后变更主体';
ALTER TABLE data_prefix_checkpoint ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_prefix_checkpoint FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_prefix_checkpoint_tenant ON data_prefix_checkpoint
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

ALTER TABLE status_prefix ADD COLUMN bootstrap_batch_id uuid;
COMMENT ON COLUMN status_prefix.bootstrap_batch_id IS '静止切换的基线批号，直接从创建边界计算时为空';

-- +goose Down
-- 仅供开发、测试环境回退。
ALTER TABLE status_prefix DROP COLUMN bootstrap_batch_id;
DROP TABLE IF EXISTS data_prefix_checkpoint;
DROP TABLE IF EXISTS data_orphan_check;
DROP TABLE IF EXISTS rollup_roster_page;
DROP TABLE IF EXISTS rollup_batch;
DROP TABLE IF EXISTS rollup_window;
DROP TABLE IF EXISTS rollup_policy;
DROP TABLE IF EXISTS rollup_occurrence;
DROP TABLE IF EXISTS rollup_schedule;
DROP TABLE IF EXISTS data_export_spec;
DROP TABLE IF EXISTS data_request;
ALTER TABLE data_tenant_usage DROP COLUMN active_export_count,DROP COLUMN export_count,
    DROP COLUMN export_period,DROP COLUMN active_policies,DROP COLUMN reserved_series;
