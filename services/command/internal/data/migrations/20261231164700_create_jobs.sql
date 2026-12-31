-- +goose Up
CREATE TABLE job (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    display_name text NOT NULL CHECK (octet_length(display_name) BETWEEN 1 AND 256),
    type text NOT NULL,
    purpose text NOT NULL,
    product_id uuid,
    reference_id uuid,
    module text NOT NULL,
    operation_json text NOT NULL CHECK (octet_length(operation_json) <= 65536 AND operation_json IS JSON OBJECT),
    target_kind text NOT NULL CHECK (target_kind IN ('filter', 'group', 'product', 'device_ids', 'device_names', 'csv')),
    target_json jsonb NOT NULL CHECK (octet_length(target_json::text) <= 131072),
    target_upload_id uuid,
    target_sha256 bytea,
    selection text NOT NULL CHECK (selection IN ('snapshot', 'continuous')),
    authorizer_type text NOT NULL,
    authorizer_id uuid NOT NULL,
    access_key_ref uuid,
    app_revision bigint,
    required_permissions text[] NOT NULL CHECK (cardinality(required_permissions) BETWEEN 1 AND 4),
    scope_json jsonb NOT NULL,
    start_at timestamptz NOT NULL,
    end_at timestamptz,
    -- 周日到周六只有七个值。
    -- squawk-ignore prefer-bigint-over-smallint
    window_days smallint[] CHECK (window_days <@ ARRAY[0,1,2,3,4,5,6]::smallint[]),
    -- 当天的分钟数最多 1439。
    -- squawk-ignore prefer-bigint-over-int
    window_start_minute integer CHECK (window_start_minute BETWEEN 0 AND 1439),
    -- squawk-ignore prefer-bigint-over-int
    window_end_minute integer CHECK (window_end_minute BETWEEN 0 AND 1439),
    window_time_zone text NOT NULL,
    -- Jobs §3.3 的调度参数都受以下上限约束，最大为 604800 秒。
    -- squawk-ignore prefer-bigint-over-int
    rate_per_minute integer NOT NULL CHECK (rate_per_minute BETWEEN 1 AND 10000),
    -- squawk-ignore prefer-bigint-over-int
    max_in_flight integer NOT NULL CHECK (max_in_flight BETWEEN 1 AND 20000),
    -- squawk-ignore prefer-bigint-over-int
    max_in_flight_per_gateway integer NOT NULL CHECK (max_in_flight_per_gateway BETWEEN 1 AND 200),
    -- squawk-ignore prefer-bigint-over-int
    execution_timeout_seconds integer NOT NULL CHECK (execution_timeout_seconds BETWEEN 60 AND 604800),
    -- squawk-ignore prefer-bigint-over-int
    max_retries integer NOT NULL CHECK (max_retries BETWEEN 0 AND 5),
    -- squawk-ignore prefer-bigint-over-int
    failure_threshold_percent integer NOT NULL CHECK (failure_threshold_percent BETWEEN 1 AND 100),
    -- squawk-ignore prefer-bigint-over-int
    min_finished integer NOT NULL CHECK (min_finished BETWEEN 1 AND 10000),
    stages_json jsonb,
    state text NOT NULL,
    pause_reason text NOT NULL,
    error_reason text NOT NULL CHECK (octet_length(error_reason) <= 63),
    cancel_force boolean NOT NULL,
    revision bigint NOT NULL CHECK (revision > 0),
    -- 阶段和轮次沿用协议的 int32。
    -- squawk-ignore prefer-bigint-over-int
    stage_index integer NOT NULL CHECK (stage_index >= 0),
    stage_drained_at timestamptz,
    -- squawk-ignore prefer-bigint-over-int
    evaluation_round integer NOT NULL CHECK (evaluation_round > 0),
    rollout_tat timestamptz,
    resolve_cursor text,
    resolve_started_at timestamptz,
    resolved_at timestamptz,
    rescan_requested boolean NOT NULL,
    next_rescan_at timestamptz,
    next_reconcile_at timestamptz,
    excluded_count bigint NOT NULL CHECK (excluded_count >= 0),
    trip_evaluated_count bigint,
    trip_evaluated_failed_count bigint,
    trip_released_count bigint,
    trip_in_flight_count bigint,
    tripped_at timestamptz,
    next_run_at timestamptz,
    started_at timestamptz,
    finished_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    created_by text NOT NULL,
    updated_by text NOT NULL,
    CONSTRAINT pk_job PRIMARY KEY (id),
    -- 任务和所有执行都从同一 UUIDv7 取得分区时间，避免跨月重复展开。
    CONSTRAINT ck_job_created_at CHECK (substr(id::text, 15, 1) = '7' AND
        extract(epoch FROM created_at)*1000 = ('x'||left(replace(id::text,'-',''),12))::bit(48)::bigint),
    CONSTRAINT ck_job_type CHECK (type IN ('property_set','service_invoke','message','config_push','shadow_update','ota_upgrade')),
    CONSTRAINT ck_job_product CHECK (product_id IS NOT NULL OR
        (type IN ('message','shadow_update') AND target_kind NOT IN ('device_names','product','csv'))),
    CONSTRAINT ck_job_reference CHECK ((type IN ('config_push','ota_upgrade')) = (reference_id IS NOT NULL)),
    CONSTRAINT ck_job_module CHECK ((type = 'ota_upgrade') = (module <> '')),
    CONSTRAINT ck_job_purpose CHECK (purpose = 'deploy' OR (type = 'ota_upgrade' AND purpose = 'verify')),
    CONSTRAINT ck_job_csv CHECK ((target_kind = 'csv' AND target_upload_id IS NOT NULL AND target_sha256 IS NOT NULL
        AND octet_length(target_sha256) = 32) OR
        (target_kind <> 'csv' AND target_upload_id IS NULL AND target_sha256 IS NULL)),
    CONSTRAINT ck_job_selection CHECK (selection = 'snapshot' OR target_kind IN ('filter','group','product')),
    CONSTRAINT ck_job_authorizer CHECK (
        (authorizer_type = 'user' AND access_key_ref IS NULL AND app_revision IS NULL) OR
        (authorizer_type = 'app' AND access_key_ref IS NOT NULL AND app_revision IS NOT NULL)),
    CONSTRAINT ck_job_end CHECK ((end_at IS NULL AND selection = 'continuous') OR (end_at IS NOT NULL AND end_at > start_at)),
    CONSTRAINT ck_job_window CHECK (
        (window_start_minute IS NULL AND window_end_minute IS NULL AND window_time_zone = '' AND coalesce(cardinality(window_days),0) = 0)
        OR (window_start_minute IS NOT NULL AND window_end_minute IS NOT NULL AND
            window_start_minute <> window_end_minute AND window_time_zone <> '')),
    CONSTRAINT ck_job_stages CHECK (stages_json IS NULL OR
        (selection = 'snapshot' AND jsonb_typeof(stages_json) = 'array' AND jsonb_array_length(stages_json) <= 10)),
    CONSTRAINT ck_job_state CHECK (state IN ('scheduled','resolving','running','paused','canceling','completed','canceled','failed')),
    CONSTRAINT ck_job_pause CHECK ((state = 'paused') = (pause_reason <> '')),
    CONSTRAINT ck_job_finished CHECK ((state IN ('completed','canceled','failed')) = (finished_at IS NOT NULL)
        AND (finished_at IS NULL OR next_run_at IS NULL))
);

CREATE INDEX idx_job_next_run_at_id ON job (next_run_at, id) WHERE next_run_at IS NOT NULL;
CREATE INDEX idx_job_tenant_id_created_at_id ON job (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_job_tenant_id_open ON job (tenant_id, selection, id) WHERE finished_at IS NULL;
CREATE UNIQUE INDEX uk_job_continuous_ota ON job (tenant_id, product_id, module)
    WHERE type='ota_upgrade' AND selection='continuous' AND finished_at IS NULL;
CREATE UNIQUE INDEX uk_job_config_push_open ON job (tenant_id, product_id)
    WHERE type='config_push' AND finished_at IS NULL;
CREATE INDEX idx_job_finished_at_id ON job (finished_at, id) WHERE finished_at IS NOT NULL;

COMMENT ON TABLE job IS '批量任务，保存创建时的目标、授权与当前推进状态';
COMMENT ON COLUMN job.id IS '任务 UUIDv7，时间前缀定位执行分区';
COMMENT ON COLUMN job.tenant_id IS '所属租户';
COMMENT ON COLUMN job.display_name IS '任务显示名称，1～256 字节';
COMMENT ON COLUMN job.type IS '操作类型，属性设置、服务调用、作业、配置、影子或 OTA';
COMMENT ON COLUMN job.purpose IS '部署或升级包验证';
COMMENT ON COLUMN job.product_id IS '目标产品，空表示可跨产品';
COMMENT ON COLUMN job.reference_id IS '推送的配置或升级包标识，其他操作为空';
COMMENT ON COLUMN job.module IS '升级模块，非升级任务为空串';
COMMENT ON COLUMN job.operation_json IS '冻结的操作参数，原始 JSON 对象最多 65536 字节';
COMMENT ON COLUMN job.target_kind IS '按过滤条件、分组、产品、设备标识、设备名或 CSV 解析目标';
COMMENT ON COLUMN job.target_json IS '目标条件与创建时分组快照，最多 128 KiB';
COMMENT ON COLUMN job.target_upload_id IS '目标文件上传标识，非 CSV 目标为空';
COMMENT ON COLUMN job.target_sha256 IS '创建时确认的 32 字节文件摘要，非 CSV 目标为空';
COMMENT ON COLUMN job.selection IS '一次性或持续纳入设备';
COMMENT ON COLUMN job.authorizer_type IS '当前授权人类型';
COMMENT ON COLUMN job.authorizer_id IS '当前授权用户或应用';
COMMENT ON COLUMN job.access_key_ref IS '应用密钥标识，用户授权时为空';
COMMENT ON COLUMN job.app_revision IS '授权应用版本，用户授权时为空';
COMMENT ON COLUMN job.required_permissions IS '每批放行前复核的 1～4 个权限码';
COMMENT ON COLUMN job.scope_json IS '创建时的数据范围快照';
COMMENT ON COLUMN job.start_at IS '计划开始时间';
COMMENT ON COLUMN job.end_at IS '停止新增执行的时刻，空表示持续型任务不限时';
COMMENT ON COLUMN job.window_days IS '窗口起始日取 0～6，周日为 0，空表示每天';
COMMENT ON COLUMN job.window_start_minute IS '放行窗口起始分钟，0～1439，无窗口时为空';
COMMENT ON COLUMN job.window_end_minute IS '放行窗口结束分钟，0～1439，可跨午夜，无窗口时为空';
COMMENT ON COLUMN job.window_time_zone IS '放行窗口时区，无窗口时为空串';
COMMENT ON COLUMN job.rate_per_minute IS '每分钟放行上限 1～10000 台，含重试';
COMMENT ON COLUMN job.max_in_flight IS '任务在途上限 1～20000 台';
COMMENT ON COLUMN job.max_in_flight_per_gateway IS '单网关在途上限 1～200 台';
COMMENT ON COLUMN job.execution_timeout_seconds IS '单次尝试时限 60～604800 秒';
COMMENT ON COLUMN job.max_retries IS '首次尝试之外最多重试 0～5 次';
COMMENT ON COLUMN job.failure_threshold_percent IS '触发暂停的失败百分比，1～100';
COMMENT ON COLUMN job.min_finished IS '判断失败率的最小样本数，1～10000 台';
COMMENT ON COLUMN job.stages_json IS '分阶段累计目标与推进方式，最多 10 项，空表示不分阶段';
COMMENT ON COLUMN job.state IS '任务状态';
COMMENT ON COLUMN job.pause_reason IS '暂停原因，非暂停时为空串';
COMMENT ON COLUMN job.error_reason IS '操作或目标失效原因';
COMMENT ON COLUMN job.cancel_force IS '是否强制取消在途执行';
COMMENT ON COLUMN job.revision IS '任务行版本，供占用复核和事件排序';
COMMENT ON COLUMN job.stage_index IS '当前阶段，从 0 开始';
COMMENT ON COLUMN job.stage_drained_at IS '当前阶段观察起点，未开始观察时为空';
COMMENT ON COLUMN job.evaluation_round IS '失败率评估轮次，从 1 开始';
COMMENT ON COLUMN job.rollout_tat IS '维持放行速率的理论到达时间，未分配额度时为空';
COMMENT ON COLUMN job.resolve_cursor IS '上次提交后的展开游标，空表示无续页位置';
COMMENT ON COLUMN job.resolve_started_at IS '当前展开开始时间，尚未开始时为空';
COMMENT ON COLUMN job.resolved_at IS '展开完成时间，尚未完成时为空';
COMMENT ON COLUMN job.rescan_requested IS '是否需要重扫目标';
COMMENT ON COLUMN job.next_rescan_at IS '下次重扫时间，无重扫安排时为空';
COMMENT ON COLUMN job.next_reconcile_at IS '下次对账时间，无对账安排时为空';
COMMENT ON COLUMN job.excluded_count IS '展开时剔除的目标数';
COMMENT ON COLUMN job.trip_evaluated_count IS '最近熔断时已评估设备数，未熔断过为空';
COMMENT ON COLUMN job.trip_evaluated_failed_count IS '最近熔断时失败设备数，未熔断过为空';
COMMENT ON COLUMN job.trip_released_count IS '最近熔断时已放行设备数，未熔断过为空';
COMMENT ON COLUMN job.trip_in_flight_count IS '最近熔断时在途设备数，未熔断过为空';
COMMENT ON COLUMN job.tripped_at IS '最近熔断时间，未熔断过为空';
COMMENT ON COLUMN job.next_run_at IS '下次处理时间，结束后为空';
COMMENT ON COLUMN job.started_at IS '首次展开时间，从未展开时为空';
COMMENT ON COLUMN job.finished_at IS '任务结束时间，也是保留期起点，未结束时为空';
COMMENT ON COLUMN job.created_at IS '任务 UUIDv7 中的创建时间，精度为毫秒';
COMMENT ON COLUMN job.updated_at IS '最近修改时间';
COMMENT ON COLUMN job.created_by IS '创建主体';
COMMENT ON COLUMN job.updated_by IS '最近修改主体';

ALTER TABLE job ENABLE ROW LEVEL SECURITY;
ALTER TABLE job FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_job_tenant ON job
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE job_execution (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    job_id uuid NOT NULL,
    job_created_at timestamptz NOT NULL,
    device_id uuid NOT NULL,
    product_id uuid NOT NULL,
    device_name text NOT NULL CHECK (octet_length(device_name) BETWEEN 1 AND 64),
    gateway_id uuid,
    state text NOT NULL,
    error_reason text NOT NULL CHECK (octet_length(error_reason) <= 63),
    -- 尝试次数至多 6，退避次数受单次尝试时间和退避间隔限制。
    -- squawk-ignore prefer-bigint-over-int
    attempt integer NOT NULL CHECK (attempt >= 0),
    -- squawk-ignore prefer-bigint-over-int
    release_tries integer NOT NULL CHECK (release_tries >= 0),
    -- squawk-ignore prefer-bigint-over-int
    deferred_count integer NOT NULL CHECK (deferred_count >= 0),
    last_result text CHECK (last_result IN ('succeeded','failed','timed_out','rejected','canceled')),
    -- 与任务的轮次和阶段类型一致。
    -- squawk-ignore prefer-bigint-over-int
    evaluation_round integer NOT NULL CHECK (evaluation_round >= 0),
    -- squawk-ignore prefer-bigint-over-int
    stage_index integer CHECK (stage_index >= 0),
    next_at timestamptz,
    deadline_at timestamptz,
    message_id uuid,
    delivery_unconfirmed boolean NOT NULL,
    conflict_job_id uuid,
    -- 进度最多 100。
    -- squawk-ignore prefer-bigint-over-int
    progress integer NOT NULL CHECK (progress BETWEEN 0 AND 100),
    status_details_json text CHECK (octet_length(status_details_json) <= 4096 AND status_details_json IS JSON OBJECT),
    notified_at timestamptz,
    device_started_at timestamptz,
    finished_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    created_by text NOT NULL,
    updated_by text NOT NULL,
    CONSTRAINT pk_job_execution PRIMARY KEY (id, job_created_at),
    CONSTRAINT ck_job_execution_job_created_at CHECK (substr(job_id::text,15,1) = '7' AND
        extract(epoch FROM job_created_at)*1000 = ('x'||left(replace(job_id::text,'-',''),12))::bit(48)::bigint),
    CONSTRAINT ck_job_execution_state CHECK (state IN ('waiting','ready','retrying','releasing','in_progress',
                                                      'succeeded','failed','timed_out','rejected','canceled')),
    CONSTRAINT ck_job_execution_next CHECK ((state IN ('ready','retrying','releasing','in_progress')) = (next_at IS NOT NULL)),
    CONSTRAINT ck_job_execution_finished CHECK (
        (state IN ('succeeded','failed','timed_out','rejected','canceled')) = (finished_at IS NOT NULL))
) PARTITION BY RANGE (job_created_at);
CREATE UNIQUE INDEX uk_job_execution_job_id_device_id ON job_execution (job_id, device_id, job_created_at);
CREATE INDEX idx_job_execution_job_id_state_next_at_id ON job_execution (job_id, state, next_at, id);
CREATE INDEX idx_job_execution_tenant_id_device_id_open ON job_execution (tenant_id, device_id)
    WHERE state IN ('waiting','ready','retrying','releasing','in_progress');

COMMENT ON TABLE job_execution IS '逐设备执行与当前尝试，每项任务每台设备至多一行';
COMMENT ON COLUMN job_execution.id IS '执行标识';
COMMENT ON COLUMN job_execution.tenant_id IS '所属租户';
COMMENT ON COLUMN job_execution.job_id IS '批量任务标识';
COMMENT ON COLUMN job_execution.job_created_at IS '任务创建时间，UTC 月分区键';
COMMENT ON COLUMN job_execution.device_id IS '目标设备标识';
COMMENT ON COLUMN job_execution.product_id IS '展开时所属产品';
COMMENT ON COLUMN job_execution.device_name IS '展开时的设备名，1～64 字节，供会话与 Topic 定位';
COMMENT ON COLUMN job_execution.gateway_id IS '最近放行时所在网关，直连为空';
COMMENT ON COLUMN job_execution.state IS '逐设备执行状态';
COMMENT ON COLUMN job_execution.error_reason IS '失败、推迟、取消或已是目标版本的原因';
COMMENT ON COLUMN job_execution.attempt IS '当前或最后一次尝试编号，0 表示未放行';
COMMENT ON COLUMN job_execution.release_tries IS '本次尝试未能写出的次数';
COMMENT ON COLUMN job_execution.deferred_count IS '本次尝试被 OTA 推迟的次数';
COMMENT ON COLUMN job_execution.last_result IS '最近一次已结束尝试的结果，尚无结算结果时为空';
COMMENT ON COLUMN job_execution.evaluation_round IS '最近计入失败率的轮次，0 表示尚未计入';
COMMENT ON COLUMN job_execution.stage_index IS '首次放行的阶段，空表示不占名额';
COMMENT ON COLUMN job_execution.next_at IS '放行、接管、超时或重新通知时间，等待上线或结束后为空';
COMMENT ON COLUMN job_execution.deadline_at IS '本次尝试的截止时间，尚无有效时限时为空';
COMMENT ON COLUMN job_execution.message_id IS '本次指令或通知的报文标识，尚未分配或等待下一次尝试时为空';
COMMENT ON COLUMN job_execution.delivery_unconfirmed IS '是否缺少写出回执';
COMMENT ON COLUMN job_execution.conflict_job_id IS '已占用设备模块的升级任务，无冲突时为空';
COMMENT ON COLUMN job_execution.progress IS '本次尝试的进度百分比，0～100';
COMMENT ON COLUMN job_execution.status_details_json IS '原始 JSON 对象最多 4096 字节，设备或 OTA 未提供时为空';
COMMENT ON COLUMN job_execution.notified_at IS '本次尝试最近写出时间，未确认写出时为空';
COMMENT ON COLUMN job_execution.device_started_at IS '本次尝试设备首次报告开始的时间，未报告时为空';
COMMENT ON COLUMN job_execution.finished_at IS '执行结束时间，未结束时为空';
COMMENT ON COLUMN job_execution.created_at IS '执行创建时间';
COMMENT ON COLUMN job_execution.updated_at IS '执行最近修改时间';
COMMENT ON COLUMN job_execution.created_by IS '创建主体';
COMMENT ON COLUMN job_execution.updated_by IS '最近修改主体';

ALTER TABLE job_execution ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_execution FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_job_execution_tenant ON job_execution
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- 合并事务按写入副本分片，只有所有分片的和必须非负。
CREATE TABLE job_progress (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    job_id uuid NOT NULL,
    -- 分片为 0～15，轮次沿用任务的 int32，累加值均为 bigint。
    -- squawk-ignore prefer-bigint-over-int
    shard integer NOT NULL CHECK (shard BETWEEN 0 AND 15),
    -- squawk-ignore prefer-bigint-over-int
    evaluation_round integer NOT NULL CHECK (evaluation_round > 0),
    waiting_count bigint NOT NULL,
    ready_count bigint NOT NULL,
    retrying_count bigint NOT NULL,
    releasing_count bigint NOT NULL,
    in_progress_count bigint NOT NULL,
    succeeded_count bigint NOT NULL,
    failed_count bigint NOT NULL,
    timed_out_count bigint NOT NULL,
    rejected_count bigint NOT NULL,
    canceled_count bigint NOT NULL,
    already_applied_count bigint NOT NULL,
    released_count bigint NOT NULL,
    evaluated_count bigint NOT NULL,
    evaluated_failed_count bigint NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    created_by text NOT NULL,
    updated_by text NOT NULL,
    CONSTRAINT pk_job_progress PRIMARY KEY (id)
) WITH (fillfactor = 50);
CREATE UNIQUE INDEX uk_job_progress_job_id_shard ON job_progress (job_id, shard);

COMMENT ON TABLE job_progress IS '任务计数分片，各分片允许负增量';
COMMENT ON COLUMN job_progress.id IS '分片记录标识';
COMMENT ON COLUMN job_progress.tenant_id IS '所属租户';
COMMENT ON COLUMN job_progress.job_id IS '批量任务标识';
COMMENT ON COLUMN job_progress.shard IS '按写入副本散列的分片号，0 至 15';
COMMENT ON COLUMN job_progress.evaluation_round IS '本分片最近评估轮次';
COMMENT ON COLUMN job_progress.waiting_count IS '等待上线数';
COMMENT ON COLUMN job_progress.ready_count IS '首次待放行数';
COMMENT ON COLUMN job_progress.retrying_count IS '待重试数';
COMMENT ON COLUMN job_progress.releasing_count IS '已占用待发送数';
COMMENT ON COLUMN job_progress.in_progress_count IS '执行中数量';
COMMENT ON COLUMN job_progress.succeeded_count IS '成功数';
COMMENT ON COLUMN job_progress.failed_count IS '失败数';
COMMENT ON COLUMN job_progress.timed_out_count IS '超时数';
COMMENT ON COLUMN job_progress.rejected_count IS '拒绝数';
COMMENT ON COLUMN job_progress.canceled_count IS '取消数';
COMMENT ON COLUMN job_progress.already_applied_count IS '成功中已是目标版本数';
COMMENT ON COLUMN job_progress.released_count IS '已占用阶段名额的设备数';
COMMENT ON COLUMN job_progress.evaluated_count IS '本轮计入失败率的设备数';
COMMENT ON COLUMN job_progress.evaluated_failed_count IS '本轮失败、超时或拒绝数';
COMMENT ON COLUMN job_progress.created_at IS '分片创建时间';
COMMENT ON COLUMN job_progress.updated_at IS '最近累加时间';
COMMENT ON COLUMN job_progress.created_by IS '创建主体';
COMMENT ON COLUMN job_progress.updated_by IS '最近修改主体';

ALTER TABLE job_progress ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_progress FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_job_progress_tenant ON job_progress
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE job_target_upload (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    object_key text NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 512),
    size_bytes bigint NOT NULL CHECK (size_bytes BETWEEN 1 AND 33554432),
    expire_at timestamptz NOT NULL,
    job_id uuid,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    created_by text NOT NULL,
    updated_by text NOT NULL,
    CONSTRAINT pk_job_target_upload PRIMARY KEY (id)
);
CREATE INDEX idx_job_target_upload_expire_at_id ON job_target_upload (expire_at, id);
CREATE INDEX idx_job_target_upload_tenant_id_unused ON job_target_upload (tenant_id, id) WHERE job_id IS NULL;

COMMENT ON TABLE job_target_upload IS '批量任务 CSV 目标文件上传记录';
COMMENT ON COLUMN job_target_upload.id IS '上传标识';
COMMENT ON COLUMN job_target_upload.tenant_id IS '所属租户';
COMMENT ON COLUMN job_target_upload.object_key IS 'CSV 文件对象键，1～512 字节';
COMMENT ON COLUMN job_target_upload.size_bytes IS '文件大小，1 字节至 32 MiB';
COMMENT ON COLUMN job_target_upload.expire_at IS '上传记录清理时间';
COMMENT ON COLUMN job_target_upload.job_id IS '使用本文件的任务标识，空表示尚未使用';
COMMENT ON COLUMN job_target_upload.created_at IS '上传记录创建时间';
COMMENT ON COLUMN job_target_upload.updated_at IS '最近修改时间';
COMMENT ON COLUMN job_target_upload.created_by IS '创建主体';
COMMENT ON COLUMN job_target_upload.updated_by IS '最近修改主体';

ALTER TABLE job_target_upload ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_target_upload FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_job_target_upload_tenant ON job_target_upload
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

ALTER TABLE command ADD COLUMN job_id uuid;
COMMENT ON COLUMN command.job_id IS '来源批量任务标识，单设备指令为空';

-- +goose Down
-- 仅限本地与测试环境。
ALTER TABLE command DROP COLUMN job_id;
DROP TABLE job_target_upload;
DROP TABLE job_progress;
DROP TABLE job_execution;
DROP TABLE job;
