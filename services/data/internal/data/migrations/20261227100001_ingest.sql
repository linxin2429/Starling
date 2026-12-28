-- +goose Up
ALTER TABLE tenant_storage ADD COLUMN raw_pruned_through timestamptz NOT NULL DEFAULT '0001-01-01 00:00:00+00',
    ADD COLUMN mirror_pruned_through timestamptz NOT NULL DEFAULT '0001-01-01 00:00:00+00',
    ADD COLUMN route_revision bigint NOT NULL DEFAULT 1 CHECK (route_revision > 0);
COMMENT ON COLUMN tenant_storage.raw_pruned_through IS '原始已剪段的最晚可能采样上界，初始为零时刻';
COMMENT ON COLUMN tenant_storage.mirror_pruned_through IS '镜像已剪段的最晚可能采样上界，初始为零时刻';
COMMENT ON COLUMN tenant_storage.route_revision IS '包括剪枝在内的本地路由修订';

CREATE TABLE ingest_health (
    id uuid NOT NULL,
    source_partition bigint NOT NULL CHECK (source_partition BETWEEN 0 AND 1023),
    partition_count bigint NOT NULL CHECK (partition_count BETWEEN 1 AND 1024),
    source_epoch uuid NOT NULL,
    source_from timestamptz NOT NULL,
    db_timeline text NOT NULL DEFAULT left(pg_walfile_name(pg_current_wal_lsn()),8)
        CHECK (db_timeline ~ '^[0-9A-F]{8}$'),
    baseline_digest bytea NOT NULL CHECK (octet_length(baseline_digest)=32),
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    checked_at timestamptz,
    blocked boolean NOT NULL DEFAULT true,
    frozen boolean NOT NULL DEFAULT false,
    incident_id uuid,
    unavailable_since timestamptz,
    hard_loss boolean NOT NULL DEFAULT false,
    resumed_at timestamptz,
    recovery_id uuid,
    recovery_tenant uuid,
    tail_seq bigint NOT NULL DEFAULT 0 CHECK (tail_seq>=0),
    contiguous_seq bigint NOT NULL DEFAULT 0 CHECK (contiguous_seq>=0),
    lease_owner uuid,
    lease_until timestamptz,
    lease_version bigint NOT NULL DEFAULT 0 CHECK (lease_version>=0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_ingest_health PRIMARY KEY (id),
    CONSTRAINT ck_ingest_health_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_ingest_health_identity ON ingest_health (source_partition);
COMMENT ON TABLE ingest_health IS '平台级 EVENTS 分区健康、水位及取样租约，仅全局中断恢复使用必要的租户游标，不存设备或租户业务明细';
COMMENT ON COLUMN ingest_health.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ingest_health.source_partition IS 'EVENTS 分区号';
COMMENT ON COLUMN ingest_health.partition_count IS '本代固定分区数';
COMMENT ON COLUMN ingest_health.source_epoch IS '上行可信代';
COMMENT ON COLUMN ingest_health.source_from IS '封停旧输入并核清后的可信切点';
COMMENT ON COLUMN ingest_health.db_timeline IS '可信启用时的 PG 时间线，主库切换后需核账才能重新启用';
COMMENT ON COLUMN ingest_health.baseline_digest IS '不可变初始化清单指纹';
COMMENT ON COLUMN ingest_health.revision IS '健康状态修订，常规心跳不递增';
COMMENT ON COLUMN ingest_health.checked_at IS '最近完整复核时间，首次成功前为空';
COMMENT ON COLUMN ingest_health.blocked IS '未认证、失联或处理中断时阻断严格计算';
COMMENT ON COLUMN ingest_health.frozen IS '已核实的代次或来源事故，禁止自动解冻';
COMMENT ON COLUMN ingest_health.incident_id IS '本次共享故障编号，正常时为空';
COMMENT ON COLUMN ingest_health.unavailable_since IS '未决中断的保守起点';
COMMENT ON COLUMN ingest_health.hard_loss IS '无法归属租户的缺失，不按短暂中断自动恢复';
COMMENT ON COLUMN ingest_health.resumed_at IS '中断后首批真实时序写入确认时刻';
COMMENT ON COLUMN ingest_health.recovery_id IS '覆盖恢复时刻的第一份固定检查点';
COMMENT ON COLUMN ingest_health.recovery_tenant IS '按 tenant_storage 主键顺序恢复时已完成事故登记的最后一个租户，完成即清空，不归档';
COMMENT ON COLUMN ingest_health.tail_seq IS '最近实测 EVENTS 流尾';
COMMENT ON COLUMN ingest_health.contiguous_seq IS '最近已证 EVENTS 前缀';
COMMENT ON COLUMN ingest_health.lease_owner IS '取样及退役主节点，仅分区零使用';
COMMENT ON COLUMN ingest_health.lease_until IS '主节点租约截止';
COMMENT ON COLUMN ingest_health.lease_version IS '租约换主栅栏';
COMMENT ON COLUMN ingest_health.created_at IS '创建时间';
COMMENT ON COLUMN ingest_health.updated_at IS '最近更新时间';
COMMENT ON COLUMN ingest_health.created_by IS '创建主体';
COMMENT ON COLUMN ingest_health.updated_by IS '最近更新主体';

CREATE TABLE ingest_progress (
    id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    stream text NOT NULL CHECK (length(stream) BETWEEN 1 AND 64),
    stream_created_at timestamptz NOT NULL,
    topology_digest bytea CHECK (octet_length(topology_digest)=32),
    consumers jsonb CHECK (jsonb_typeof(consumers)='array'),
    base_seq bigint NOT NULL CHECK (base_seq>=0),
    tail_seq bigint NOT NULL CHECK (tail_seq>=base_seq),
    contiguous_seq bigint NOT NULL CHECK (contiguous_seq>=base_seq),
    max_retry_seq bigint NOT NULL DEFAULT 0 CHECK (max_retry_seq>=0),
    max_event_seq bigint[] NOT NULL CHECK (cardinality(max_event_seq) BETWEEN 1 AND 1024),
    frozen_reason text CHECK (frozen_reason IN ('epoch','missing','retention','clock','topology','loss')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_ingest_progress PRIMARY KEY (id),
    CONSTRAINT ck_ingest_progress_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_ingest_progress_identity ON ingest_progress (source_epoch,stream);
COMMENT ON TABLE ingest_progress IS '平台级受管源流身份、拓扑及精确连续水位';
COMMENT ON COLUMN ingest_progress.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ingest_progress.source_epoch IS '上行可信代';
COMMENT ON COLUMN ingest_progress.stream IS '物理流名';
COMMENT ON COLUMN ingest_progress.stream_created_at IS '初始化时的流创建时刻';
COMMENT ON COLUMN ingest_progress.topology_digest IS '首次验收的流与消费者配置、创建时刻指纹';
COMMENT ON COLUMN ingest_progress.consumers IS '已核验的 durable 及其创建时刻和过滤摘要';
COMMENT ON COLUMN ingest_progress.base_seq IS '已核清旧尾';
COMMENT ON COLUMN ingest_progress.tail_seq IS '最近完整核实的流尾';
COMMENT ON COLUMN ingest_progress.contiguous_seq IS '已处理的最大连续真实序号';
COMMENT ON COLUMN ingest_progress.max_retry_seq IS '已确认的转存上界';
COMMENT ON COLUMN ingest_progress.max_event_seq IS '分区产出确认上界';
COMMENT ON COLUMN ingest_progress.frozen_reason IS '永久冻结原因，正常为空';
COMMENT ON COLUMN ingest_progress.created_at IS '创建时间';
COMMENT ON COLUMN ingest_progress.updated_at IS '最近更新时间';
COMMENT ON COLUMN ingest_progress.created_by IS '创建主体';
COMMENT ON COLUMN ingest_progress.updated_by IS '最近更新主体';

CREATE TABLE ingest_bitmap (
    id uuid NOT NULL,
    progress_id uuid NOT NULL,
    block_no bigint NOT NULL CHECK (block_no>=0),
    bits bytea NOT NULL CHECK (octet_length(bits)=1024),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_ingest_bitmap PRIMARY KEY (id),
    CONSTRAINT ck_ingest_bitmap_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_ingest_bitmap_identity ON ingest_bitmap (progress_id,block_no);
COMMENT ON TABLE ingest_bitmap IS '平台级未折叠的逐序号处理凭证，不含原文';
COMMENT ON COLUMN ingest_bitmap.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ingest_bitmap.progress_id IS '对应进度 ID';
COMMENT ON COLUMN ingest_bitmap.block_no IS '从零编号的连续 8192 位块';
COMMENT ON COLUMN ingest_bitmap.bits IS '低位在前，只标记实际完成的位置';
COMMENT ON COLUMN ingest_bitmap.created_at IS '创建时间';
COMMENT ON COLUMN ingest_bitmap.updated_at IS '最近更新时间';
COMMENT ON COLUMN ingest_bitmap.created_by IS '创建主体';
COMMENT ON COLUMN ingest_bitmap.updated_by IS '最近更新主体';

CREATE TABLE ingest_checkpoint (
    id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    cut_at timestamptz NOT NULL,
    topology_digest bytea NOT NULL CHECK (octet_length(topology_digest)=32),
    uplink bigint[] NOT NULL CHECK (cardinality(uplink) BETWEEN 1 AND 1024),
    max_retry_seq bigint CHECK (max_retry_seq>=0),
    retry_seq bigint CHECK (retry_seq>=0),
    max_event_seq bigint[] CHECK (cardinality(max_event_seq)=cardinality(uplink)),
    events bigint[] CHECK (cardinality(events)=cardinality(uplink)),
    state text NOT NULL CHECK (state IN ('uplink','retry','events','ready','gap')),
    lease_version bigint NOT NULL CHECK (lease_version>0),
    observed_at timestamptz NOT NULL,
    settled_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_ingest_checkpoint PRIMARY KEY (id),
    CONSTRAINT ck_ingest_checkpoint_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_ingest_checkpoint_identity ON ingest_checkpoint (source_epoch,cut_at);
CREATE INDEX idx_ingest_checkpoint_state_cut_at ON ingest_checkpoint (state,cut_at);
COMMENT ON TABLE ingest_checkpoint IS '平台级已固定的上行、脚本重试和事件读取边界';
COMMENT ON COLUMN ingest_checkpoint.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ingest_checkpoint.source_epoch IS '受管源流可信代';
COMMENT ON COLUMN ingest_checkpoint.cut_at IS '读取首个分区之前预扣时钟误差的截点';
COMMENT ON COLUMN ingest_checkpoint.topology_digest IS '全部来源身份及配置指纹';
COMMENT ON COLUMN ingest_checkpoint.uplink IS '固定上行目标向量 U';
COMMENT ON COLUMN ingest_checkpoint.max_retry_seq IS '上行达标后、下游取样前封存的转存上界';
COMMENT ON COLUMN ingest_checkpoint.retry_seq IS '固定脚本重试目标 R，尚未取样为空';
COMMENT ON COLUMN ingest_checkpoint.max_event_seq IS '上行和脚本均达标后封存的事件产出上界';
COMMENT ON COLUMN ingest_checkpoint.events IS '固定事件目标向量 E，尚未取样为空';
COMMENT ON COLUMN ingest_checkpoint.state IS '当前等待阶段或已确认缺口';
COMMENT ON COLUMN ingest_checkpoint.lease_version IS '最近一次推进时的有效租约栅栏';
COMMENT ON COLUMN ingest_checkpoint.observed_at IS '首次取样时间';
COMMENT ON COLUMN ingest_checkpoint.settled_at IS '通过全部验证的时间，未完成为空';
COMMENT ON COLUMN ingest_checkpoint.created_at IS '创建时间';
COMMENT ON COLUMN ingest_checkpoint.updated_at IS '最近更新时间';
COMMENT ON COLUMN ingest_checkpoint.created_by IS '创建主体';
COMMENT ON COLUMN ingest_checkpoint.updated_by IS '最近更新主体';

CREATE TABLE ingest_plan_gc (
    id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    source_partition bigint NOT NULL CHECK (source_partition BETWEEN 0 AND 1023),
    block_size bigint NOT NULL CHECK (block_size>0),
    guard_seq bigint NOT NULL CHECK (guard_seq>0),
    retired_through bigint NOT NULL CHECK (retired_through>=0),
    intent bigint CHECK (intent>retired_through),
    target_seq bigint NOT NULL CHECK (target_seq>=retired_through),
    purged_through bigint NOT NULL CHECK (purged_through BETWEEN 0 AND retired_through),
    purge_until bigint CHECK (purge_until IS NULL OR
        (purge_until BETWEEN 1 AND retired_through AND intent IS NULL
         AND (purge_until>purged_through OR purged_through=retired_through))),
    sweep_through bigint NOT NULL DEFAULT 0 CHECK (sweep_through BETWEEN 0 AND purged_through),
    checkpoint_id uuid,
    uplink_seq bigint CHECK (uplink_seq>=0),
    retry_seq bigint CHECK (retry_seq>=0),
    lease_version bigint NOT NULL DEFAULT 0 CHECK (lease_version>=0),
    checked_at timestamptz,
    pending_since timestamptz,
    purged_count bigint NOT NULL DEFAULT 0 CHECK (purged_count>=0),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_ingest_plan_gc PRIMARY KEY (id),
    CONSTRAINT ck_ingest_plan_gc_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_ingest_plan_gc_identity ON ingest_plan_gc (source_epoch,source_partition);
COMMENT ON TABLE ingest_plan_gc IS '平台级按原始上行分区保存的规范化证据退役意图、栅栏与清理游标';
COMMENT ON COLUMN ingest_plan_gc.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ingest_plan_gc.source_epoch IS '上行可信代';
COMMENT ON COLUMN ingest_plan_gc.source_partition IS '原始上行物理分区';
COMMENT ON COLUMN ingest_plan_gc.block_size IS '本代治理块长';
COMMENT ON COLUMN ingest_plan_gc.guard_seq IS '已确认的保护流序号';
COMMENT ON COLUMN ingest_plan_gc.retired_through IS '保护流与本表均已提交的关闭界';
COMMENT ON COLUMN ingest_plan_gc.intent IS '待确认的关闭目标，正常为空';
COMMENT ON COLUMN ingest_plan_gc.target_seq IS '已获上行及脚本双重证明的候选上界';
COMMENT ON COLUMN ingest_plan_gc.purge_until IS '待核实的物理清理上界，已清到关闭边界时仅对应迟到孤儿，失败只能重试同一范围';
COMMENT ON COLUMN ingest_plan_gc.sweep_through IS '迟到孤儿巡检已确认上界，走完一圈从最旧位置重新核实';
COMMENT ON COLUMN ingest_plan_gc.purged_through IS '经精确清理并确认的位置';
COMMENT ON COLUMN ingest_plan_gc.checkpoint_id IS '本次双重证明的检查点，尚无则为空';
COMMENT ON COLUMN ingest_plan_gc.uplink_seq IS '采信的上行连续前缀';
COMMENT ON COLUMN ingest_plan_gc.retry_seq IS '采信的脚本重试连续前缀';
COMMENT ON COLUMN ingest_plan_gc.lease_version IS '意图与清理的租约栅栏';
COMMENT ON COLUMN ingest_plan_gc.checked_at IS '最近保护写入或清理核实时间';
COMMENT ON COLUMN ingest_plan_gc.pending_since IS '存在尚未退役项目的起点，空闲时为空';
COMMENT ON COLUMN ingest_plan_gc.purged_count IS '累计已确认清理的物理消息数';
COMMENT ON COLUMN ingest_plan_gc.created_at IS '创建时间';
COMMENT ON COLUMN ingest_plan_gc.updated_at IS '最近更新时间';
COMMENT ON COLUMN ingest_plan_gc.created_by IS '创建主体';
COMMENT ON COLUMN ingest_plan_gc.updated_by IS '最近更新主体';

CREATE TABLE status_prefix (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    device_id uuid NOT NULL,
    product_id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    cut_at timestamptz,
    epoch bigint NOT NULL DEFAULT 0 CHECK (epoch>=0),
    rank bigint NOT NULL DEFAULT 0 CHECK (rank BETWEEN 0 AND 3),
    effective_at timestamptz,
    empty_prefix boolean NOT NULL DEFAULT true,
    source text NOT NULL CHECK (source IN ('pending','creation','device','fold')),
    coverage_revision bigint NOT NULL DEFAULT 0 CHECK (coverage_revision>=0),
    route_revision bigint NOT NULL DEFAULT 0 CHECK (route_revision>=0),
    status_revision bigint NOT NULL DEFAULT 1 CHECK (status_revision>0),
    fold_cursor jsonb CHECK (pg_column_size(fold_cursor)<=8192),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_status_prefix PRIMARY KEY (id),
    CONSTRAINT ck_status_prefix_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_status_prefix_identity ON status_prefix (tenant_id,device_id);
CREATE INDEX idx_status_prefix_cut_at ON status_prefix (tenant_id,cut_at,device_id);
COMMENT ON TABLE status_prefix IS '连接前缀及版本，不保留状态流水';
COMMENT ON COLUMN status_prefix.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN status_prefix.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN status_prefix.device_id IS '设备 ID';
COMMENT ON COLUMN status_prefix.product_id IS '不可变产品 ID';
COMMENT ON COLUMN status_prefix.source_epoch IS '可信写代';
COMMENT ON COLUMN status_prefix.cut_at IS '不含自身的折叠截点，尚未初始化为空';
COMMENT ON COLUMN status_prefix.epoch IS '历史最大连接代次';
COMMENT ON COLUMN status_prefix.rank IS '最大代次内的最高状态秩，零为空';
COMMENT ON COLUMN status_prefix.effective_at IS '获胜对的首次生效时间，空前缀为空';
COMMENT ON COLUMN status_prefix.empty_prefix IS '可信空前缀，与未初始化由截点区分';
COMMENT ON COLUMN status_prefix.source IS '基线的核实来源';
COMMENT ON COLUMN status_prefix.coverage_revision IS '最近折叠采用的覆盖修订';
COMMENT ON COLUMN status_prefix.route_revision IS '最近折叠采用的路由修订';
COMMENT ON COLUMN status_prefix.status_revision IS '每次并发写入与折叠的比较栅栏';
COMMENT ON COLUMN status_prefix.fold_cursor IS '正在计算的下一基线进度，无候选时为空';
COMMENT ON COLUMN status_prefix.created_at IS '创建时间';
COMMENT ON COLUMN status_prefix.updated_at IS '最近更新时间';
COMMENT ON COLUMN status_prefix.created_by IS '创建主体';
COMMENT ON COLUMN status_prefix.updated_by IS '最近更新主体';
ALTER TABLE status_prefix ENABLE ROW LEVEL SECURITY;
ALTER TABLE status_prefix FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_status_prefix_tenant ON status_prefix
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_aggregate_read (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    read_id uuid NOT NULL,
    binding_id uuid NOT NULL,
    version_id uuid NOT NULL,
    occurrence_id uuid NOT NULL,
    window_start timestamptz NOT NULL,
    window_end timestamptz NOT NULL CHECK (window_end>window_start),
    correction boolean NOT NULL,
    accepted_at timestamptz NOT NULL,
    deadline timestamptz NOT NULL CHECK (deadline>accepted_at),
    source_epoch uuid NOT NULL,
    checkpoint_id uuid,
    cut_at timestamptz,
    uplink bigint[] CHECK (cardinality(uplink) BETWEEN 1 AND 1024),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rule_aggregate_read PRIMARY KEY (id),
    CONSTRAINT ck_rule_aggregate_read_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_rule_aggregate_read_identity ON rule_aggregate_read (tenant_id,read_id);
CREATE INDEX idx_rule_aggregate_read_occurrence ON rule_aggregate_read (tenant_id,binding_id,version_id,occurrence_id);
CREATE INDEX idx_rule_aggregate_read_deadline ON rule_aggregate_read (tenant_id,deadline);
COMMENT ON TABLE rule_aggregate_read IS '一轮规则聚合的首次受理与不可移动上行边界';
COMMENT ON COLUMN rule_aggregate_read.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rule_aggregate_read.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rule_aggregate_read.read_id IS '整轮不可复用的 UUIDv7';
COMMENT ON COLUMN rule_aggregate_read.binding_id IS '规则绑定 ID';
COMMENT ON COLUMN rule_aggregate_read.version_id IS '规则版本 ID';
COMMENT ON COLUMN rule_aggregate_read.occurrence_id IS '本次发生 ID';
COMMENT ON COLUMN rule_aggregate_read.window_start IS '窗口起点';
COMMENT ON COLUMN rule_aggregate_read.window_end IS '窗口终点';
COMMENT ON COLUMN rule_aggregate_read.correction IS '是否独立授权的历史更正';
COMMENT ON COLUMN rule_aggregate_read.accepted_at IS '首次受理时间';
COMMENT ON COLUMN rule_aggregate_read.deadline IS '最迟运行时间';
COMMENT ON COLUMN rule_aggregate_read.source_epoch IS '受理时核实的上行代次';
COMMENT ON COLUMN rule_aggregate_read.checkpoint_id IS '固定的检查点，等待首次取样时为空';
COMMENT ON COLUMN rule_aggregate_read.cut_at IS '固定检查点的截点';
COMMENT ON COLUMN rule_aggregate_read.uplink IS '首次选中的 U，过期墓碑移除向量';
COMMENT ON COLUMN rule_aggregate_read.created_at IS '创建时间';
COMMENT ON COLUMN rule_aggregate_read.updated_at IS '最近更新时间';
COMMENT ON COLUMN rule_aggregate_read.created_by IS '创建主体';
COMMENT ON COLUMN rule_aggregate_read.updated_by IS '最近更新主体';
ALTER TABLE rule_aggregate_read ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_aggregate_read FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_aggregate_read_tenant ON rule_aggregate_read
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE data_coverage (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    source text NOT NULL CHECK (source IN ('raw','mirror','status')),
    product_id uuid,
    property_path text CHECK (product_id IS NOT NULL AND length(property_path) BETWEEN 1 AND 129 OR property_path IS NULL),
    source_epoch uuid NOT NULL,
    source_from timestamptz NOT NULL,
    model_from timestamptz,
    loss_through timestamptz,
    complete_from timestamptz NOT NULL,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision>0),
    model_version bigint CHECK (model_version>0),
    compatible_since bigint CHECK (compatible_since>0),
    semantic_digest bytea CHECK (octet_length(semantic_digest)=32),
    value_type text CHECK (length(value_type)<=64),
    unit text CHECK (length(unit)<=128),
    scale text CHECK (length(scale)<=64),
    frozen boolean NOT NULL DEFAULT false,
    checked_at timestamptz,
    next_repair_seq bigint NOT NULL DEFAULT 0 CHECK (next_repair_seq>=0 AND (next_repair_seq=0 OR source='raw' AND product_id IS NULL)),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_coverage PRIMARY KEY (id),
    CONSTRAINT ck_data_coverage_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_data_coverage_identity ON data_coverage (tenant_id,source,product_id,property_path) NULLS NOT DISTINCT;
COMMENT ON TABLE data_coverage IS '租户、产品、路径级严格分析授权边界，仅保存来源与模型证明';
COMMENT ON COLUMN data_coverage.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN data_coverage.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN data_coverage.source IS '原始记录、资格镜像或状态来源';
COMMENT ON COLUMN data_coverage.product_id IS '产品级作用域，租户级为空';
COMMENT ON COLUMN data_coverage.property_path IS '物模型路径，租户或产品级为空';
COMMENT ON COLUMN data_coverage.source_epoch IS '可信写代';
COMMENT ON COLUMN data_coverage.source_from IS '有连续写入证明的起点';
COMMENT ON COLUMN data_coverage.model_from IS '可证连续语义的起点，非模型行为空';
COMMENT ON COLUMN data_coverage.loss_through IS '不可补齐缺口的最晚右界，无损失为空';
COMMENT ON COLUMN data_coverage.complete_from IS '已证明的保守下界，只可前移';
COMMENT ON COLUMN data_coverage.revision IS '影响结果的修订';
COMMENT ON COLUMN data_coverage.model_version IS '按顺序核实的最近模型版本';
COMMENT ON COLUMN data_coverage.compatible_since IS '已核实语义一致的最早连续模型版本';
COMMENT ON COLUMN data_coverage.semantic_digest IS '含类型、单位及换算语义的路径指纹';
COMMENT ON COLUMN data_coverage.value_type IS '登记的物模型类型';
COMMENT ON COLUMN data_coverage.unit IS '物模型原始单位，无单位为空串';
COMMENT ON COLUMN data_coverage.scale IS '物模型换算比例';
COMMENT ON COLUMN data_coverage.frozen IS '语义未决或来源断代时冻结';
COMMENT ON COLUMN data_coverage.checked_at IS '最近一次主库复核时间';
COMMENT ON COLUMN data_coverage.next_repair_seq IS '租户级原始事故最近一次分配的修复号';
COMMENT ON COLUMN data_coverage.created_at IS '创建时间';
COMMENT ON COLUMN data_coverage.updated_at IS '最近更新时间';
COMMENT ON COLUMN data_coverage.created_by IS '创建主体';
COMMENT ON COLUMN data_coverage.updated_by IS '最近更新主体';
ALTER TABLE data_coverage ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_coverage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_coverage_tenant ON data_coverage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE coverage_gap (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    incident_id uuid NOT NULL,
    sources bigint NOT NULL CHECK (sources BETWEEN 1 AND 7),
    product_id uuid,
    property_path text CHECK (length(property_path) BETWEEN 1 AND 129),
    range_start timestamptz NOT NULL,
    range_end timestamptz NOT NULL CHECK (range_end>range_start),
    watermarks jsonb NOT NULL DEFAULT '{}' CHECK (pg_column_size(watermarks)<=32768),
    cause text NOT NULL CHECK (cause IN ('upgrade','missing','write','model','retention','epoch')),
    state text NOT NULL CHECK (state IN ('open','repair','resolved','lost')),
    verified_at timestamptz,
    recovery_id uuid,
    repair_seq bigint CHECK (repair_seq>0),
    repair_cursor jsonb CHECK (pg_column_size(repair_cursor)<=8192),
    expanded_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_coverage_gap PRIMARY KEY (id),
    CONSTRAINT ck_coverage_gap_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_coverage_gap_identity ON coverage_gap (tenant_id,incident_id);
CREATE UNIQUE INDEX uk_coverage_gap_repair_seq ON coverage_gap (tenant_id,repair_seq) WHERE repair_seq IS NOT NULL;
CREATE INDEX idx_coverage_gap_range ON coverage_gap (tenant_id,state,range_start);
COMMENT ON TABLE coverage_gap IS '租户级缺口、恢复依据及按序修复游标，不保存业务值';
COMMENT ON COLUMN coverage_gap.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN coverage_gap.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN coverage_gap.incident_id IS '稳定事故编号';
COMMENT ON COLUMN coverage_gap.sources IS '受影响来源位集，原始 1、镜像 2、状态 4';
COMMENT ON COLUMN coverage_gap.product_id IS '影响的产品，空表示租户范围';
COMMENT ON COLUMN coverage_gap.property_path IS '影响路径，可扩大到产品范围';
COMMENT ON COLUMN coverage_gap.range_start IS '受影响区间起点';
COMMENT ON COLUMN coverage_gap.range_end IS '受影响区间右界';
COMMENT ON COLUMN coverage_gap.watermarks IS '分区真实序号及目标';
COMMENT ON COLUMN coverage_gap.cause IS '中断或不可恢复损失原因';
COMMENT ON COLUMN coverage_gap.state IS '开放、待展开、已补齐或已确认永久损失';
COMMENT ON COLUMN coverage_gap.verified_at IS '修复或损失确认时间';
COMMENT ON COLUMN coverage_gap.recovery_id IS '验证恢复的三段检查点';
COMMENT ON COLUMN coverage_gap.repair_seq IS '租户内原始历史修复序号，未分配为空';
COMMENT ON COLUMN coverage_gap.repair_cursor IS '按序修复窗口的展开位置';
COMMENT ON COLUMN coverage_gap.expanded_at IS '修复展开完成时刻';
COMMENT ON COLUMN coverage_gap.created_at IS '创建时间';
COMMENT ON COLUMN coverage_gap.updated_at IS '最近更新时间';
COMMENT ON COLUMN coverage_gap.created_by IS '创建主体';
COMMENT ON COLUMN coverage_gap.updated_by IS '最近更新主体';
ALTER TABLE coverage_gap ENABLE ROW LEVEL SECURITY;
ALTER TABLE coverage_gap FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_coverage_gap_tenant ON coverage_gap
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE IF EXISTS coverage_gap;
DROP TABLE IF EXISTS data_coverage;
DROP TABLE IF EXISTS rule_aggregate_read;
DROP TABLE IF EXISTS status_prefix;
DROP TABLE IF EXISTS ingest_plan_gc;
DROP TABLE IF EXISTS ingest_checkpoint;
DROP TABLE IF EXISTS ingest_bitmap;
DROP TABLE IF EXISTS ingest_progress;
DROP TABLE IF EXISTS ingest_health;
ALTER TABLE tenant_storage DROP COLUMN route_revision, DROP COLUMN raw_pruned_through, DROP COLUMN mirror_pruned_through;
