-- +goose Up
CREATE TABLE data_model_boundary (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    product_id uuid NOT NULL,
    property_path text NOT NULL CHECK (length(property_path) BETWEEN 1 AND 129),
    model_version bigint NOT NULL CHECK (model_version > 0),
    effective_at timestamptz NOT NULL CHECK (date_trunc('milliseconds',effective_at)=effective_at),
    previous_digest bytea NOT NULL CHECK (octet_length(previous_digest)=32),
    semantic_digest bytea NOT NULL CHECK (octet_length(semantic_digest)=32),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_model_boundary PRIMARY KEY (id),
    CONSTRAINT ck_data_model_boundary_actors CHECK (created_by='system:data' AND updated_by='system:data')
);
CREATE UNIQUE INDEX uk_data_model_boundary_cut ON data_model_boundary (tenant_id,product_id,property_path,effective_at);
COMMENT ON TABLE data_model_boundary IS '已核准的不兼容物模型切点，随恢复审批在同一事务追加，跨来源代保留';
COMMENT ON COLUMN data_model_boundary.id IS '与模型恢复审批单相同的 UUIDv7';
COMMENT ON COLUMN data_model_boundary.tenant_id IS '所属租户';
COMMENT ON COLUMN data_model_boundary.product_id IS '所属产品';
COMMENT ON COLUMN data_model_boundary.property_path IS '保留模块和结构字段的物模型原始路径';
COMMENT ON COLUMN data_model_boundary.model_version IS '新语义首次核准的版本';
COMMENT ON COLUMN data_model_boundary.effective_at IS '以毫秒向上取整的新语义采样下界，此时刻属于新语义';
COMMENT ON COLUMN data_model_boundary.previous_digest IS '上一语义的存储、类型、单位和比例摘要';
COMMENT ON COLUMN data_model_boundary.semantic_digest IS '本次核准的存储、类型、单位和比例摘要';
COMMENT ON COLUMN data_model_boundary.created_at IS '登记时刻';
COMMENT ON COLUMN data_model_boundary.updated_at IS '最近变更时刻';
COMMENT ON COLUMN data_model_boundary.created_by IS '登记主体';
COMMENT ON COLUMN data_model_boundary.updated_by IS '最近变更主体';
ALTER TABLE data_model_boundary ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_model_boundary FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_model_boundary_tenant ON data_model_boundary
    USING (tenant_id=current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id=current_setting('app.tenant_id')::uuid);

CREATE TABLE data_replay_witness (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    stream text NOT NULL CHECK (length(stream) BETWEEN 1 AND 64),
    original_seq bigint NOT NULL CHECK (original_seq>0),
    target_seq bigint NOT NULL CHECK (target_seq>original_seq),
    isolated_seq bigint NOT NULL CHECK (isolated_seq>0),
    mid uuid NOT NULL,
    source_partition bigint NOT NULL CHECK (source_partition BETWEEN 0 AND 1023),
    uplink_seq bigint NOT NULL CHECK (uplink_seq>=0),
    require_plan boolean NOT NULL,
    wire_digest bytea NOT NULL CHECK (octet_length(wire_digest)=32),
    envelope_digest bytea NOT NULL CHECK (octet_length(envelope_digest)=32),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_replay_witness PRIMARY KEY (id),
    CONSTRAINT ck_data_replay_witness_actors CHECK (created_by='system:data' AND updated_by='system:data')
);
CREATE UNIQUE INDEX uk_data_replay_witness_target ON data_replay_witness (tenant_id,source_epoch,stream,target_seq);
CREATE INDEX idx_data_replay_witness_origin ON data_replay_witness (tenant_id,source_epoch,stream,original_seq,target_seq);
COMMENT ON TABLE data_replay_witness IS '隔离消息通过原信封校验并实际获得非重复 PubAck 的凭据，不赋予补位权';
COMMENT ON COLUMN data_replay_witness.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN data_replay_witness.tenant_id IS '所属租户';
COMMENT ON COLUMN data_replay_witness.source_epoch IS '原始流代次';
COMMENT ON COLUMN data_replay_witness.stream IS '来源物理流名';
COMMENT ON COLUMN data_replay_witness.original_seq IS '原始处理链未证位置';
COMMENT ON COLUMN data_replay_witness.target_seq IS '本次重放取得的真实新位置';
COMMENT ON COLUMN data_replay_witness.isolated_seq IS 'DLQ 上的真实隔离位置';
COMMENT ON COLUMN data_replay_witness.mid IS '原事件唯一标识';
COMMENT ON COLUMN data_replay_witness.source_partition IS 'U 或 R 对应的原上行分区，已规范化 E 不使用';
COMMENT ON COLUMN data_replay_witness.uplink_seq IS 'U 或 R 对应的真实上行位置，已规范化 E 为零';
COMMENT ON COLUMN data_replay_witness.require_plan IS '是否必须同时复核首判记录未退役';
COMMENT ON COLUMN data_replay_witness.wire_digest IS '原始正文的 SHA-256 摘要，绝不存正文';
COMMENT ON COLUMN data_replay_witness.envelope_digest IS '原始信封全部已验证头的 SHA-256 摘要';
COMMENT ON COLUMN data_replay_witness.created_at IS '登记时刻';
COMMENT ON COLUMN data_replay_witness.updated_at IS '最近变更时刻';
COMMENT ON COLUMN data_replay_witness.created_by IS '登记主体';
COMMENT ON COLUMN data_replay_witness.updated_by IS '最近变更主体';
ALTER TABLE data_replay_witness ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_replay_witness FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_replay_witness_tenant ON data_replay_witness
    USING (tenant_id=current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id=current_setting('app.tenant_id')::uuid);

CREATE TABLE ingest_recovery_audit (
    id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    action text NOT NULL CHECK (action IN ('repair','seal','activate','timeline','model')),
    manifest_digest bytea NOT NULL CHECK (octet_length(manifest_digest)=32),
    state_digest bytea NOT NULL CHECK (octet_length(state_digest)=32),
    operator_one uuid NOT NULL,
    operator_two uuid NOT NULL CHECK (operator_two<>operator_one),
    old_timeline text NOT NULL,
    new_timeline text NOT NULL,
    wal_floor pg_lsn NOT NULL,
    next_epoch uuid,
    effective_at timestamptz NOT NULL,
    finished_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_ingest_recovery_audit PRIMARY KEY (id),
    CONSTRAINT ck_ingest_recovery_audit_actors CHECK (created_by='system:data' AND updated_by='system:data')
);
CREATE INDEX idx_ingest_recovery_audit_epoch ON ingest_recovery_audit (source_epoch,created_at);
COMMENT ON TABLE ingest_recovery_audit IS '平台级双人批准的离线补证、换主、封存及新代激活审计，不保存消息或租户明文';
COMMENT ON COLUMN ingest_recovery_audit.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ingest_recovery_audit.source_epoch IS '变更前的来源代';
COMMENT ON COLUMN ingest_recovery_audit.action IS '已批准恢复动作';
COMMENT ON COLUMN ingest_recovery_audit.manifest_digest IS '已批准完整清单的 SHA-256 摘要';
COMMENT ON COLUMN ingest_recovery_audit.state_digest IS '变更前接入证据摘要';
COMMENT ON COLUMN ingest_recovery_audit.operator_one IS '第一位签署人';
COMMENT ON COLUMN ingest_recovery_audit.operator_two IS '第二位独立签署人';
COMMENT ON COLUMN ingest_recovery_audit.old_timeline IS '离线核验前的时间线';
COMMENT ON COLUMN ingest_recovery_audit.new_timeline IS '执行核验时的时间线';
COMMENT ON COLUMN ingest_recovery_audit.wal_floor IS '审批时的已持久化 WAL 位置';
COMMENT ON COLUMN ingest_recovery_audit.next_epoch IS '新代启用时填写';
COMMENT ON COLUMN ingest_recovery_audit.effective_at IS '当前或新来源代的完整性起点';
COMMENT ON COLUMN ingest_recovery_audit.finished_at IS '原子提交完成时刻，新代准备中为空';
COMMENT ON COLUMN ingest_recovery_audit.created_at IS '登记时刻';
COMMENT ON COLUMN ingest_recovery_audit.updated_at IS '最近变更时刻';
COMMENT ON COLUMN ingest_recovery_audit.created_by IS '登记主体';
COMMENT ON COLUMN ingest_recovery_audit.updated_by IS '最近变更主体';

CREATE TABLE ingest_retired_epoch (
    id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    sealed_at timestamptz NOT NULL,
    health jsonb NOT NULL CHECK (jsonb_typeof(health)='array'),
    next_epoch uuid,
    next_digest bytea CHECK (octet_length(next_digest)=32),
    archive_digest bytea CHECK (octet_length(archive_digest)=32),
    archive_count bigint NOT NULL DEFAULT 0 CHECK (archive_count>=0),
    activated_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_ingest_retired_epoch PRIMARY KEY (id),
    CONSTRAINT ck_ingest_retired_epoch_actors CHECK (created_by='system:data' AND updated_by='system:data')
);
CREATE UNIQUE INDEX uk_ingest_retired_epoch_epoch ON ingest_retired_epoch (source_epoch);
CREATE UNIQUE INDEX uk_ingest_retired_epoch_next ON ingest_retired_epoch (next_epoch);
COMMENT ON TABLE ingest_retired_epoch IS '平台级永久 GAP 旧代及封存前分区健康快照，只能由离线作业写入';
COMMENT ON COLUMN ingest_retired_epoch.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ingest_retired_epoch.source_epoch IS '已经封存的代次';
COMMENT ON COLUMN ingest_retired_epoch.sealed_at IS '禁止原代继续推进的时刻';
COMMENT ON COLUMN ingest_retired_epoch.health IS '封存时完整分区状态，位图、清理意图、固定检查点仍按原代保留';
COMMENT ON COLUMN ingest_retired_epoch.next_epoch IS '唯一待切换或已切换的代次，首次准备后绑定';
COMMENT ON COLUMN ingest_retired_epoch.next_digest IS '唯一待切换清单摘要';
COMMENT ON COLUMN ingest_retired_epoch.archive_digest IS '已签的封存状态与路由清单摘要，变化时需重新遍历租户';
COMMENT ON COLUMN ingest_retired_epoch.archive_count IS '按路由 ID 顺序已持久化永久 GAP 的连续租户数量';
COMMENT ON COLUMN ingest_retired_epoch.activated_at IS '完成全部租户历史转存及新代登记的时刻';
COMMENT ON COLUMN ingest_retired_epoch.created_at IS '登记时刻';
COMMENT ON COLUMN ingest_retired_epoch.updated_at IS '最近变更时刻';
COMMENT ON COLUMN ingest_retired_epoch.created_by IS '登记主体';
COMMENT ON COLUMN ingest_retired_epoch.updated_by IS '最近变更主体';

CREATE TABLE data_retired_prefix (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    source_epoch uuid NOT NULL,
    kind text NOT NULL CHECK (kind IN ('status_prefix','data_prefix_checkpoint')),
    snapshot jsonb NOT NULL CHECK (jsonb_typeof(snapshot)='object'),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_retired_prefix PRIMARY KEY (id),
    CONSTRAINT ck_data_retired_prefix_actors CHECK (created_by='system:data' AND updated_by='system:data')
);
CREATE INDEX idx_data_retired_prefix_epoch ON data_retired_prefix (tenant_id,source_epoch,kind);
COMMENT ON TABLE data_retired_prefix IS '按租户保留永久 GAP 旧代的设备状态前缀和折叠检查点';
COMMENT ON COLUMN data_retired_prefix.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN data_retired_prefix.tenant_id IS '所属租户';
COMMENT ON COLUMN data_retired_prefix.source_epoch IS '旧来源代';
COMMENT ON COLUMN data_retired_prefix.kind IS '原表标识';
COMMENT ON COLUMN data_retired_prefix.snapshot IS '原记录完整审计快照，禁止再作为当前前缀';
COMMENT ON COLUMN data_retired_prefix.created_at IS '登记时刻';
COMMENT ON COLUMN data_retired_prefix.updated_at IS '最近变更时刻';
COMMENT ON COLUMN data_retired_prefix.created_by IS '登记主体';
COMMENT ON COLUMN data_retired_prefix.updated_by IS '最近变更主体';
ALTER TABLE data_retired_prefix ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_retired_prefix FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_retired_prefix_tenant ON data_retired_prefix
    USING (tenant_id=current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id=current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE data_retired_prefix;
DROP TABLE ingest_retired_epoch;
DROP TABLE ingest_recovery_audit;
DROP TABLE data_replay_witness;
DROP TABLE data_model_boundary;
