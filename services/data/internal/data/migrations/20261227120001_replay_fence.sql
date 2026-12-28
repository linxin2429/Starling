-- +goose Up
ALTER TABLE ingest_plan_gc ADD COLUMN plan_created_at timestamptz;
COMMENT ON COLUMN ingest_plan_gc.plan_created_at IS '切换清单中的计划流创建时间，未完成核实时禁止重放';

CREATE TABLE data_dlq_replay_fence (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL CHECK (tenant_id='00000000-0000-7000-8000-000000000001'),
    source_epoch uuid NOT NULL,
    source_partition bigint NOT NULL CHECK (source_partition BETWEEN 0 AND 1023),
    source_seq bigint NOT NULL CHECK (source_seq>0),
    stream text NOT NULL CHECK (stream='SCRIPT_RETRY' OR stream='UPLINK_'||source_partition),
    target_seq bigint NOT NULL CHECK (target_seq>0 AND (stream='SCRIPT_RETRY' OR target_seq>source_seq)),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_dlq_replay_fence PRIMARY KEY (id),
    CONSTRAINT ck_data_dlq_replay_fence_actors CHECK (created_by='system:data' AND updated_by='system:data')
);
CREATE INDEX idx_data_dlq_replay_fence_destination
    ON data_dlq_replay_fence (tenant_id,source_epoch,source_partition,stream,target_seq,id);
CREATE INDEX idx_data_dlq_replay_fence_origin
    ON data_dlq_replay_fence (tenant_id,source_epoch,source_partition,source_seq);
COMMENT ON TABLE data_dlq_replay_fence IS '平台租户的死信重放保护，每条记录只保留原计划和有条件发送能占用的物理位置';
COMMENT ON COLUMN data_dlq_replay_fence.id IS '一次实际尝试的标识（UUIDv7），并发重试互不撤销';
COMMENT ON COLUMN data_dlq_replay_fence.tenant_id IS '死信处置所属的平台租户';
COMMENT ON COLUMN data_dlq_replay_fence.source_epoch IS '上行可信切换代';
COMMENT ON COLUMN data_dlq_replay_fence.source_partition IS '原始上行分区';
COMMENT ON COLUMN data_dlq_replay_fence.source_seq IS '受本次尝试保护的原始 UPLINK 序号';
COMMENT ON COLUMN data_dlq_replay_fence.stream IS '本次重放的真实目标流';
COMMENT ON COLUMN data_dlq_replay_fence.target_seq IS '按预期流尾发送时唯一可能新增的序号，核实连续覆盖前不得清理原计划';
COMMENT ON COLUMN data_dlq_replay_fence.created_at IS '登记时刻';
COMMENT ON COLUMN data_dlq_replay_fence.updated_at IS '最后变更时刻';
COMMENT ON COLUMN data_dlq_replay_fence.created_by IS '登记主体';
COMMENT ON COLUMN data_dlq_replay_fence.updated_by IS '最后变更主体';
ALTER TABLE data_dlq_replay_fence ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_dlq_replay_fence FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_dlq_replay_fence_tenant ON data_dlq_replay_fence
    USING (tenant_id=current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id=current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE data_dlq_replay_fence;
ALTER TABLE ingest_plan_gc DROP COLUMN plan_created_at;
