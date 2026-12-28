-- +goose Up
CREATE TABLE rule_aggregate_batch (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    read_id uuid NOT NULL,
    request_id uuid,
    params_digest bytea NOT NULL,
    device_digest bytea NOT NULL,
    proof_digest bytea NOT NULL,
    plan jsonb,
    part_number bigint NOT NULL DEFAULT 0,
    stage_id uuid,
    retired_stage_id uuid,
    stage_digest bytea,
    lease_until timestamptz,
    lease_version bigint NOT NULL DEFAULT 0,
    split_active boolean NOT NULL DEFAULT false,
    completed_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_rule_aggregate_batch PRIMARY KEY (id),
    CONSTRAINT ck_rule_aggregate_batch_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_rule_aggregate_batch_digest CHECK (octet_length(params_digest)=32 AND octet_length(device_digest)=32 AND octet_length(proof_digest)=32),
    CONSTRAINT ck_rule_aggregate_batch_plan CHECK (plan IS NULL OR (jsonb_typeof(plan)='object' AND octet_length(plan::text)<=32768)),
    CONSTRAINT ck_rule_aggregate_batch_part CHECK (part_number>=0 AND lease_version>=0 AND (NOT split_active OR lease_until IS NOT NULL)),
    CONSTRAINT ck_rule_aggregate_batch_stage CHECK ((stage_id IS NULL)=(stage_digest IS NULL) AND (stage_digest IS NULL OR octet_length(stage_digest)=32))
);
CREATE UNIQUE INDEX uk_rule_aggregate_batch_params ON rule_aggregate_batch (tenant_id,read_id,params_digest);
CREATE UNIQUE INDEX uk_rule_aggregate_batch_request ON rule_aggregate_batch (tenant_id,request_id) WHERE request_id IS NOT NULL;
CREATE UNIQUE INDEX uk_rule_aggregate_batch_split ON rule_aggregate_batch (tenant_id) WHERE split_active;
CREATE INDEX idx_rule_aggregate_batch_expiry ON rule_aggregate_batch (tenant_id,updated_at,id);
COMMENT ON COLUMN rule_aggregate_batch.retired_stage_id IS '非活跃的已失效对象尝试号，仅用于失败重试清理';
CREATE INDEX idx_rule_aggregate_batch_retired ON rule_aggregate_batch (tenant_id,updated_at,id)
    WHERE retired_stage_id IS NOT NULL;
COMMENT ON TABLE rule_aggregate_batch IS '周期规则分片计划与私有对象引用，不含逐点记录或统计值';
COMMENT ON COLUMN rule_aggregate_batch.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN rule_aggregate_batch.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN rule_aggregate_batch.read_id IS '绑定不可变上行截点的读取轮次';
COMMENT ON COLUMN rule_aggregate_batch.request_id IS '可选的单批重试号（UUIDv4）';
COMMENT ON COLUMN rule_aggregate_batch.params_digest IS '规范业务参数摘要';
COMMENT ON COLUMN rule_aggregate_batch.device_digest IS '有序请求设备集合摘要';
COMMENT ON COLUMN rule_aggregate_batch.proof_digest IS '写入前缀、覆盖及路由修订摘要';
COMMENT ON COLUMN rule_aggregate_batch.plan IS '计数、组界及已消费游标，计数前或完成后为空';
COMMENT ON COLUMN rule_aggregate_batch.part_number IS '最后提交的分片序号';
COMMENT ON COLUMN rule_aggregate_batch.stage_id IS '活动临时对象的 UUIDv7，空表示无对象';
COMMENT ON COLUMN rule_aggregate_batch.stage_digest IS '临时对象原始字节摘要，无对象时为空';
COMMENT ON COLUMN rule_aggregate_batch.lease_until IS '本次领取的截止时刻，未领取或已释放时为空';
COMMENT ON COLUMN rule_aggregate_batch.lease_version IS '每次领取递增的提交代次';
COMMENT ON COLUMN rule_aggregate_batch.split_active IS '正在本租户跨调用分片租约内';
COMMENT ON COLUMN rule_aggregate_batch.completed_at IS '最近一次完成核对时刻，未完成时为空';
COMMENT ON COLUMN rule_aggregate_batch.created_at IS '创建时刻';
COMMENT ON COLUMN rule_aggregate_batch.updated_at IS '最后变更时刻';
COMMENT ON COLUMN rule_aggregate_batch.created_by IS '创建主体';
COMMENT ON COLUMN rule_aggregate_batch.updated_by IS '最后变更主体';
ALTER TABLE rule_aggregate_batch ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_aggregate_batch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_aggregate_batch_tenant ON rule_aggregate_batch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅供开发、测试环境回退。
DROP TABLE IF EXISTS rule_aggregate_batch;
