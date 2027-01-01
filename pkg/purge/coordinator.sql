-- ADR-0067 允许选主任务跨租户扫描到期时间。业务操作另以租户与清理编号共同定位。
CREATE TABLE IF NOT EXISTS purge_run (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    scope text NOT NULL,
    product_id uuid,
    product_key text NOT NULL DEFAULT '',
    device_ids uuid[] NOT NULL DEFAULT '{}',
    state text NOT NULL,
    reason text NOT NULL DEFAULT '',
    stage smallint NOT NULL DEFAULT 0,
    round integer NOT NULL DEFAULT 1,
    first_round integer NOT NULL DEFAULT 1,
    attempt integer NOT NULL DEFAULT 1,
    next_action_at timestamptz NOT NULL,
    request_time timestamptz NOT NULL,
    created_at timestamptz NOT NULL,
    started_at timestamptz,
    stage_started_at timestamptz,
    completed_at timestamptz,
    finalized_at timestamptz,
    revision bigint NOT NULL DEFAULT 1,
    CONSTRAINT pk_purge_run PRIMARY KEY (id),
    CONSTRAINT ck_purge_run_tenant CHECK (tenant_id NOT IN (
        '00000000-0000-0000-0000-000000000000', '00000000-0000-7000-8000-000000000001')),
    CONSTRAINT ck_purge_run_target CHECK (
        scope IN ('device_batch','product','tenant') AND
        (scope='product') = (product_id IS NOT NULL) AND
        (scope='product') = (product_key <> '') AND
        (scope='device_batch') = (cardinality(device_ids) > 0) AND cardinality(device_ids) <= 500),
    CONSTRAINT ck_purge_run_progress CHECK (
        stage BETWEEN 0 AND CASE scope WHEN 'tenant' THEN 3 WHEN 'product' THEN 2 ELSE 1 END AND
        (stage <> 0 OR (scope='product' AND state IN ('waiting','suspended'))) AND
        round >= first_round AND first_round >= 1 AND attempt >= 1 AND revision >= 1),
    CONSTRAINT ck_purge_run_state CHECK (
        state IN ('waiting','suspended','running','completed') AND
        (state='completed') = (completed_at IS NOT NULL) AND
        (state='suspended') = (reason <> '') AND reason IN ('','DEVICES_REMAIN','RESIDUE_RECURRING'))
);
COMMENT ON TABLE purge_run IS '基础设施表，归属服务维护的清理范围与执行轮次';
COMMENT ON COLUMN purge_run.id IS '清理编号';
COMMENT ON COLUMN purge_run.tenant_id IS '目标租户编号';
COMMENT ON COLUMN purge_run.scope IS '设备批次、产品或租户';
COMMENT ON COLUMN purge_run.product_id IS '目标产品编号，仅产品清理使用';
COMMENT ON COLUMN purge_run.product_key IS '目标产品标识，仅产品清理使用';
COMMENT ON COLUMN purge_run.device_ids IS '同租户设备编号，仅设备批次使用';
COMMENT ON COLUMN purge_run.state IS '运行状态';
COMMENT ON COLUMN purge_run.reason IS '挂起原因';
COMMENT ON COLUMN purge_run.stage IS '当前阶段，0 表示尚未开始';
COMMENT ON COLUMN purge_run.round IS '当前轮次，重开时继续递增';
COMMENT ON COLUMN purge_run.first_round IS '本次运行首轮编号';
COMMENT ON COLUMN purge_run.attempt IS '当前阶段的发布次数';
COMMENT ON COLUMN purge_run.next_action_at IS '下次检查或重发时间';
COMMENT ON COLUMN purge_run.request_time IS '最早的删除请求时间';
COMMENT ON COLUMN purge_run.created_at IS '运行记录建立时刻，产品等待期限从这里起算';
COMMENT ON COLUMN purge_run.started_at IS '本次运行开始时刻';
COMMENT ON COLUMN purge_run.stage_started_at IS '当前阶段开始时刻';
COMMENT ON COLUMN purge_run.completed_at IS '本次运行完成时刻';
COMMENT ON COLUMN purge_run.finalized_at IS '设备行物理删除时间';
COMMENT ON COLUMN purge_run.revision IS '状态变更版本';
CREATE INDEX IF NOT EXISTS idx_purge_run_open_next_action_at ON purge_run(next_action_at) WHERE state <> 'completed';
CREATE INDEX IF NOT EXISTS idx_purge_run_completed_at ON purge_run(completed_at) WHERE state = 'completed';
CREATE UNIQUE INDEX IF NOT EXISTS uk_purge_run_product_id ON purge_run(product_id) WHERE scope='product';
CREATE UNIQUE INDEX IF NOT EXISTS uk_purge_run_open_tenant_id ON purge_run(tenant_id)
    WHERE scope='tenant' AND state <> 'completed';

CREATE TABLE IF NOT EXISTS purge_receipt (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    purge_id uuid NOT NULL,
    round integer NOT NULL,
    participant text NOT NULL,
    stage smallint NOT NULL,
    state text NOT NULL DEFAULT 'pending',
    items jsonb NOT NULL DEFAULT '[]',
    zero_deletion_verified boolean NOT NULL DEFAULT false,
    error_reason text NOT NULL DEFAULT '',
    reported_at timestamptz,
    completed_at timestamptz,
    CONSTRAINT pk_purge_receipt PRIMARY KEY (id),
    CONSTRAINT uk_purge_receipt_purge_id_round_participant UNIQUE (purge_id,round,participant),
    CONSTRAINT ck_purge_receipt_progress CHECK (round >= 1 AND stage BETWEEN 1 AND 3),
    CONSTRAINT ck_purge_receipt_state CHECK (
        state IN ('pending','running','verifying','blocked','completed') AND
        (state='completed') = (completed_at IS NOT NULL) AND
        (state='pending') = (reported_at IS NULL) AND
        (NOT zero_deletion_verified OR (state='completed' AND stage < 3))),
    CONSTRAINT ck_purge_receipt_items CHECK (jsonb_typeof(items)='array' AND octet_length(items::text) <= 65536),
    CONSTRAINT ck_purge_receipt_reason CHECK (octet_length(error_reason) <= 63)
);
COMMENT ON TABLE purge_receipt IS '基础设施表，一次清理中每轮每个参与方各一份回执';
COMMENT ON COLUMN purge_receipt.id IS '回执编号';
COMMENT ON COLUMN purge_receipt.tenant_id IS '清理目标租户编号';
COMMENT ON COLUMN purge_receipt.purge_id IS '清理编号';
COMMENT ON COLUMN purge_receipt.round IS '回执所属轮次';
COMMENT ON COLUMN purge_receipt.participant IS '参与方服务名';
COMMENT ON COLUMN purge_receipt.stage IS '执行阶段';
COMMENT ON COLUMN purge_receipt.state IS '参与方当前进度';
COMMENT ON COLUMN purge_receipt.items IS '逐项处置结果与计数下限';
COMMENT ON COLUMN purge_receipt.zero_deletion_verified IS '参与方明确核实本轮未尝试删除且无残留';
COMMENT ON COLUMN purge_receipt.error_reason IS '受阻原因';
COMMENT ON COLUMN purge_receipt.reported_at IS '最近一次接受回执的时刻';
COMMENT ON COLUMN purge_receipt.completed_at IS '完成回执冻结时刻';
