-- +goose Up
CREATE TABLE ota_device_module (
    id             uuid        NOT NULL,
    tenant_id      uuid        NOT NULL,
    device_id      uuid        NOT NULL,
    product_id     uuid        NOT NULL,
    module         text        NOT NULL,
    version        text        NOT NULL DEFAULT '',
    version_epoch  bigint      NOT NULL,
    version_time   timestamptz NOT NULL,
    version_mid    uuid        NOT NULL,
    revision       bigint      NOT NULL DEFAULT 0,
    phase          text        NOT NULL DEFAULT 'idle',
    job_id         uuid,
    execution_id   uuid,
    -- UpgradeItem.attempt 和 CHECK 都限定为 1～6，按 OTA §8.4 使用 integer。
    -- squawk-ignore prefer-bigint-over-int
    attempt        integer,
    package_id     uuid,
    source_version text,
    target_version text,
    is_diff        boolean,
    prepared_at    timestamptz,
    deadline_at    timestamptz,
    started_at     timestamptz,
    -- 进度及错误码由 CHECK 限定在 -4～100，按 OTA §8.4 使用 smallint。
    -- squawk-ignore prefer-bigint-over-smallint
    step           smallint,
    step_epoch     bigint,
    step_time      timestamptz,
    step_mid       uuid,
    outcome        text,
    settled_at     timestamptz,
    error_reason   text        NOT NULL DEFAULT '',
    error_detail   text        NOT NULL DEFAULT '',
    report_version bigint      NOT NULL DEFAULT 0,
    report_due_at  timestamptz,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text        NOT NULL,
    updated_by     text        NOT NULL,
    CONSTRAINT pk_ota_device_module PRIMARY KEY (id),
    CONSTRAINT ck_ota_device_module_module CHECK (module COLLATE "C" ~ '^[A-Za-z0-9._-]{1,64}$'),
    CONSTRAINT ck_ota_device_module_version CHECK (version COLLATE "C" ~ '^[!-~]{0,64}$'),
    CONSTRAINT ck_ota_device_module_revision CHECK (revision >= 0 AND report_version >= 0),
    CONSTRAINT ck_ota_device_module_phase CHECK (phase IN ('idle', 'prepared', 'upgrading', 'settled')),
    CONSTRAINT ck_ota_device_module_claim CHECK (
        num_nonnulls(job_id, execution_id, attempt, package_id, source_version, target_version, is_diff,
            prepared_at, deadline_at) = CASE WHEN phase = 'idle' THEN 0 ELSE 9 END),
    CONSTRAINT ck_ota_device_module_attempt CHECK (attempt BETWEEN 1 AND 6),
    CONSTRAINT ck_ota_device_module_versions CHECK (phase = 'idle' OR (source_version COLLATE "C" ~ '^[!-~]{1,64}$'
        AND target_version COLLATE "C" ~ '^[!-~]{1,64}$' AND source_version <> target_version)),
    CONSTRAINT ck_ota_device_module_started CHECK (phase = 'settled' OR (phase = 'upgrading') = (started_at IS NOT NULL)),
    CONSTRAINT ck_ota_device_module_step CHECK (
        num_nonnulls(step, step_epoch, step_time, step_mid) IN (0, 4)
        AND (step IS NULL OR (phase IN ('upgrading', 'settled') AND step BETWEEN 1 AND 100)
             OR (phase = 'settled' AND outcome = 'failed' AND step BETWEEN -4 AND -1))),
    CONSTRAINT ck_ota_device_module_outcome CHECK (
        (phase = 'settled') = (settled_at IS NOT NULL) AND (phase = 'settled') = (outcome IS NOT NULL)
        AND (outcome IS NULL OR outcome IN ('succeeded', 'failed'))),
    CONSTRAINT ck_ota_device_module_error CHECK (octet_length(error_detail) <= 256
        AND (outcome IS NOT DISTINCT FROM 'failed') = (error_reason <> '')
        AND error_reason IN ('', 'VERSION_NOT_APPLIED', 'SOURCE_VERSION_CHANGED', 'DEVICE_REPORTED_FAILURE',
            'DOWNLOAD_FAILED', 'VERIFY_FAILED', 'BURN_FAILED')),
    CONSTRAINT ck_ota_device_module_report CHECK (report_due_at IS NULL OR phase IN ('upgrading', 'settled'))
) WITH (fillfactor = 80);

CREATE UNIQUE INDEX uk_ota_device_module_tenant_id_device_id_module ON ota_device_module (tenant_id, device_id, module);
CREATE INDEX idx_ota_device_module_tenant_id_product_id ON ota_device_module (tenant_id, product_id);
CREATE INDEX idx_ota_device_module_tenant_id_job_id ON ota_device_module (tenant_id, job_id, device_id) WHERE job_id IS NOT NULL;
CREATE INDEX idx_ota_device_module_tenant_id_package_id ON ota_device_module (tenant_id, package_id) WHERE package_id IS NOT NULL;
CREATE INDEX idx_ota_device_module_report_due_at ON ota_device_module (report_due_at) WHERE report_due_at IS NOT NULL;

COMMENT ON TABLE ota_device_module IS '设备固件模块的版本事实、唯一升级占用与待回报判定';
COMMENT ON COLUMN ota_device_module.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN ota_device_module.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN ota_device_module.device_id IS '设备 ID';
COMMENT ON COLUMN ota_device_module.product_id IS '设备所属产品 ID';
COMMENT ON COLUMN ota_device_module.module IS '固件模块名';
COMMENT ON COLUMN ota_device_module.version IS '最近一次有效上报的版本，首次建行事务内可为空串';
COMMENT ON COLUMN ota_device_module.version_epoch IS '版本上报次序键的会话代';
COMMENT ON COLUMN ota_device_module.version_time IS '版本上报次序键的接收时间';
COMMENT ON COLUMN ota_device_module.version_mid IS '版本上报次序键的消息 ID';
COMMENT ON COLUMN ota_device_module.revision IS '版本变化或占用结束时递增的归档版本';
COMMENT ON COLUMN ota_device_module.phase IS '模块占用阶段，idle、prepared、upgrading 或 settled';
COMMENT ON COLUMN ota_device_module.job_id IS '占用模块的任务 ID';
COMMENT ON COLUMN ota_device_module.execution_id IS '占用模块的执行 ID';
COMMENT ON COLUMN ota_device_module.attempt IS '当前执行的尝试序号，从 1 开始';
COMMENT ON COLUMN ota_device_module.package_id IS '本次尝试的升级包 ID';
COMMENT ON COLUMN ota_device_module.source_version IS '准备升级时的版本';
COMMENT ON COLUMN ota_device_module.target_version IS '目标版本';
COMMENT ON COLUMN ota_device_module.is_diff IS '是否使用差分包';
COMMENT ON COLUMN ota_device_module.prepared_at IS '准备升级的时间';
COMMENT ON COLUMN ota_device_module.deadline_at IS '本次尝试的占用截止时间';
COMMENT ON COLUMN ota_device_module.started_at IS '首次收到进度或设备成功查询的时间';
COMMENT ON COLUMN ota_device_module.step IS '最后一次有效进度，1 至 100 表示百分比，负数表示失败';
COMMENT ON COLUMN ota_device_module.step_epoch IS '进度上报次序键的会话代';
COMMENT ON COLUMN ota_device_module.step_time IS '进度上报次序键的接收时间';
COMMENT ON COLUMN ota_device_module.step_mid IS '进度上报次序键的消息 ID';
COMMENT ON COLUMN ota_device_module.outcome IS '升级判定，succeeded 或 failed';
COMMENT ON COLUMN ota_device_module.settled_at IS '首次判定结果的时间';
COMMENT ON COLUMN ota_device_module.error_reason IS '升级失败的原因码';
COMMENT ON COLUMN ota_device_module.error_detail IS '设备上报的说明，最多 256 字节';
COMMENT ON COLUMN ota_device_module.report_version IS '待回报内容版本，防止迟到应答清除新判定';
COMMENT ON COLUMN ota_device_module.report_due_at IS '下次向 command 回报的时间，空值表示无需回报';
COMMENT ON COLUMN ota_device_module.created_at IS '创建时间';
COMMENT ON COLUMN ota_device_module.updated_at IS '最后更新时间';
COMMENT ON COLUMN ota_device_module.created_by IS '创建主体';
COMMENT ON COLUMN ota_device_module.updated_by IS '最后更新主体';

ALTER TABLE ota_device_module ENABLE ROW LEVEL SECURITY;
ALTER TABLE ota_device_module FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_ota_device_module_tenant ON ota_device_module
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地和测试环境。
DROP TABLE IF EXISTS ota_device_module;
