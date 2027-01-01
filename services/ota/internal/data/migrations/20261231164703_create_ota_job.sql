-- +goose Up
CREATE TABLE ota_job (
    id                 uuid        NOT NULL,
    tenant_id          uuid        NOT NULL,
    package_id         uuid        NOT NULL,
    purpose            text        NOT NULL,
    state              text        NOT NULL DEFAULT 'active',
    job_revision       bigint      NOT NULL DEFAULT 0,
    download_protocol  text,
    -- 下载时限由 CHECK 限定为 3600～601200 秒，按 OTA §8.3 使用 integer。
    -- squawk-ignore prefer-bigint-over-int
    url_ttl_seconds    integer,
    ext_data           jsonb       NOT NULL DEFAULT '{}',
    release_pending    boolean     NOT NULL DEFAULT false,
    ended_at           timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    created_by         text        NOT NULL,
    updated_by         text        NOT NULL,
    CONSTRAINT pk_ota_job PRIMARY KEY (id),
    CONSTRAINT ck_ota_job_purpose CHECK (purpose IN ('deploy', 'verify')),
    CONSTRAINT ck_ota_job_state CHECK (state IN ('active', 'ended')
        AND (state = 'ended') = (ended_at IS NOT NULL) AND (NOT release_pending OR state = 'ended')),
    CONSTRAINT ck_ota_job_revision CHECK (job_revision >= 0),
    CONSTRAINT ck_ota_job_download CHECK ((download_protocol IS NULL AND url_ttl_seconds IS NULL)
        OR (download_protocol IS NOT NULL AND url_ttl_seconds IS NOT NULL
            AND download_protocol IN ('https', 'mqtt') AND url_ttl_seconds BETWEEN 3600 AND 601200)),
    -- 4 KiB 限额按 RPC 原文字节数校验，jsonb 输出会改变空白和数字格式。
    CONSTRAINT ck_ota_job_ext_data CHECK (jsonb_typeof(ext_data) = 'object')
);

CREATE INDEX idx_ota_job_tenant_id_package_id ON ota_job (tenant_id, package_id);
CREATE INDEX idx_ota_job_release_pending ON ota_job (ended_at) WHERE release_pending;
CREATE INDEX idx_ota_job_ended_at ON ota_job (ended_at) WHERE state = 'ended';

COMMENT ON TABLE ota_job IS '升级任务的包引用、下发参数与释放标记，执行状态由 command 管理';
COMMENT ON COLUMN ota_job.id IS 'command 的 Job ID';
COMMENT ON COLUMN ota_job.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN ota_job.package_id IS '引用的升级包 ID';
COMMENT ON COLUMN ota_job.purpose IS '用途，deploy 为批量部署，verify 为测试设备验证';
COMMENT ON COLUMN ota_job.state IS '任务是否已结束，取 active 或 ended';
COMMENT ON COLUMN ota_job.job_revision IS '已处理的任务事件版本，0 表示未收到事件';
COMMENT ON COLUMN ota_job.download_protocol IS '首次准备升级时确定的下载协议，https 或 mqtt';
COMMENT ON COLUMN ota_job.url_ttl_seconds IS '下载地址有效秒数';
COMMENT ON COLUMN ota_job.ext_data IS '下发给设备的扩展参数';
COMMENT ON COLUMN ota_job.release_pending IS '任务结束后是否待释放占用';
COMMENT ON COLUMN ota_job.ended_at IS '任务结束时间，保留期起点';
COMMENT ON COLUMN ota_job.created_at IS '创建时间';
COMMENT ON COLUMN ota_job.updated_at IS '最后更新时间';
COMMENT ON COLUMN ota_job.created_by IS '创建主体';
COMMENT ON COLUMN ota_job.updated_by IS '最后更新主体';

ALTER TABLE ota_job ENABLE ROW LEVEL SECURITY;
ALTER TABLE ota_job FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_ota_job_tenant ON ota_job
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地和测试环境。
DROP TABLE IF EXISTS ota_job;
