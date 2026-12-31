-- +goose Up
CREATE TABLE user_import_row (
    id             uuid        NOT NULL,
    tenant_id      uuid        NOT NULL,
    task_id        uuid        NOT NULL,
    -- 导入文件最多一万行，行号沿用导入契约。
    -- squawk-ignore prefer-bigint-over-int
    line_no        integer     NOT NULL,
    username       text        NOT NULL,
    payload_cipher bytea       NOT NULL,
    -- DEK 版本沿用 tenant_data_key.version。
    -- squawk-ignore prefer-bigint-over-int
    key_version    integer     NOT NULL,
    state          text        NOT NULL,
    reason         text        NOT NULL DEFAULT '',
    user_id        uuid,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text        NOT NULL,
    updated_by     text        NOT NULL,
    CONSTRAINT pk_user_import_row PRIMARY KEY (id),
    CONSTRAINT ck_user_import_row_line_no CHECK (line_no > 0),
    CONSTRAINT ck_user_import_row_username CHECK (char_length(username) <= 128),
    CONSTRAINT ck_user_import_row_key_version CHECK (key_version >= 1),
    CONSTRAINT ck_user_import_row_state CHECK (state IN ('pending', 'invalid', 'created', 'failed')),
    CONSTRAINT ck_user_import_row_reason CHECK (char_length(reason) <= 64)
);
CREATE UNIQUE INDEX uk_user_import_row_task_line ON user_import_row (tenant_id, task_id, line_no);
CREATE INDEX idx_user_import_row_pending ON user_import_row (tenant_id, task_id, line_no) WHERE state = 'pending';
COMMENT ON TABLE user_import_row IS '用户导入暂存行，任务结束即清除';
COMMENT ON COLUMN user_import_row.id IS '行 ID（UUIDv7）';
COMMENT ON COLUMN user_import_row.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN user_import_row.task_id IS '用户导入任务 ID';
COMMENT ON COLUMN user_import_row.line_no IS '文件行号，从 1 起';
COMMENT ON COLUMN user_import_row.username IS '待导入的登录名，含非法行的展示值，最多 128 字符';
COMMENT ON COLUMN user_import_row.payload_cipher IS '登录名之外的导入列，JSON 经信封加密';
COMMENT ON COLUMN user_import_row.key_version IS '加密所用的租户 DEK 版本，从 1 起';
COMMENT ON COLUMN user_import_row.state IS '处理状态，pending、invalid、created 或 failed';
COMMENT ON COLUMN user_import_row.reason IS '错误原因，最多 64 字符，无错误时为空串';
COMMENT ON COLUMN user_import_row.user_id IS '创建的用户 ID，未创建时为空';
COMMENT ON COLUMN user_import_row.created_at IS '创建时间';
COMMENT ON COLUMN user_import_row.updated_at IS '最后更新时间';
COMMENT ON COLUMN user_import_row.created_by IS '创建主体';
COMMENT ON COLUMN user_import_row.updated_by IS '最后更新主体';
ALTER TABLE user_import_row ENABLE ROW LEVEL SECURITY;
ALTER TABLE user_import_row FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_user_import_row_tenant ON user_import_row
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE log_seal (
    id             uuid        NOT NULL,
    tenant_id      uuid        NOT NULL,
    log_kind       text        NOT NULL,
    window_start   timestamptz NOT NULL,
    row_count      bigint      NOT NULL,
    digest         bytea       NOT NULL,
    -- 摘要编码版本沿用封口格式中的 32 位整数。
    -- squawk-ignore prefer-bigint-over-int
    format_version integer     NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text        NOT NULL,
    updated_by     text        NOT NULL,
    CONSTRAINT pk_log_seal PRIMARY KEY (id, window_start),
    CONSTRAINT ck_log_seal_log_kind CHECK (log_kind IN ('audit', 'login')),
    CONSTRAINT ck_log_seal_row_count CHECK (row_count > 0),
    CONSTRAINT ck_log_seal_digest CHECK (octet_length(digest) = 32),
    CONSTRAINT ck_log_seal_format_version CHECK (format_version > 0)
) PARTITION BY RANGE (window_start);
CREATE UNIQUE INDEX uk_log_seal_window ON log_seal (tenant_id, log_kind, window_start);
COMMENT ON TABLE log_seal IS '租户日志非空小时窗口的封口摘要，按月分区，只追加';
COMMENT ON COLUMN log_seal.id IS '封口 ID（UUIDv7）';
COMMENT ON COLUMN log_seal.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN log_seal.log_kind IS '日志类别，audit 或 login';
COMMENT ON COLUMN log_seal.window_start IS 'UTC 小时窗口起点，分区键';
COMMENT ON COLUMN log_seal.row_count IS '窗口内的日志行数，至少一行';
COMMENT ON COLUMN log_seal.digest IS '窗口 SHA-256 摘要，32 字节';
COMMENT ON COLUMN log_seal.format_version IS '日志行编码版本，从 1 起';
COMMENT ON COLUMN log_seal.created_at IS '创建时间';
COMMENT ON COLUMN log_seal.updated_at IS '最后更新时间，与创建时间相同';
COMMENT ON COLUMN log_seal.created_by IS '创建主体';
COMMENT ON COLUMN log_seal.updated_by IS '最后更新主体，与创建主体相同';
ALTER TABLE log_seal ENABLE ROW LEVEL SECURITY;
ALTER TABLE log_seal FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_log_seal_tenant ON log_seal
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE log_archive (
    id              uuid        NOT NULL,
    tenant_id       uuid        NOT NULL,
    table_name      text        NOT NULL,
    partition_month text        NOT NULL,
    object_key      text        NOT NULL,
    row_count       bigint      NOT NULL,
    size_bytes      bigint      NOT NULL,
    sha256          bytea       NOT NULL,
    completed_at    timestamptz NOT NULL,
    expire_at       timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    created_by      text        NOT NULL,
    updated_by      text        NOT NULL,
    CONSTRAINT pk_log_archive PRIMARY KEY (id),
    CONSTRAINT ck_log_archive_table_name CHECK (table_name IN ('audit_log', 'login_log')),
    CONSTRAINT ck_log_archive_partition_month CHECK (partition_month ~ '^[0-9]{4}(0[1-9]|1[0-2])$'),
    CONSTRAINT ck_log_archive_object_key CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    CONSTRAINT ck_log_archive_row_count CHECK (row_count >= 0),
    CONSTRAINT ck_log_archive_size_bytes CHECK (size_bytes >= 0),
    CONSTRAINT ck_log_archive_sha256 CHECK (octet_length(sha256) = 32)
);
CREATE UNIQUE INDEX uk_log_archive_object ON log_archive (tenant_id, table_name, partition_month);
CREATE INDEX idx_log_archive_expire ON log_archive (tenant_id, expire_at);
COMMENT ON TABLE log_archive IS '已核实的租户月度日志归档，按到期时间回收';
COMMENT ON COLUMN log_archive.id IS '归档 ID（UUIDv7）';
COMMENT ON COLUMN log_archive.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN log_archive.table_name IS '来源表，audit_log 或 login_log';
COMMENT ON COLUMN log_archive.partition_month IS 'UTC 分区月份，格式 YYYYMM';
COMMENT ON COLUMN log_archive.object_key IS '归档对象在归档桶内的键，1 到 1024 字节';
COMMENT ON COLUMN log_archive.row_count IS '归档日志行数';
COMMENT ON COLUMN log_archive.size_bytes IS '压缩后的对象大小，单位字节';
COMMENT ON COLUMN log_archive.sha256 IS '归档对象 SHA-256 摘要，32 字节';
COMMENT ON COLUMN log_archive.completed_at IS '归档完成时间';
COMMENT ON COLUMN log_archive.expire_at IS '归档保留期结束时间';
COMMENT ON COLUMN log_archive.created_at IS '创建时间';
COMMENT ON COLUMN log_archive.updated_at IS '最后更新时间';
COMMENT ON COLUMN log_archive.created_by IS '创建主体';
COMMENT ON COLUMN log_archive.updated_by IS '最后更新主体';
ALTER TABLE log_archive ENABLE ROW LEVEL SECURITY;
ALTER TABLE log_archive FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_log_archive_tenant ON log_archive
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE seal_manifest (
    id               uuid        NOT NULL,
    window_start     timestamptz NOT NULL,
    object_key       text        NOT NULL,
    sha256           bytea       NOT NULL,
    previous_sha256  bytea,
    -- 清单条数受租户数量与日志种类约束，按第 7 节用 32 位计数。
    -- squawk-ignore prefer-bigint-over-int
    entry_count      integer     NOT NULL,
    retain_until     timestamptz NOT NULL,
    verified_at      timestamptz,
    acknowledged_at  timestamptz,
    acknowledge_note text        NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    created_by       text        NOT NULL,
    updated_by       text        NOT NULL,
    CONSTRAINT pk_seal_manifest PRIMARY KEY (id),
    CONSTRAINT ck_seal_manifest_object_key CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    CONSTRAINT ck_seal_manifest_sha256 CHECK (octet_length(sha256) = 32),
    CONSTRAINT ck_seal_manifest_previous_sha256 CHECK (octet_length(previous_sha256) = 32),
    CONSTRAINT ck_seal_manifest_entry_count CHECK (entry_count >= 0),
    CONSTRAINT ck_seal_manifest_acknowledge_note CHECK (char_length(acknowledge_note) <= 512)
);
CREATE UNIQUE INDEX uk_seal_manifest_window_start ON seal_manifest (window_start);
COMMENT ON TABLE seal_manifest IS '平台级日志封口清单，每小时一份，记录锁定对象的摘要链与复核状态';
COMMENT ON COLUMN seal_manifest.id IS '清单 ID（UUIDv7）';
COMMENT ON COLUMN seal_manifest.window_start IS 'UTC 小时窗口起点';
COMMENT ON COLUMN seal_manifest.object_key IS '清单在锁定桶内的对象键，1 到 1024 字节';
COMMENT ON COLUMN seal_manifest.sha256 IS '本清单的 SHA-256 摘要，32 字节';
COMMENT ON COLUMN seal_manifest.previous_sha256 IS '上份清单的 SHA-256 摘要，32 字节，首份清单为空';
COMMENT ON COLUMN seal_manifest.entry_count IS '清单条数，空窗口为零';
COMMENT ON COLUMN seal_manifest.retain_until IS '清单对象的锁定保留截止时间';
COMMENT ON COLUMN seal_manifest.verified_at IS '最近复核时间，尚未复核时为空';
COMMENT ON COLUMN seal_manifest.acknowledged_at IS '人工确认异常的时间，未确认时为空';
COMMENT ON COLUMN seal_manifest.acknowledge_note IS '人工处理原因，最多 512 字符，未确认时为空串';
COMMENT ON COLUMN seal_manifest.created_at IS '创建时间';
COMMENT ON COLUMN seal_manifest.updated_at IS '最后更新时间';
COMMENT ON COLUMN seal_manifest.created_by IS '创建主体';
COMMENT ON COLUMN seal_manifest.updated_by IS '最后更新主体';

CREATE TABLE platform_stat (
    id          uuid        NOT NULL,
    user_total  bigint      NOT NULL,
    app_total   bigint      NOT NULL,
    computed_at timestamptz NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    created_by  text        NOT NULL,
    updated_by  text        NOT NULL,
    CONSTRAINT pk_platform_stat PRIMARY KEY (id),
    CONSTRAINT ck_platform_stat_user_total CHECK (user_total >= 0),
    CONSTRAINT ck_platform_stat_app_total CHECK (app_total >= 0)
);
CREATE UNIQUE INDEX uk_platform_stat_singleton ON platform_stat ((true));
COMMENT ON TABLE platform_stat IS '平台级用户与应用总数，最多一行';
COMMENT ON COLUMN platform_stat.id IS '统计记录 ID（UUIDv7）';
COMMENT ON COLUMN platform_stat.user_total IS '平台用户数';
COMMENT ON COLUMN platform_stat.app_total IS '平台应用数';
COMMENT ON COLUMN platform_stat.computed_at IS '统计时间';
COMMENT ON COLUMN platform_stat.created_at IS '创建时间';
COMMENT ON COLUMN platform_stat.updated_at IS '最后更新时间';
COMMENT ON COLUMN platform_stat.created_by IS '创建主体';
COMMENT ON COLUMN platform_stat.updated_by IS '最后更新主体';

-- +goose Down
-- 仅限本地和测试。
DROP TABLE IF EXISTS platform_stat;
DROP TABLE IF EXISTS seal_manifest;
DROP TABLE IF EXISTS log_archive;
DROP TABLE IF EXISTS log_seal;
DROP TABLE IF EXISTS user_import_row;
