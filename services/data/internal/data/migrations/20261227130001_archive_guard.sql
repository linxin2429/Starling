-- +goose Up
CREATE TABLE data_archive_guard (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    archive_db text NOT NULL,
    revision bigint NOT NULL DEFAULT 1,
    recovering boolean NOT NULL DEFAULT false,
    trusted_from timestamptz NOT NULL DEFAULT date_trunc('milliseconds', now()),
    db_timeline text NOT NULL DEFAULT left(pg_walfile_name(pg_current_wal_lsn()),8),
    request_id uuid,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_data_archive_guard PRIMARY KEY (id),
    CONSTRAINT ck_data_archive_guard_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64),
    CONSTRAINT ck_data_archive_guard_version CHECK (revision>0 AND db_timeline ~ '^[A-F0-9]{8}$'),
    CONSTRAINT ck_data_archive_guard_db CHECK (archive_db='iot_ops' AND
        tenant_id='00000000-0000-7000-8000-000000000001'::uuid),
    CONSTRAINT ck_data_archive_guard_time CHECK (trusted_from=date_trunc('milliseconds',trusted_from)
        AND trusted_from<=updated_at)
);
CREATE UNIQUE INDEX uk_data_archive_guard_db ON data_archive_guard (tenant_id,archive_db);
COMMENT ON TABLE data_archive_guard IS '规则执行归档核销可信边界，平台租户持有，恢复时强制停止缺失判断';
COMMENT ON COLUMN data_archive_guard.id IS '归档库登记 ID（UUIDv7）';
COMMENT ON COLUMN data_archive_guard.tenant_id IS '固定为平台租户，不含业务租户内容';
COMMENT ON COLUMN data_archive_guard.archive_db IS '经核实的固定归档库名';
COMMENT ON COLUMN data_archive_guard.revision IS '每次进入、离开恢复或重建时严格递增的修订';
COMMENT ON COLUMN data_archive_guard.recovering IS '恢复期间禁止核销，不能由空查询推断消息丢失';
COMMENT ON COLUMN data_archive_guard.trusted_from IS '经运维核验的归档留存起点，UTC 毫秒，闭区间';
COMMENT ON COLUMN data_archive_guard.db_timeline IS '最近一次核准归档证明时的 PostgreSQL 主库时间线';
COMMENT ON COLUMN data_archive_guard.request_id IS '最后一次操作的请求号（UUIDv4），初装时为空';
COMMENT ON COLUMN data_archive_guard.created_at IS '登记时间';
COMMENT ON COLUMN data_archive_guard.updated_at IS '状态最后变更时间';
COMMENT ON COLUMN data_archive_guard.created_by IS '创建主体';
COMMENT ON COLUMN data_archive_guard.updated_by IS '最后更新主体';
ALTER TABLE data_archive_guard ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_archive_guard FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_archive_guard_tenant ON data_archive_guard
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅供开发、测试环境回退。
DROP TABLE IF EXISTS data_archive_guard;
