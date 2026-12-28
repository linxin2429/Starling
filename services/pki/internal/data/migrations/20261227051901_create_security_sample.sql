-- +goose Up
CREATE TABLE security_sample (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    kind              text NOT NULL,
    scope             text NOT NULL,
    subject_id        uuid NOT NULL,
    window_start      timestamptz NOT NULL,
    window_end        timestamptz NOT NULL,
    value             bigint,
    limit_value       bigint,
    complete          boolean NOT NULL,
    resolved          boolean NOT NULL,
    event_id          uuid NOT NULL,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_security_sample PRIMARY KEY (id),
    CONSTRAINT ck_security_sample_window CHECK (window_start < window_end),
    CONSTRAINT ck_security_sample_value CHECK (complete AND resolved = (value IS NULL)),
    CONSTRAINT ck_security_sample_source CHECK (kind='CERT_EXPIRING' AND scope='LEAF' AND limit_value IS NULL)
);

CREATE UNIQUE INDEX uk_security_sample_window ON security_sample (tenant_id, kind, scope, subject_id, window_end);
CREATE UNIQUE INDEX uk_security_sample_terminal ON security_sample (tenant_id, subject_id) WHERE resolved;
CREATE UNIQUE INDEX uk_security_sample_day
    ON security_sample (tenant_id, subject_id, ((window_end AT TIME ZONE 'UTC')::date)) WHERE NOT resolved;
CREATE INDEX idx_security_sample_latest ON security_sample (tenant_id, subject_id, window_end DESC) WHERE NOT resolved;
CREATE INDEX idx_security_sample_end ON security_sample (tenant_id, window_end);
CREATE UNIQUE INDEX uk_security_sample_event ON security_sample (tenant_id, event_id);

COMMENT ON TABLE security_sample IS '租户安全样本，与规范 DomainEvent 同一事务登记';
COMMENT ON COLUMN security_sample.id IS '行主键 UUIDv7';
COMMENT ON COLUMN security_sample.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN security_sample.kind IS '名称固定的样本类型';
COMMENT ON COLUMN security_sample.scope IS '指标来源范围';
COMMENT ON COLUMN security_sample.subject_id IS '租户叶证书 ID';
COMMENT ON COLUMN security_sample.window_start IS '窗口起点（UTC）';
COMMENT ON COLUMN security_sample.window_end IS '窗口终点（UTC）及排序依据';
COMMENT ON COLUMN security_sample.value IS '叶证书剩余秒数，解除时可为空';
COMMENT ON COLUMN security_sample.limit_value IS '适用时填写正的配额上限';
COMMENT ON COLUMN security_sample.complete IS '能否确认覆盖完整';
COMMENT ON COLUMN security_sample.resolved IS '是否已权威解除';
COMMENT ON COLUMN security_sample.event_id IS '配套 outbox 事实 ID';
COMMENT ON COLUMN security_sample.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN security_sample.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN security_sample.created_by IS '创建主体';
COMMENT ON COLUMN security_sample.updated_by IS '最后更新主体';

ALTER TABLE security_sample ENABLE ROW LEVEL SECURITY;
ALTER TABLE security_sample FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_security_sample_tenant ON security_sample
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境，生产禁止执行 down（PG-50）。
DROP TABLE IF EXISTS security_sample;
