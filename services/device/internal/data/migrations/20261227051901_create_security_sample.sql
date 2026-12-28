-- +goose Up
CREATE TABLE device_security_window (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    boot_id           uuid NOT NULL,
    window_start      timestamptz NOT NULL,
    window_end        timestamptz NOT NULL,
    request_id        uuid NOT NULL,
    request_digest    bytea NOT NULL,
    auth_failures     bigint NOT NULL,
    short_sessions    bigint NOT NULL,
    complete          boolean NOT NULL,
    retired           boolean NOT NULL DEFAULT false,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_device_security_window PRIMARY KEY (id),
    CONSTRAINT ck_device_security_window_window CHECK (window_end = window_start + interval '1 minute'
        AND window_start = date_trunc('minute', window_start, 'UTC')),
    CONSTRAINT ck_device_security_window_digest CHECK (octet_length(request_digest) = 32),
    CONSTRAINT ck_device_security_window_retired CHECK (NOT retired OR (complete AND auth_failures = 0 AND short_sessions = 0)),
    CONSTRAINT ck_device_security_window_counts CHECK (auth_failures >= 0 AND short_sessions >= 0)
);

CREATE UNIQUE INDEX uk_device_security_window_boot ON device_security_window (tenant_id, boot_id, window_start);
CREATE UNIQUE INDEX uk_device_security_window_request ON device_security_window (tenant_id, request_id);
CREATE INDEX idx_device_security_window_end ON device_security_window (tenant_id, window_end);
CREATE INDEX idx_device_security_window_expiry ON device_security_window (window_end, tenant_id);

COMMENT ON TABLE device_security_window IS 'connector 启动实例按租户上报的不可变分钟计数';
COMMENT ON COLUMN device_security_window.id IS '行主键 UUIDv7';
COMMENT ON COLUMN device_security_window.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_security_window.boot_id IS 'connector 启动实例标识';
COMMENT ON COLUMN device_security_window.window_start IS 'UTC 分钟起点，含';
COMMENT ON COLUMN device_security_window.window_end IS 'UTC 分钟终点，不含';
COMMENT ON COLUMN device_security_window.request_id IS '封桶时的 UUIDv4 幂等键';
COMMENT ON COLUMN device_security_window.request_digest IS '不可变请求的 SHA-256 摘要';
COMMENT ON COLUMN device_security_window.auth_failures IS '可信租户 MQTT 认证失败数';
COMMENT ON COLUMN device_security_window.short_sessions IS '认证后 30 秒内异常断开的会话数';
COMMENT ON COLUMN device_security_window.complete IS '本实例是否能确认整分钟覆盖';
COMMENT ON COLUMN device_security_window.retired IS '该实例连续五个完整零桶且已无活动，下一桶重建基线';
COMMENT ON COLUMN device_security_window.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_security_window.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN device_security_window.created_by IS '创建主体';
COMMENT ON COLUMN device_security_window.updated_by IS '最后更新主体';

ALTER TABLE device_security_window ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_security_window FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_security_window_tenant ON device_security_window
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE device_security_source (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    boot_id           uuid NOT NULL,
    last_end          timestamptz NOT NULL,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_device_security_source PRIMARY KEY (id),
    CONSTRAINT ck_device_security_source_end CHECK (last_end = date_trunc('minute', last_end, 'UTC'))
);
CREATE UNIQUE INDEX uk_device_security_source_boot ON device_security_source (tenant_id, boot_id);

COMMENT ON TABLE device_security_source IS '尚未确认退场的 MQTT 采样实例，清理计数后仍保留缺口证据';
COMMENT ON COLUMN device_security_source.id IS '行主键 UUIDv7';
COMMENT ON COLUMN device_security_source.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_security_source.boot_id IS 'connector 启动实例标识';
COMMENT ON COLUMN device_security_source.last_end IS '最近一次接管窗口的 UTC 终点';
COMMENT ON COLUMN device_security_source.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_security_source.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN device_security_source.created_by IS '创建主体';
COMMENT ON COLUMN device_security_source.updated_by IS '最后更新主体';

ALTER TABLE device_security_source ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_security_source FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_security_source_tenant ON device_security_source
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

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
    CONSTRAINT ck_security_sample_limit CHECK (limit_value IS NULL OR limit_value > 0),
    CONSTRAINT ck_security_sample_source CHECK (subject_id = tenant_id AND NOT resolved AND value >= 0 AND
        ((kind IN ('AUTH_FAILURE','CONNECTION_FLAP') AND scope = 'MQTT' AND limit_value IS NULL)
        OR (kind = 'QUOTA_NEAR_LIMIT' AND scope = 'DEVICE_COUNT' AND limit_value IS NOT NULL)))
);

CREATE UNIQUE INDEX uk_security_sample_window ON security_sample (tenant_id, kind, scope, subject_id, window_end);
CREATE INDEX idx_security_sample_end ON security_sample (tenant_id, window_end);
CREATE INDEX idx_security_sample_expiry ON security_sample (window_end, tenant_id);
CREATE UNIQUE INDEX uk_security_sample_event ON security_sample (tenant_id, event_id);

COMMENT ON TABLE security_sample IS '租户安全样本，与规范 DomainEvent 同一事务登记';
COMMENT ON COLUMN security_sample.id IS '行主键 UUIDv7';
COMMENT ON COLUMN security_sample.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN security_sample.kind IS '名称固定的样本类型';
COMMENT ON COLUMN security_sample.scope IS '指标来源范围';
COMMENT ON COLUMN security_sample.subject_id IS '采样对象，设备服务取租户 ID';
COMMENT ON COLUMN security_sample.window_start IS '窗口起点（UTC）';
COMMENT ON COLUMN security_sample.window_end IS '窗口终点（UTC）及排序依据';
COMMENT ON COLUMN security_sample.value IS '可信计数，缺失不能推导恢复';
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
DROP TABLE IF EXISTS device_security_source;
DROP TABLE IF EXISTS device_security_window;
