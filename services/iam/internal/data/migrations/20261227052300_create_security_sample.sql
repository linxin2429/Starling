-- +goose Up
-- P3 安全样本按可信租户、UTC 分钟唯一，与领域事件在同一业务事务内写入。
CREATE TABLE security_sample (
    id           uuid        NOT NULL,
    tenant_id    uuid        NOT NULL,
    kind         text        NOT NULL,
    scope        text        NOT NULL,
    subject_id   uuid        NOT NULL,
    window_start timestamptz NOT NULL,
    window_end   timestamptz NOT NULL,
    value        bigint,
    limit_value  bigint,
    complete     boolean     NOT NULL,
    resolved     boolean     NOT NULL,
    event_id     uuid        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    created_by   text        NOT NULL,
    updated_by   text        NOT NULL,
    CONSTRAINT pk_security_sample PRIMARY KEY (id),
    CONSTRAINT uk_security_sample_window UNIQUE (tenant_id, kind, scope, subject_id, window_end),
    CONSTRAINT uk_security_sample_event UNIQUE (tenant_id, event_id),
    CONSTRAINT ck_security_sample_kind CHECK (kind = 'auth_failure' AND scope = 'iam' AND subject_id = tenant_id),
    CONSTRAINT ck_security_sample_window CHECK (
        window_end = window_start + interval '1 minute' AND date_trunc('minute', window_start) = window_start),
    CONSTRAINT ck_security_sample_value CHECK (
        value >= 0 AND limit_value IS NULL AND NOT resolved AND (NOT complete OR value IS NOT NULL))
);
COMMENT ON TABLE security_sample IS '租户登录失败分钟样本，保留至少 30 天，不保存账号、地址或凭据';
COMMENT ON COLUMN security_sample.id IS '样本 UUIDv7';
COMMENT ON COLUMN security_sample.tenant_id IS '已确认归属的租户';
COMMENT ON COLUMN security_sample.kind IS '安全事件类型，固定 auth_failure';
COMMENT ON COLUMN security_sample.scope IS '来源范围，固定 iam';
COMMENT ON COLUMN security_sample.subject_id IS '统计对象，等于租户 ID';
COMMENT ON COLUMN security_sample.window_start IS 'UTC 分钟起点，含';
COMMENT ON COLUMN security_sample.window_end IS 'UTC 分钟终点，不含';
COMMENT ON COLUMN security_sample.value IS '失败次数，未知时为空';
COMMENT ON COLUMN security_sample.limit_value IS '配额上限，登录失败样本不适用';
COMMENT ON COLUMN security_sample.complete IS '窗口证据是否完整，不完整的样本禁止推导恢复';
COMMENT ON COLUMN security_sample.resolved IS '对象是否已解除，登录失败样本固定为否';
COMMENT ON COLUMN security_sample.event_id IS '同事务写入 outbox 的领域事件 ID';
COMMENT ON COLUMN security_sample.created_at IS '创建时间';
COMMENT ON COLUMN security_sample.updated_at IS '最近更新时间';
COMMENT ON COLUMN security_sample.created_by IS '创建主体';
COMMENT ON COLUMN security_sample.updated_by IS '最近修改主体';

ALTER TABLE security_sample ENABLE ROW LEVEL SECURITY;
ALTER TABLE security_sample FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_security_sample_tenant ON security_sample
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地和测试，生产按 PG-50 只前滚。
DROP TABLE IF EXISTS security_sample;
