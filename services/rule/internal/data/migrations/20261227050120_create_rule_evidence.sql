-- 受理、诊断和幂等映射。凭据与外部调用原文不能进入诊断。
-- +goose Up
CREATE TABLE rule_request (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    method                    text NOT NULL,
    request_id                uuid NOT NULL,
    request_hash              bytea NOT NULL,
    response                  bytea NOT NULL,
    expires_at                timestamptz NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_request PRIMARY KEY (id),
    CONSTRAINT ck_rule_request_digest CHECK (octet_length(request_hash) = 32)
);

CREATE UNIQUE INDEX uk_rule_request_identity ON rule_request (tenant_id, method, request_id);
CREATE INDEX idx_rule_request_expires ON rule_request (tenant_id, expires_at, id);

COMMENT ON TABLE rule_request IS '幂等请求与原始非敏感结果（租户级，强制 RLS）';
COMMENT ON COLUMN rule_request.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_request.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_request.method IS '方法全名';
COMMENT ON COLUMN rule_request.request_id IS '调用方生成的 UUIDv4';
COMMENT ON COLUMN rule_request.request_hash IS '忽略请求 ID 后的确定性摘要';
COMMENT ON COLUMN rule_request.response IS '可回放的首个结果，无秘密原文';
COMMENT ON COLUMN rule_request.expires_at IS '幂等窗口截止';
COMMENT ON COLUMN rule_request.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_request.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_request.created_by IS '创建主体';
COMMENT ON COLUMN rule_request.updated_by IS '最近更新主体';

ALTER TABLE rule_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_request_tenant ON rule_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_webhook_input (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    binding_id                uuid NOT NULL,
    version_id                uuid NOT NULL,
    actor_id                  uuid NOT NULL,
    source_event_id           uuid NOT NULL,
    binding_revision          bigint NOT NULL,
    input_hash                bytea NOT NULL,
    grant_snapshot            bytea NOT NULL,
    accepted_at               timestamptz NOT NULL,
    execution_id              uuid,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_webhook_input PRIMARY KEY (id),
    CONSTRAINT ck_rule_webhook_input_digest CHECK (octet_length(input_hash) = 32)
);

CREATE UNIQUE INDEX uk_rule_webhook_input_event ON rule_webhook_input (tenant_id, actor_id, rule_id, source_event_id);
CREATE INDEX idx_rule_webhook_input_accepted ON rule_webhook_input (tenant_id, accepted_at, id);
CREATE INDEX idx_rule_webhook_input_binding ON rule_webhook_input (tenant_id, binding_id, id);
CREATE INDEX idx_rule_webhook_input_rule ON rule_webhook_input (tenant_id, rule_id, id);
CREATE INDEX idx_rule_webhook_input_version ON rule_webhook_input (tenant_id, version_id, id);
CREATE INDEX idx_rule_webhook_input_execution ON rule_webhook_input (tenant_id, execution_id);

COMMENT ON TABLE rule_webhook_input IS '签名及手动入口的业务幂等键与受理快照（租户级，强制 RLS）';
COMMENT ON COLUMN rule_webhook_input.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_webhook_input.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_webhook_input.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_webhook_input.binding_id IS '所属绑定 UUID';
COMMENT ON COLUMN rule_webhook_input.version_id IS '逻辑版本 UUID';
COMMENT ON COLUMN rule_webhook_input.actor_id IS '原始应用或用户';
COMMENT ON COLUMN rule_webhook_input.source_event_id IS '业务事件 ID，手动入口使用请求 ID';
COMMENT ON COLUMN rule_webhook_input.binding_revision IS '受理时的绑定修订';
COMMENT ON COLUMN rule_webhook_input.input_hash IS '原始输入和入口标识摘要';
COMMENT ON COLUMN rule_webhook_input.grant_snapshot IS '授权人及三代次，不含令牌';
COMMENT ON COLUMN rule_webhook_input.accepted_at IS '服务端受理时刻';
COMMENT ON COLUMN rule_webhook_input.execution_id IS '已受理执行 UUID';
COMMENT ON COLUMN rule_webhook_input.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_webhook_input.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_webhook_input.created_by IS '创建主体';
COMMENT ON COLUMN rule_webhook_input.updated_by IS '最近更新主体';

ALTER TABLE rule_webhook_input ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_webhook_input FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_webhook_input_tenant ON rule_webhook_input
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_diagnostic (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    binding_id                uuid NOT NULL,
    version_id                uuid NOT NULL,
    device_id                 uuid NOT NULL,
    expires_at                timestamptz NOT NULL,
    max_records               bigint NOT NULL,
    used_records              bigint NOT NULL,
    used_bytes                bigint NOT NULL,
    deleted_at                timestamptz,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_diagnostic PRIMARY KEY (id),
    CONSTRAINT ck_rule_diagnostic_records CHECK (max_records BETWEEN 1 AND 1000 AND used_records BETWEEN 0 AND max_records),
    CONSTRAINT ck_rule_diagnostic_size CHECK (used_bytes BETWEEN 0 AND 1048576)
);

CREATE INDEX idx_rule_diagnostic_rule ON rule_diagnostic (tenant_id, rule_id, created_at, id);
CREATE INDEX idx_rule_diagnostic_device ON rule_diagnostic (tenant_id, device_id, expires_at);
CREATE INDEX idx_rule_diagnostic_active ON rule_diagnostic (tenant_id, binding_id, device_id, expires_at);
CREATE INDEX idx_rule_diagnostic_version ON rule_diagnostic (tenant_id, version_id, id);

COMMENT ON TABLE rule_diagnostic IS '受控诊断会话，按设备和版本隔离（租户级，强制 RLS）';
COMMENT ON COLUMN rule_diagnostic.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_diagnostic.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_diagnostic.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_diagnostic.binding_id IS '所属绑定 UUID';
COMMENT ON COLUMN rule_diagnostic.version_id IS '逻辑版本 UUID';
COMMENT ON COLUMN rule_diagnostic.device_id IS '单台设备';
COMMENT ON COLUMN rule_diagnostic.expires_at IS '授权截止时刻';
COMMENT ON COLUMN rule_diagnostic.max_records IS '诊断样本上限';
COMMENT ON COLUMN rule_diagnostic.used_records IS '已记录条数';
COMMENT ON COLUMN rule_diagnostic.used_bytes IS '已保存的诊断字节数';
COMMENT ON COLUMN rule_diagnostic.deleted_at IS '提前关闭时间';
COMMENT ON COLUMN rule_diagnostic.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_diagnostic.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_diagnostic.created_by IS '创建主体';
COMMENT ON COLUMN rule_diagnostic.updated_by IS '最近更新主体';

ALTER TABLE rule_diagnostic ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_diagnostic FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_diagnostic_tenant ON rule_diagnostic
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_diagnostic_event (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    diagnostic_id             uuid NOT NULL,
    execution_id              uuid NOT NULL,
    trace                     bytea NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_diagnostic_event PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_rule_diagnostic_event_trace ON rule_diagnostic_event (tenant_id, diagnostic_id, created_at, id);
CREATE INDEX idx_rule_diagnostic_event_execution ON rule_diagnostic_event (tenant_id, execution_id, created_at);

COMMENT ON TABLE rule_diagnostic_event IS '脱敏节点执行的诊断样本（租户级，强制 RLS）';
COMMENT ON COLUMN rule_diagnostic_event.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_diagnostic_event.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_diagnostic_event.diagnostic_id IS '诊断会话 UUID';
COMMENT ON COLUMN rule_diagnostic_event.execution_id IS '原执行 UUID';
COMMENT ON COLUMN rule_diagnostic_event.trace IS '节点标识、路径和判定原因，不含输入与外部回证原文';
COMMENT ON COLUMN rule_diagnostic_event.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_diagnostic_event.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_diagnostic_event.created_by IS '创建主体';
COMMENT ON COLUMN rule_diagnostic_event.updated_by IS '最近更新主体';

ALTER TABLE rule_diagnostic_event ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_diagnostic_event FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_diagnostic_event_tenant ON rule_diagnostic_event
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地及测试环境。生产只前滚。
DROP TABLE IF EXISTS rule_diagnostic_event;
DROP TABLE IF EXISTS rule_diagnostic;
DROP TABLE IF EXISTS rule_webhook_input;
DROP TABLE IF EXISTS rule_request;
