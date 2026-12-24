-- 请求幂等映射，保留 24 小时（command 设计第 8.2 节）。
-- +goose Up
CREATE TABLE command_request (
    id                   uuid NOT NULL,
    tenant_id            uuid NOT NULL,
    method               text NOT NULL,
    request_id           uuid NOT NULL,
    request_hash         bytea NOT NULL,
    resource_id          uuid NOT NULL,
    error_reason         text NOT NULL,
    created_at           timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL,
    created_by           text NOT NULL,
    updated_by           text NOT NULL,
    CONSTRAINT pk_command_request PRIMARY KEY (id),
    CONSTRAINT ck_command_request_method CHECK (octet_length(method) BETWEEN 1 AND 64),
    CONSTRAINT ck_command_request_request_hash CHECK (octet_length(request_hash) = 32),
    CONSTRAINT ck_command_request_reason CHECK (octet_length(error_reason) <= 63),
    CONSTRAINT ck_command_request_actor CHECK (octet_length(created_by) <= 128 AND octet_length(updated_by) <= 128)
);

CREATE UNIQUE INDEX uk_command_request ON command_request (tenant_id, method, request_id);
CREATE INDEX idx_command_request_created_at ON command_request (created_at);
CREATE INDEX idx_command_request_tenant_id_resource_id ON command_request (tenant_id, resource_id);

COMMENT ON TABLE command_request IS '请求幂等映射，保留 24 小时（租户级，启用 RLS）';
COMMENT ON COLUMN command_request.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN command_request.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN command_request.method IS '北向方法名';
COMMENT ON COLUMN command_request.request_id IS '调用方指定的请求 ID';
COMMENT ON COLUMN command_request.request_hash IS '忽略请求 ID 的确定性序列化 SHA-256 摘要';
COMMENT ON COLUMN command_request.resource_id IS '指令 ID 或广播 ID';
COMMENT ON COLUMN command_request.error_reason IS '首次请求返回的异步指令错误原因';
COMMENT ON COLUMN command_request.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN command_request.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN command_request.created_by IS '创建者主体标识';
COMMENT ON COLUMN command_request.updated_by IS '最近修改者主体标识';

ALTER TABLE command_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE command_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_command_request_tenant ON command_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 本地和测试环境回退，生产只前滚。
DROP TABLE IF EXISTS command_request;
