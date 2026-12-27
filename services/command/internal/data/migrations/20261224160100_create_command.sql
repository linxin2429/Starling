-- 设备指令及状态流水（command 设计第 8.2 节）。
-- +goose Up
CREATE TABLE command (
    id                   uuid NOT NULL,
    tenant_id            uuid NOT NULL,
    product_id           uuid NOT NULL,
    device_id            uuid NOT NULL,
    product_key          text NOT NULL,
    device_name          text NOT NULL,
    type                 text NOT NULL,
    mode                 text NOT NULL,
    state                text NOT NULL,
    revision             bigint NOT NULL,
    method               text NOT NULL,
    topic                text NOT NULL,
    qos                  bigint NOT NULL,
    numeric_id           bigint,
    params_json          text NOT NULL,
    property_ids         text[],
    payload              bytea,
    reply_code           bigint NOT NULL,
    reply_message        text NOT NULL,
    output_json          text,
    error_reason         text NOT NULL,
    attempts             bigint NOT NULL,
    retry_step           bigint NOT NULL,
    deadline_at          timestamptz NOT NULL,
    dispatch_until       timestamptz,
    unconfirmed_at       timestamptz,
    sent_at              timestamptz,
    delivered_at         timestamptz,
    replied_at           timestamptz,
    finished_at          timestamptz,
    trace_parent         text NOT NULL,
    created_at           timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL,
    created_by           text NOT NULL,
    updated_by           text NOT NULL,
    CONSTRAINT pk_command PRIMARY KEY (id, created_at),
    CONSTRAINT ck_command_target CHECK (octet_length(product_key) BETWEEN 1 AND 32 AND octet_length(device_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_command_trace CHECK (octet_length(trace_parent) <= 128),
    CONSTRAINT ck_command_type CHECK (type IN ('property_set', 'property_get', 'service_invoke', 'raw', 'custom')),
    CONSTRAINT ck_command_mode CHECK (mode IN ('sync', 'async')),
    CONSTRAINT ck_command_state CHECK (state IN ('created', 'queued', 'sent', 'delivered', 'succeeded', 'failed', 'timeout', 'expired', 'canceled')),
    CONSTRAINT ck_command_revision CHECK (revision >= 1),
    CONSTRAINT ck_command_route CHECK (octet_length(method) <= 128 AND octet_length(topic) BETWEEN 1 AND 256),
    CONSTRAINT ck_command_qos CHECK (qos IN (0, 1)),
    CONSTRAINT ck_command_numeric_id CHECK (numeric_id BETWEEN 1 AND 4294967295),
    CONSTRAINT ck_command_json_size CHECK (octet_length(params_json) <= 16000 AND octet_length(output_json) <= 16000),
    CONSTRAINT ck_command_payload CHECK (octet_length(payload) <= 261120),
    CONSTRAINT ck_command_property_ids CHECK (cardinality(property_ids) <= 200),
    CONSTRAINT ck_command_reply CHECK (reply_code BETWEEN 0 AND 2147483647 AND octet_length(reply_message) <= 256),
    CONSTRAINT ck_command_reason CHECK (octet_length(error_reason) <= 63 AND (error_reason = '' OR state = 'failed')),
    CONSTRAINT ck_command_attempts CHECK (attempts >= 0 AND retry_step >= 0),
    CONSTRAINT ck_command_deadline CHECK (deadline_at > created_at),
    CONSTRAINT ck_command_actor CHECK (octet_length(created_by) <= 128 AND octet_length(updated_by) <= 128)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_command_tenant_id_created_at_id ON command (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_command_tenant_id_device_id_created_at_id ON command (tenant_id, device_id, created_at DESC, id DESC);
CREATE INDEX idx_command_tenant_id_product_id_created_at_id ON command (tenant_id, product_id, created_at DESC, id DESC);
CREATE INDEX idx_command_numeric_id ON command (tenant_id, device_id, numeric_id) WHERE numeric_id IS NOT NULL;
CREATE INDEX idx_command_open_device ON command (tenant_id, device_id, id) WHERE state IN ('created', 'queued', 'sent', 'delivered');
CREATE INDEX idx_command_open_deadline_at ON command (deadline_at) WHERE state IN ('created', 'queued', 'sent', 'delivered');
CREATE INDEX idx_command_created_at_undispatched ON command (created_at) WHERE state = 'created' AND mode = 'async';

COMMENT ON TABLE command IS '设备指令及状态流水（租户级，启用 RLS）';
COMMENT ON COLUMN command.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN command.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN command.product_id IS '目标产品 ID';
COMMENT ON COLUMN command.device_id IS '目标设备 ID';
COMMENT ON COLUMN command.product_key IS '创建时的产品标识';
COMMENT ON COLUMN command.device_name IS '创建时的设备名称';
COMMENT ON COLUMN command.type IS '指令类型，透传产品的系统指令使用 raw';
COMMENT ON COLUMN command.mode IS '调用方式，sync 或 async';
COMMENT ON COLUMN command.state IS '当前状态，终态后只允许补记迟到信息';
COMMENT ON COLUMN command.revision IS '状态或补记版本，从 1 单调递增';
COMMENT ON COLUMN command.method IS '设备协议的方法名，自定义报文为空';
COMMENT ON COLUMN command.topic IS '下行完整主题';
COMMENT ON COLUMN command.qos IS '投递质量等级 0 或 1';
COMMENT ON COLUMN command.numeric_id IS '数字兼容模式的设备消息 ID，空时使用指令 ID';
COMMENT ON COLUMN command.params_json IS '参数的 JSON 原文、二进制包装或超长摘要';
COMMENT ON COLUMN command.property_ids IS '设置或读取涉及的属性标识符，非属性指令为空';
COMMENT ON COLUMN command.payload IS '待发报文，透传保存编码前的 JSON，写出或进入终态清空';
COMMENT ON COLUMN command.reply_code IS '应答码，是否应答由 replied_at 判断';
COMMENT ON COLUMN command.reply_message IS '设备应答说明，按 UTF-8 边界截断';
COMMENT ON COLUMN command.output_json IS '设备应答数据的 JSON、二进制包装或超长摘要，未应答时为空';
COMMENT ON COLUMN command.error_reason IS '平台侧失败原因，其他状态为空';
COMMENT ON COLUMN command.attempts IS '已尝试次数，兼作重试定时器版本';
COMMENT ON COLUMN command.retry_step IS '本轮上线后的重试退避步数';
COMMENT ON COLUMN command.deadline_at IS '同步等待截止时间或异步有效期';
COMMENT ON COLUMN command.dispatch_until IS '下发租约截止时间，空表示未占用';
COMMENT ON COLUMN command.unconfirmed_at IS '首次可能写出而未确认的时间，空表示没有结果未知的投递';
COMMENT ON COLUMN command.sent_at IS '写出时间，未收到写出回执时为空';
COMMENT ON COLUMN command.delivered_at IS '设备确认送达时间，未收到送达事件时为空';
COMMENT ON COLUMN command.replied_at IS '收到设备业务应答时间，未应答时为空';
COMMENT ON COLUMN command.finished_at IS '进入终态时间，未终结时为空';
COMMENT ON COLUMN command.trace_parent IS '创建请求的 W3C traceparent，用于补发链路关联';
COMMENT ON COLUMN command.created_at IS '创建时间（UTC，取 ID 的毫秒前缀）';
COMMENT ON COLUMN command.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN command.created_by IS '创建者主体标识';
COMMENT ON COLUMN command.updated_by IS '最近修改者主体标识';

ALTER TABLE command ENABLE ROW LEVEL SECURITY;
ALTER TABLE command FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_command_tenant ON command
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 本地和测试环境回退，生产只前滚。
DROP TABLE IF EXISTS command;
