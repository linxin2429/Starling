-- device：连接状态（租户表，每设备一行），设计文档第 5.3、6.6、8.2 节。
-- 状态切换修改带索引的 state 列，不能走 HOT 更新，因此调低 autovacuum 的触发比例与代价延迟，及时回收死元组。
-- +goose Up
CREATE TABLE device_connectivity (
    id          uuid        NOT NULL,
    tenant_id   uuid        NOT NULL,
    device_id   uuid        NOT NULL,
    state       text        NOT NULL,
    epoch       bigint      NOT NULL,
    reason      text        NOT NULL DEFAULT '',
    protocol    text        NOT NULL DEFAULT '',
    change_time timestamptz NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    created_by  text        NOT NULL,
    updated_by  text        NOT NULL,
    CONSTRAINT pk_device_connectivity PRIMARY KEY (id),
    CONSTRAINT ck_device_connectivity_state CHECK (state IN ('online', 'offline', 'sleeping')),
    CONSTRAINT ck_device_connectivity_epoch CHECK (epoch >= 0),
    CONSTRAINT ck_device_connectivity_reason CHECK (octet_length(reason) <= 32),
    CONSTRAINT ck_device_connectivity_protocol CHECK (octet_length(protocol) <= 16)
) WITH (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_cost_delay = 1);

CREATE UNIQUE INDEX uk_device_connectivity_tenant_id_device_id ON device_connectivity (tenant_id, device_id);
CREATE INDEX idx_device_connectivity_tenant_id_state ON device_connectivity (tenant_id, state, device_id);

COMMENT ON TABLE device_connectivity IS '设备连接状态（租户级，启用 RLS）：每台激活过的未删除设备一行，由 device-status 按 epoch 与状态秩合并写入；删除设备时物理删除';
COMMENT ON COLUMN device_connectivity.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN device_connectivity.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_connectivity.device_id IS '设备 ID（逻辑引用 device.id）';
COMMENT ON COLUMN device_connectivity.state IS '连接状态：online、offline、sleeping（已由 processor 防抖）';
COMMENT ON COLUMN device_connectivity.epoch IS '会话 epoch：大者覆盖；同一 epoch 内按 online < sleeping < offline 的秩取后者';
COMMENT ON COLUMN device_connectivity.reason IS '最近一次变化的原因（如 keepalive_timeout），不超过 32 字节';
COMMENT ON COLUMN device_connectivity.protocol IS '最近一次连接的接入协议（小写，如 mqtt），不超过 16 字节';
COMMENT ON COLUMN device_connectivity.change_time IS '最近一次状态变化的时间（状态事件的事件时间）';
COMMENT ON COLUMN device_connectivity.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_connectivity.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device_connectivity.created_by IS '创建主体（system:device）';
COMMENT ON COLUMN device_connectivity.updated_by IS '最后更新主体（system:device）';

ALTER TABLE device_connectivity ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_connectivity FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_connectivity_tenant ON device_connectivity
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS device_connectivity;
