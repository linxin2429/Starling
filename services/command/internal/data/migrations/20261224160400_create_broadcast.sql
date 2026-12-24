-- 产品广播及节点投递结果（command 设计第 8.2 节）。
-- +goose Up
CREATE TABLE broadcast (
    id                   uuid NOT NULL,
    tenant_id            uuid NOT NULL,
    product_id           uuid NOT NULL,
    product_key          text NOT NULL,
    path                 text NOT NULL,
    topic                text NOT NULL,
    qos                  bigint NOT NULL,
    content_json         text NOT NULL,
    payload_size         bigint NOT NULL,
    node_count           bigint NOT NULL,
    responded_node_count bigint NOT NULL,
    recipient_count      bigint NOT NULL,
    finished_at          timestamptz,
    audited_at           timestamptz,
    created_at           timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL,
    created_by           text NOT NULL,
    updated_by           text NOT NULL,
    CONSTRAINT pk_broadcast PRIMARY KEY (id, created_at),
    CONSTRAINT ck_broadcast_product_key CHECK (octet_length(product_key) BETWEEN 1 AND 32),
    CONSTRAINT ck_broadcast_path CHECK (octet_length(path) BETWEEN 1 AND 150 AND octet_length(topic) BETWEEN 1 AND 256),
    CONSTRAINT ck_broadcast_qos CHECK (qos IN (0, 1)),
    CONSTRAINT ck_broadcast_content CHECK (octet_length(content_json) <= 16000 AND payload_size BETWEEN 1 AND 261120),
    CONSTRAINT ck_broadcast_counts CHECK (node_count >= 0 AND responded_node_count BETWEEN 0 AND node_count AND recipient_count >= 0),
    CONSTRAINT ck_broadcast_actor CHECK (octet_length(created_by) <= 128 AND octet_length(updated_by) <= 128)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_broadcast_tenant_id_created_at_id ON broadcast (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_broadcast_tenant_id_product_id_created_at_id ON broadcast (tenant_id, product_id, created_at DESC, id DESC);
CREATE INDEX idx_broadcast_unaudited_created_at ON broadcast (created_at) WHERE audited_at IS NULL;

COMMENT ON TABLE broadcast IS '产品广播及节点投递结果（租户级，启用 RLS）';
COMMENT ON COLUMN broadcast.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN broadcast.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN broadcast.product_id IS '目标产品 ID';
COMMENT ON COLUMN broadcast.product_key IS '创建时的产品标识';
COMMENT ON COLUMN broadcast.path IS '广播路径';
COMMENT ON COLUMN broadcast.topic IS '完整广播主题';
COMMENT ON COLUMN broadcast.qos IS '投递质量等级';
COMMENT ON COLUMN broadcast.content_json IS '自定义内容的 JSON、二进制包装或超长摘要';
COMMENT ON COLUMN broadcast.payload_size IS '报文原始字节数';
COMMENT ON COLUMN broadcast.node_count IS '目标节点数';
COMMENT ON COLUMN broadcast.responded_node_count IS '已返回 WRITTEN 的节点数';
COMMENT ON COLUMN broadcast.recipient_count IS '写出的设备连接数之和';
COMMENT ON COLUMN broadcast.finished_at IS '汇总时间，未完成或结果未知时为空';
COMMENT ON COLUMN broadcast.audited_at IS '审计完成时间，未执行汇总或收尾时为空';
COMMENT ON COLUMN broadcast.created_at IS '创建时间（UTC，取 ID 的毫秒前缀）';
COMMENT ON COLUMN broadcast.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN broadcast.created_by IS '创建者主体标识';
COMMENT ON COLUMN broadcast.updated_by IS '最近修改者主体标识';

ALTER TABLE broadcast ENABLE ROW LEVEL SECURITY;
ALTER TABLE broadcast FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_broadcast_tenant ON broadcast
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 本地和测试环境回退，生产只前滚。
DROP TABLE IF EXISTS broadcast;
