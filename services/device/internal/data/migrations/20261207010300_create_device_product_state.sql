-- device：产品状态行（租户表），设计文档 D6、第 6.5、7.3、8.2 节（P-N-2）。
-- 建设备事务先 INSERT … ON CONFLICT DO NOTHING 再 FOR SHARE 读取，见墓碑即拒绝；device-dom-product 核实产品已删除后以
-- FOR UPDATE 写墓碑。墓碑不可撤销：应用账号不能删除本表的行（见 migrations.go 的 Go 迁移）。
-- +goose Up
CREATE TABLE device_product_state (
    id                  uuid        NOT NULL,
    tenant_id           uuid        NOT NULL,
    product_id          uuid        NOT NULL,
    product_key         text        NOT NULL,
    tombstone_time      timestamptz,
    product_delete_time timestamptz,
    created_at          timestamptz NOT NULL DEFAULT now(),
    updated_at          timestamptz NOT NULL DEFAULT now(),
    created_by          text        NOT NULL,
    updated_by          text        NOT NULL,
    CONSTRAINT pk_device_product_state PRIMARY KEY (id),
    CONSTRAINT ck_device_product_state_product_key CHECK (product_key ~ '^[A-Za-z0-9]{8,32}$'),
    CONSTRAINT ck_device_product_state_tombstone CHECK ((tombstone_time IS NULL) = (product_delete_time IS NULL))
);

CREATE UNIQUE INDEX uk_device_product_state_tenant_id_product_id ON device_product_state (tenant_id, product_id);
CREATE UNIQUE INDEX uk_device_product_state_tenant_id_product_key ON device_product_state (tenant_id, product_key);

COMMENT ON TABLE device_product_state IS '产品状态行（租户级，启用 RLS）：每个出现过设备或删除事件的产品一行；墓碑写入后建设备、导入一律拒绝，墓碑不可撤销';
COMMENT ON COLUMN device_product_state.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN device_product_state.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_product_state.product_id IS '产品 ID（逻辑引用 product 服务的产品）';
COMMENT ON COLUMN device_product_state.product_key IS '产品标识：DSL 的 product_key 经它解析为产品 ID（墓碑产品照常解析）';
COMMENT ON COLUMN device_product_state.tombstone_time IS '墓碑写入时间（device-dom-product 核实产品已删除后写入）；为空表示产品有效';
COMMENT ON COLUMN device_product_state.product_delete_time IS '产品删除时间：删除事件的 ce-time 限定到「处理时间减 24 小时」至处理时间之间；与墓碑同时写入';
COMMENT ON COLUMN device_product_state.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_product_state.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device_product_state.created_by IS '创建主体';
COMMENT ON COLUMN device_product_state.updated_by IS '最后更新主体';

ALTER TABLE device_product_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_product_state FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_product_state_tenant ON device_product_state
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS device_product_state;
