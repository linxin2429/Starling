-- +goose Up
ALTER TABLE device
    ADD COLUMN create_source text NOT NULL DEFAULT 'platform',
    ADD COLUMN registered_at timestamptz,
    ADD CONSTRAINT ck_device_create_source CHECK (create_source IN ('platform','registration','jitp')) NOT VALID;
COMMENT ON COLUMN device.create_source IS '创建设备的途径，platform 为平台创建，registration 为动态注册，jitp 为即时注册';
COMMENT ON COLUMN device.registered_at IS '上次动态注册获取密钥的 UTC 时间，子设备取请求接收时间，未注册时为空';

-- PG-54：同一条语句替换约束，原有三类样本规则不变，只增加注册异常组合。
-- squawk-ignore ban-drop-constraint
ALTER TABLE security_sample DROP CONSTRAINT ck_security_sample_source,
    ADD CONSTRAINT ck_security_sample_source CHECK (subject_id = tenant_id AND NOT resolved AND value >= 0 AND
        ((kind IN ('AUTH_FAILURE','CONNECTION_FLAP') AND scope = 'MQTT' AND limit_value IS NULL)
        OR (kind = 'REGISTRATION_ANOMALY' AND scope = 'REGISTRATION' AND limit_value IS NULL)
        OR (kind = 'QUOTA_NEAR_LIMIT' AND scope = 'DEVICE_COUNT' AND limit_value IS NOT NULL))) NOT VALID;

CREATE TABLE device_product_usage (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    product_id        uuid NOT NULL,
    auto_device_count bigint NOT NULL DEFAULT 0,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_device_product_usage PRIMARY KEY (id),
    CONSTRAINT ck_device_product_usage_count CHECK (auto_device_count >= 0)
);
CREATE UNIQUE INDEX uk_device_product_usage_product ON device_product_usage (tenant_id, product_id);

COMMENT ON TABLE device_product_usage IS '按产品统计由动态注册和即时注册创建的设备';
COMMENT ON COLUMN device_product_usage.id IS '行主键 UUIDv7';
COMMENT ON COLUMN device_product_usage.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_product_usage.product_id IS '注册产品 ID';
COMMENT ON COLUMN device_product_usage.auto_device_count IS '自动创建且未删除的设备数，非负';
COMMENT ON COLUMN device_product_usage.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_product_usage.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN device_product_usage.created_by IS '创建主体';
COMMENT ON COLUMN device_product_usage.updated_by IS '最后更新主体';

ALTER TABLE device_product_usage ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_product_usage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_product_usage_tenant ON device_product_usage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE device_registration_window (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    window_start      timestamptz NOT NULL,
    repeat_count      bigint NOT NULL DEFAULT 0,
    new_source_count  bigint NOT NULL DEFAULT 0,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_device_registration_window PRIMARY KEY (id),
    CONSTRAINT ck_device_registration_window_start CHECK (
        window_start = date_bin(interval '5 minutes',window_start,timestamptz 'epoch')),
    CONSTRAINT ck_device_registration_window_counts CHECK (repeat_count >= 0 AND new_source_count >= 0)
);
CREATE UNIQUE INDEX uk_device_registration_window_start ON device_registration_window (tenant_id, window_start);
CREATE INDEX idx_device_registration_window_expiry ON device_registration_window (window_start, tenant_id);

COMMENT ON TABLE device_registration_window IS '租户注册异常五分钟计数，有异常时写入';
COMMENT ON COLUMN device_registration_window.id IS '行主键 UUIDv7';
COMMENT ON COLUMN device_registration_window.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_registration_window.window_start IS 'UTC 五分钟窗口起点，含';
COMMENT ON COLUMN device_registration_window.repeat_count IS '激活前重复注册次数，非负';
COMMENT ON COLUMN device_registration_window.new_source_count IS '新来源网络出现次数，非负';
COMMENT ON COLUMN device_registration_window.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_registration_window.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN device_registration_window.created_by IS '创建主体';
COMMENT ON COLUMN device_registration_window.updated_by IS '最后更新主体';

ALTER TABLE device_registration_window ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_registration_window FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_registration_window_tenant ON device_registration_window
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE device_registration_source (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    product_id        uuid NOT NULL,
    network           cidr NOT NULL,
    last_seen_at      timestamptz NOT NULL,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_device_registration_source PRIMARY KEY (id),
    CONSTRAINT ck_device_registration_source_network CHECK (
        masklen(network) = CASE family(network) WHEN 4 THEN 24 ELSE 48 END)
);
CREATE UNIQUE INDEX uk_device_registration_source_network ON device_registration_source (tenant_id, product_id, network);
CREATE INDEX idx_device_registration_source_expiry ON device_registration_source (last_seen_at, tenant_id);

COMMENT ON TABLE device_registration_source IS '按产品登记动态注册来源网段';
COMMENT ON COLUMN device_registration_source.id IS '行主键 UUIDv7';
COMMENT ON COLUMN device_registration_source.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_registration_source.product_id IS '注册产品 ID';
COMMENT ON COLUMN device_registration_source.network IS 'IPv4 取 /24，IPv6 取 /48';
COMMENT ON COLUMN device_registration_source.last_seen_at IS '最近观测时间（UTC），同一天内只写一次';
COMMENT ON COLUMN device_registration_source.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_registration_source.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN device_registration_source.created_by IS '创建主体';
COMMENT ON COLUMN device_registration_source.updated_by IS '最后更新主体';

ALTER TABLE device_registration_source ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_registration_source FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_registration_source_tenant ON device_registration_source
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境，生产回退应用时保留新增结构。
DROP TABLE device_registration_source;
DROP TABLE device_registration_window;
DROP TABLE device_product_usage;
ALTER TABLE security_sample
    DROP CONSTRAINT ck_security_sample_source,
    ADD CONSTRAINT ck_security_sample_source CHECK (subject_id = tenant_id AND NOT resolved AND value >= 0 AND
        ((kind IN ('AUTH_FAILURE','CONNECTION_FLAP') AND scope = 'MQTT' AND limit_value IS NULL)
        OR (kind = 'QUOTA_NEAR_LIMIT' AND scope = 'DEVICE_COUNT' AND limit_value IS NOT NULL)));
ALTER TABLE device DROP COLUMN registered_at, DROP COLUMN create_source;
