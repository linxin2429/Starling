-- device：设备（租户表），设计文档第 5.2～5.4、8.2 节。
-- 应用账号不能物理删除设备行（软删除，P4 删除 saga 清理，D-N-5），见 migrations.go 的 Go 迁移。
-- +goose Up
CREATE TABLE device (
    id                  uuid             NOT NULL,
    tenant_id           uuid             NOT NULL,
    product_id          uuid             NOT NULL,
    product_key         text             NOT NULL,
    name                text             NOT NULL,
    display_name        text             NOT NULL DEFAULT '',
    enabled             boolean          NOT NULL DEFAULT true,
    activate_time       timestamptz,
    secret_cipher       bytea,
    key_version         integer,
    credential_revision bigint           NOT NULL DEFAULT 1,
    tags                jsonb            NOT NULL DEFAULT '{}',
    org_id              uuid,
    longitude           double precision,
    latitude            double precision,
    altitude            double precision,
    coordinate_system   text,
    revision            bigint           NOT NULL DEFAULT 1,
    deleted_at          timestamptz,
    created_at          timestamptz      NOT NULL DEFAULT now(),
    updated_at          timestamptz      NOT NULL DEFAULT now(),
    created_by          text             NOT NULL,
    updated_by          text             NOT NULL,
    CONSTRAINT pk_device PRIMARY KEY (id),
    CONSTRAINT ck_device_product_key CHECK (product_key ~ '^[A-Za-z0-9]{8,32}$'),
    CONSTRAINT ck_device_name CHECK (name ~ '^[A-Za-z0-9_@:-]{4,64}$'),
    CONSTRAINT ck_device_display_name CHECK (char_length(display_name) <= 64),
    CONSTRAINT ck_device_secret CHECK (deleted_at IS NOT NULL OR (secret_cipher IS NOT NULL AND key_version IS NOT NULL)),
    CONSTRAINT ck_device_key_version CHECK (key_version >= 1),
    CONSTRAINT ck_device_credential_revision CHECK (credential_revision >= 1),
    CONSTRAINT ck_device_tags CHECK (jsonb_typeof(tags) = 'object'),
    CONSTRAINT ck_device_coordinate_system CHECK (coordinate_system IN ('wgs84', 'gcj02', 'bd09')),
    CONSTRAINT ck_device_location CHECK (
        (longitude IS NULL AND latitude IS NULL AND altitude IS NULL AND coordinate_system IS NULL)
        OR (longitude IS NOT NULL AND latitude IS NOT NULL AND coordinate_system IS NOT NULL)),
    CONSTRAINT ck_device_location_range CHECK (longitude BETWEEN -180 AND 180 AND latitude BETWEEN -90 AND 90
        AND altitude BETWEEN -11000 AND 100000),
    CONSTRAINT ck_device_revision CHECK (revision >= 1)
);

-- 共 6 个索引（PG-35）：部分索引只含未删除的设备
CREATE UNIQUE INDEX uk_device_tenant_id_product_id_name ON device (tenant_id, product_id, name) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_tenant_id_name ON device (tenant_id, name text_pattern_ops) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_tenant_id_created_at_id ON device (tenant_id, created_at, id) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_tenant_id_org_id ON device (tenant_id, org_id) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_tags ON device USING gin (tags) WHERE deleted_at IS NULL;

COMMENT ON TABLE device IS '设备（租户级，启用 RLS）：产品的实例；软删除后保留设备行（清空密文，P4 删除 saga 清理），名称可复用';
COMMENT ON COLUMN device.id IS '设备 ID（UUIDv7，应用生成），即 devices/{device} 资源 ID；平台内部（事件、时序子表、Job）一律用它';
COMMENT ON COLUMN device.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device.product_id IS '所属产品 ID（逻辑引用 product 服务的产品）；创建后不可修改';
COMMENT ON COLUMN device.product_key IS '产品标识的不可变副本（创建时取自产品配置），DSL 与导出使用';
COMMENT ON COLUMN device.name IS '设备名 deviceName（协议 §2.1，大小写敏感）：产品内只在未删除设备中唯一，删除后可复用；创建后不可修改';
COMMENT ON COLUMN device.display_name IS '昵称，空串表示未设置，不超过 64 个字符';
COMMENT ON COLUMN device.enabled IS '管理状态：false 为禁用（对外状态为禁用，连接状态照常落库）';
COMMENT ON COLUMN device.activate_time IS '激活时间：已处理的状态事件中最早的事件时间，只会因乱序到达的更早事件而提前；为空表示未激活';
COMMENT ON COLUMN device.secret_cipher IS 'deviceSecret 密文（pkg/crypto 信封加密，AAD 绑定租户、表、列与设备 ID）；删除时清空';
COMMENT ON COLUMN device.key_version IS '加密 secret_cipher 所用的 DEK 版本；删除时清空';
COMMENT ON COLUMN device.credential_revision IS '凭证版本：创建时为 1，每次重置密钥加 1；认证上下文返回它，connector 据此使旧令牌失效';
COMMENT ON COLUMN device.tags IS '用户标签（JSON 对象，键值都是字符串；条数与长度由应用校验，sys_ 前缀为平台保留）';
COMMENT ON COLUMN device.org_id IS '所属部门 ID（逻辑引用 iam 部门，数据范围）；为空表示只有全部与本人范围的创建者可见';
COMMENT ON COLUMN device.longitude IS '安装位置经度（-180～180，按坐标系原样存储）；与纬度、坐标系同时为空或同时非空';
COMMENT ON COLUMN device.latitude IS '安装位置纬度（-90～90）';
COMMENT ON COLUMN device.altitude IS '安装位置海拔（米，-11000～100000），可空';
COMMENT ON COLUMN device.coordinate_system IS '坐标系：wgs84、gcj02、bd09；未设置位置时为空';
COMMENT ON COLUMN device.revision IS '乐观锁版本（etag），每次修改用户可写字段、启停、重置密钥、删除时加 1；连接状态与激活时间的写入不改变它';
COMMENT ON COLUMN device.deleted_at IS '软删除时间；为空表示未删除';
COMMENT ON COLUMN device.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device.created_by IS '创建主体（user:<id> / app:<id> / system:<服务名>），数据范围「本人」按它过滤；导入的设备为任务创建者';
COMMENT ON COLUMN device.updated_by IS '最后更新主体';

ALTER TABLE device ENABLE ROW LEVEL SECURITY;
ALTER TABLE device FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_tenant ON device
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS device;
