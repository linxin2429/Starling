-- +goose Up
CREATE TABLE ota_package (
    id               uuid        NOT NULL,
    tenant_id        uuid        NOT NULL,
    product_id       uuid        NOT NULL,
    product_key      text        NOT NULL,
    module           text        NOT NULL,
    version          text        NOT NULL,
    base_version     text        NOT NULL DEFAULT '',
    display_name     text        NOT NULL DEFAULT '',
    description      text        NOT NULL DEFAULT '',
    size_bytes       bigint      NOT NULL,
    sha256           bytea       NOT NULL,
    md5              bytea,
    sign_method      text        NOT NULL,
    sign_key_id      text        NOT NULL DEFAULT '',
    platform_sign    bytea,
    state            text        NOT NULL,
    check_error      text        NOT NULL DEFAULT '',
    check_task_id    uuid,
    verify_job_id    uuid,
    verified_at      timestamptz,
    upload_expire_at timestamptz NOT NULL,
    object_sweep_at  timestamptz,
    revision         bigint      NOT NULL DEFAULT 1,
    deleted_at       timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    created_by       text        NOT NULL,
    updated_by       text        NOT NULL,
    CONSTRAINT pk_ota_package PRIMARY KEY (id),
    CONSTRAINT ck_ota_package_product_key CHECK (product_key COLLATE "C" ~ '^[A-Za-z0-9]{8,32}$'),
    CONSTRAINT ck_ota_package_module CHECK (module COLLATE "C" ~ '^[A-Za-z0-9._-]{1,64}$'),
    CONSTRAINT ck_ota_package_version CHECK (octet_length(version) BETWEEN 1 AND 64
        AND version COLLATE "C" ~ '^[A-Za-z0-9_]+([.-][A-Za-z0-9_]+)*([+][A-Za-z0-9_]+([.-][A-Za-z0-9_]+)*)?$'),
    CONSTRAINT ck_ota_package_base_version CHECK (base_version COLLATE "C" ~ '^[!-~]{0,64}$' AND base_version <> version),
    CONSTRAINT ck_ota_package_description CHECK (length(display_name) <= 64 AND length(description) <= 1024),
    CONSTRAINT ck_ota_package_size_bytes CHECK (size_bytes BETWEEN 1 AND 1073741824),
    CONSTRAINT ck_ota_package_sha256 CHECK (octet_length(sha256) = 32),
    CONSTRAINT ck_ota_package_md5 CHECK ((md5 IS NULL OR octet_length(md5) = 16) AND
        (md5 IS NOT NULL) = (state IN ('unverified', 'verified'))),
    CONSTRAINT ck_ota_package_signature CHECK (
        (sign_method = 'md5' AND sign_key_id = '' AND platform_sign IS NULL)
        OR (sign_method = 'sha256' AND sign_key_id COLLATE "C" ~ '^[a-z0-9]{1,32}$'
            AND (platform_sign IS NOT NULL) = (state IN ('unverified', 'verified'))
            AND (platform_sign IS NULL OR octet_length(platform_sign) = 64))),
    CONSTRAINT ck_ota_package_state CHECK (state IN ('uploading', 'checking', 'unverified', 'verified', 'check_failed')),
    CONSTRAINT ck_ota_package_check_task CHECK ((check_task_id IS NOT NULL) = (state <> 'uploading')),
    CONSTRAINT ck_ota_package_check_error CHECK (
        (state <> 'check_failed' AND check_error = '') OR
        (state = 'check_failed' AND check_error IN ('DIGEST_MISMATCH', 'SIZE_MISMATCH', 'OBJECT_MISSING',
            'SIGNING_KEY_UNAVAILABLE', 'CHECK_TIMEOUT', 'STORAGE_UNAVAILABLE'))),
    CONSTRAINT ck_ota_package_verified CHECK (
        (state = 'verified') = (verified_at IS NOT NULL) AND (state = 'verified') = (verify_job_id IS NOT NULL)),
    CONSTRAINT ck_ota_package_revision CHECK (revision > 0)
);

CREATE UNIQUE INDEX uk_ota_package_identity ON ota_package (tenant_id, product_id, module, version, base_version)
    WHERE deleted_at IS NULL AND state <> 'check_failed';
CREATE INDEX idx_ota_package_tenant_id_created_at_id ON ota_package (tenant_id, created_at, id) WHERE deleted_at IS NULL;
CREATE INDEX idx_ota_package_tenant_id_product_id ON ota_package (tenant_id, product_id);
CREATE INDEX idx_ota_package_object_sweep_at ON ota_package (object_sweep_at) WHERE object_sweep_at IS NOT NULL;

COMMENT ON TABLE ota_package IS '产品升级包，上传核对通过后可用于测试设备验证';
COMMENT ON COLUMN ota_package.id IS '升级包 ID（UUIDv7）';
COMMENT ON COLUMN ota_package.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN ota_package.product_id IS '所属产品 ID';
COMMENT ON COLUMN ota_package.product_key IS '签名绑定的产品标识';
COMMENT ON COLUMN ota_package.module IS '固件模块名';
COMMENT ON COLUMN ota_package.version IS '目标版本，按字节比较';
COMMENT ON COLUMN ota_package.base_version IS '差分包的源版本，整包为空串';
COMMENT ON COLUMN ota_package.display_name IS '升级包显示名';
COMMENT ON COLUMN ota_package.description IS '升级包说明';
COMMENT ON COLUMN ota_package.size_bytes IS '文件字节数，创建时按声明值预留额度';
COMMENT ON COLUMN ota_package.sha256 IS '上传前声明的 SHA-256 摘要';
COMMENT ON COLUMN ota_package.md5 IS '内容核对通过时计算的 MD5 摘要';
COMMENT ON COLUMN ota_package.sign_method IS '设备校验方式，sha256 或兼容旧设备的 md5';
COMMENT ON COLUMN ota_package.sign_key_id IS '创建时选定的平台签名密钥标识，md5 时为空串';
COMMENT ON COLUMN ota_package.platform_sign IS '内容核对通过后生成的 Ed25519 签名，md5 时为空';
COMMENT ON COLUMN ota_package.state IS '上传与验证状态，上传中、核对中、待验证、已验证或核对失败';
COMMENT ON COLUMN ota_package.check_error IS '内容核对失败的原因码';
COMMENT ON COLUMN ota_package.check_task_id IS '核对文件内容的长任务 ID';
COMMENT ON COLUMN ota_package.verify_job_id IS '通过测试设备验证的 Job ID';
COMMENT ON COLUMN ota_package.verified_at IS '测试设备验证通过的时间';
COMMENT ON COLUMN ota_package.upload_expire_at IS '上传期限，创建后 24 小时';
COMMENT ON COLUMN ota_package.object_sweep_at IS '下次清理对象的时刻，覆盖已签发上传地址的有效期和在途时间';
COMMENT ON COLUMN ota_package.revision IS '生成 etag 的版本号';
COMMENT ON COLUMN ota_package.deleted_at IS '软删除时间';
COMMENT ON COLUMN ota_package.created_at IS '创建时间';
COMMENT ON COLUMN ota_package.updated_at IS '最后更新时间';
COMMENT ON COLUMN ota_package.created_by IS '创建主体';
COMMENT ON COLUMN ota_package.updated_by IS '最后更新主体';

ALTER TABLE ota_package ENABLE ROW LEVEL SECURITY;
ALTER TABLE ota_package FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_ota_package_tenant ON ota_package
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地和测试环境。
DROP TABLE IF EXISTS ota_package;
