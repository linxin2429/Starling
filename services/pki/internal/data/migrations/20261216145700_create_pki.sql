-- +goose Up
CREATE TABLE pki_ca (
    id                     uuid NOT NULL,
    generation             bigint NOT NULL,
    active                 boolean NOT NULL,
    fingerprint            text NOT NULL,
    chain_pem              text NOT NULL,
    expire_time            timestamptz NOT NULL,
    private_key_cipher     bytea NOT NULL,
    key_version            bigint NOT NULL,
    wrapped_dek            bytea NOT NULL,
    kek_version            bigint NOT NULL,
    crl_number             bigint NOT NULL DEFAULT 0,
    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),
    created_by             text NOT NULL,
    updated_by             text NOT NULL,
    CONSTRAINT pk_pki_ca PRIMARY KEY (id),
    CONSTRAINT ck_pki_ca_generation CHECK (generation >= 1),
    CONSTRAINT ck_pki_ca_key_versions CHECK (key_version BETWEEN 1 AND 4294967295 AND kek_version BETWEEN 1 AND 4294967295),
    CONSTRAINT ck_pki_ca_crl_number CHECK (crl_number >= 0),
    CONSTRAINT ck_pki_ca_fingerprint CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_pki_ca_chain_pem CHECK (octet_length(chain_pem) BETWEEN 1 AND 16384),
    CONSTRAINT ck_pki_ca_sealed_key CHECK (octet_length(private_key_cipher) BETWEEN 1 AND 16384 AND octet_length(wrapped_dek) BETWEEN 1 AND 16384)
);

CREATE UNIQUE INDEX uk_pki_ca_generation ON pki_ca (generation);
CREATE UNIQUE INDEX uk_pki_ca_fingerprint ON pki_ca (fingerprint);
CREATE UNIQUE INDEX uk_pki_ca_active ON pki_ca (active) WHERE active;

COMMENT ON TABLE pki_ca IS '平台级中间 CA，公开签发链与密封材料，根私钥仅离线保管';
COMMENT ON COLUMN pki_ca.id IS '清单中中间 CA 的 UUIDv7，也是信封加密 AAD 的行 ID';
COMMENT ON COLUMN pki_ca.generation IS '中间 CA 代次，从 1 开始递增';
COMMENT ON COLUMN pki_ca.active IS '当前代可签发，历史代只供核验和出具 CRL';
COMMENT ON COLUMN pki_ca.fingerprint IS '中间 CA 的 DER SHA-256 指纹，小写十六进制';
COMMENT ON COLUMN pki_ca.chain_pem IS '公开 PEM 链，中间 CA 在前、根 CA 在后';
COMMENT ON COLUMN pki_ca.expire_time IS '中间 CA 的到期时间（UTC）';
COMMENT ON COLUMN pki_ca.private_key_cipher IS 'PKCS#8 中间 CA 私钥的信封密文，逻辑列 private_key';
COMMENT ON COLUMN pki_ca.key_version IS '密文头对应的平台 DEK 版本';
COMMENT ON COLUMN pki_ca.wrapped_dek IS '经 KMS 包裹的平台 DEK';
COMMENT ON COLUMN pki_ca.kek_version IS '包裹 DEK 的 KEK 版本';
COMMENT ON COLUMN pki_ca.crl_number IS '已提交的最近一次 CRL 编号，0 表示尚未出具';
COMMENT ON COLUMN pki_ca.created_at IS '记录创建时间（UTC）';
COMMENT ON COLUMN pki_ca.updated_at IS '最后修改时间（UTC）';
COMMENT ON COLUMN pki_ca.created_by IS '创建主体，遵循 PG-15';
COMMENT ON COLUMN pki_ca.updated_by IS '最后修改主体，遵循 PG-15';

CREATE TABLE device_certificate (
    id                     uuid NOT NULL,
    tenant_id              uuid NOT NULL,
    device_id              uuid NOT NULL,
    product_key            text NOT NULL,
    device_name            text NOT NULL,
    issuer_id              uuid NOT NULL,
    serial_number          text NOT NULL,
    fingerprint            text NOT NULL,
    certificate_pem        text NOT NULL,
    start_time             timestamptz NOT NULL,
    expire_time            timestamptz NOT NULL,
    revoked_at             timestamptz,
    revision               bigint NOT NULL DEFAULT 1,
    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),
    created_by             text NOT NULL,
    updated_by             text NOT NULL,
    CONSTRAINT pk_device_certificate PRIMARY KEY (id),
    CONSTRAINT ck_device_certificate_product_key CHECK (product_key ~ '^[A-Za-z0-9]{8,32}$'),
    CONSTRAINT ck_device_certificate_device_name CHECK (device_name ~ '^[A-Za-z0-9_@:-]{4,64}$'),
    CONSTRAINT ck_device_certificate_serial_number CHECK (serial_number ~ '^[89a-f][0-9a-f]{31}$'),
    CONSTRAINT ck_device_certificate_fingerprint CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_device_certificate_certificate_pem CHECK (octet_length(certificate_pem) BETWEEN 1 AND 8192),
    CONSTRAINT ck_device_certificate_time CHECK (start_time < expire_time),
    CONSTRAINT ck_device_certificate_revision CHECK ((revision = 1 AND revoked_at IS NULL) OR (revision = 2 AND revoked_at IS NOT NULL))
);

CREATE UNIQUE INDEX uk_device_certificate_fingerprint ON device_certificate (fingerprint);
CREATE UNIQUE INDEX uk_device_certificate_issuer_id_serial_number ON device_certificate (issuer_id, serial_number);
CREATE INDEX idx_device_certificate_tenant_id_created_at_id ON device_certificate (tenant_id, created_at, id);
CREATE INDEX idx_device_certificate_tenant_id_device_id_created_at_id
    ON device_certificate (tenant_id, device_id, created_at, id);
CREATE INDEX idx_device_certificate_issuer_id_revoked_at
    ON device_certificate (issuer_id, revoked_at, serial_number) WHERE revoked_at IS NOT NULL;
CREATE INDEX idx_device_certificate_expire_time ON device_certificate (expire_time) WHERE revoked_at IS NULL;

COMMENT ON TABLE device_certificate IS '租户设备证书，只记录公开部分、不可变设备绑定与终态吊销信息';
COMMENT ON COLUMN device_certificate.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN device_certificate.tenant_id IS '所属租户 ID，强制 RLS';
COMMENT ON COLUMN device_certificate.device_id IS '签发时由 device 核实的不可变设备 ID';
COMMENT ON COLUMN device_certificate.product_key IS '签发时的产品标识';
COMMENT ON COLUMN device_certificate.device_name IS '签发时的设备名，不能用于重新绑定';
COMMENT ON COLUMN device_certificate.issuer_id IS '签发中间 CA 的标识，逻辑关联 pki_ca.id';
COMMENT ON COLUMN device_certificate.serial_number IS '签发者内唯一的随机正序列号，小写十六进制';
COMMENT ON COLUMN device_certificate.fingerprint IS '叶证书 DER SHA-256 指纹，小写十六进制';
COMMENT ON COLUMN device_certificate.certificate_pem IS '公开叶证书 PEM，不含任何私钥';
COMMENT ON COLUMN device_certificate.start_time IS '证书生效时间（UTC）';
COMMENT ON COLUMN device_certificate.expire_time IS '证书到期时间（UTC）';
COMMENT ON COLUMN device_certificate.revoked_at IS '吊销时间（UTC），未吊销为空';
COMMENT ON COLUMN device_certificate.revision IS '乐观锁版本号，首次吊销递增';
COMMENT ON COLUMN device_certificate.created_at IS '记录创建时间（UTC）';
COMMENT ON COLUMN device_certificate.updated_at IS '最后修改时间（UTC）';
COMMENT ON COLUMN device_certificate.created_by IS '创建主体，遵循 PG-15';
COMMENT ON COLUMN device_certificate.updated_by IS '最后修改主体，遵循 PG-15';

ALTER TABLE device_certificate ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_certificate FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_certificate_tenant ON device_certificate
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE pki_request (
    id                     uuid NOT NULL,
    tenant_id              uuid NOT NULL,
    method                 text NOT NULL,
    request_id             uuid NOT NULL,
    digest                 bytea NOT NULL,
    certificate_id         uuid NOT NULL,
    expire_time            timestamptz NOT NULL,
    created_at             timestamptz NOT NULL DEFAULT now(),
    updated_at             timestamptz NOT NULL DEFAULT now(),
    created_by             text NOT NULL,
    updated_by             text NOT NULL,
    CONSTRAINT pk_pki_request PRIMARY KEY (id),
    CONSTRAINT ck_pki_request_method CHECK (method IN ('issued', 'generated', 'revoked')),
    CONSTRAINT ck_pki_request_digest CHECK (octet_length(digest) = 32)
);

CREATE UNIQUE INDEX uk_pki_request_tenant_id_method_request_id ON pki_request (tenant_id, method, request_id);
CREATE INDEX idx_pki_request_tenant_id_certificate_id ON pki_request (tenant_id, certificate_id);
CREATE INDEX idx_pki_request_tenant_id_expire_time ON pki_request (tenant_id, expire_time);

COMMENT ON TABLE pki_request IS '租户内 24 小时幂等结果索引（API-81），无 CSR、私钥或响应体';
COMMENT ON COLUMN pki_request.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN pki_request.tenant_id IS '所属租户 ID，强制 RLS';
COMMENT ON COLUMN pki_request.method IS '操作名，issued、generated 或 revoked';
COMMENT ON COLUMN pki_request.request_id IS '调用方提供的 UUIDv4';
COMMENT ON COLUMN pki_request.digest IS '规范化请求与绑定身份的 SHA-256 摘要';
COMMENT ON COLUMN pki_request.certificate_id IS '公开结果指向的证书 ID，逻辑关联 device_certificate.id';
COMMENT ON COLUMN pki_request.expire_time IS '幂等窗口截止时间（UTC）';
COMMENT ON COLUMN pki_request.created_at IS '记录创建时间（UTC）';
COMMENT ON COLUMN pki_request.updated_at IS '最后修改时间（UTC）';
COMMENT ON COLUMN pki_request.created_by IS '创建主体，遵循 PG-15';
COMMENT ON COLUMN pki_request.updated_by IS '最后修改主体，遵循 PG-15';

ALTER TABLE pki_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE pki_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_pki_request_tenant ON pki_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE pki_request;
DROP TABLE device_certificate;
DROP TABLE pki_ca;
