-- product：物模型草稿、版本与发布台账（租户表，设计文档第 5.4、5.5、8.2 节）。
-- 文档以写入方 tsl.Model.Marshal 产出的规范字节原样存入 text 列（不用 jsonb：jsonb 会重排键、改写数值），
-- content_sha256 由同一份字节计算。版本表只插入（UPDATE / DELETE 权限在 migrations.go 的 Go 迁移中撤销）。
-- +goose Up
CREATE TABLE product_tsl_draft (
    id             uuid        NOT NULL,
    tenant_id      uuid        NOT NULL,
    product_id     uuid        NOT NULL,
    content        text        NOT NULL,
    content_sha256 text        NOT NULL,
    base_version   bigint      NOT NULL DEFAULT 0,
    revision       bigint      NOT NULL DEFAULT 1,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text        NOT NULL,
    updated_by     text        NOT NULL,
    CONSTRAINT pk_product_tsl_draft PRIMARY KEY (id),
    CONSTRAINT ck_product_tsl_draft_content CHECK (octet_length(content) BETWEEN 1 AND 524288),
    CONSTRAINT ck_product_tsl_draft_content_sha256 CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_product_tsl_draft_base_version CHECK (base_version >= 0),
    CONSTRAINT ck_product_tsl_draft_revision CHECK (revision >= 1)
);

CREATE UNIQUE INDEX uk_product_tsl_draft_tenant_id_product_id ON product_tsl_draft (tenant_id, product_id);

COMMENT ON TABLE product_tsl_draft IS '物模型草稿（租户级，启用 RLS）：每产品一行，随产品创建或复制初始化；整体编辑、整体校验';
COMMENT ON COLUMN product_tsl_draft.id IS '草稿记录 ID（UUIDv7）';
COMMENT ON COLUMN product_tsl_draft.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product_tsl_draft.product_id IS '产品 ID（逻辑引用 product.id）';
COMMENT ON COLUMN product_tsl_draft.content IS '草稿的规范 TSL JSON 字节（starling.tsl/v1，不超过 512 KiB）';
COMMENT ON COLUMN product_tsl_draft.content_sha256 IS 'content 的 SHA-256（小写十六进制），用于判断草稿与最新版本是否相同';
COMMENT ON COLUMN product_tsl_draft.base_version IS '草稿所基于的已发布版本号（发布时更新）；0 表示从未发布';
COMMENT ON COLUMN product_tsl_draft.revision IS '乐观锁版本号（草稿的 etag），每次修改草稿行加 1';
COMMENT ON COLUMN product_tsl_draft.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product_tsl_draft.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product_tsl_draft.created_by IS '创建主体';
COMMENT ON COLUMN product_tsl_draft.updated_by IS '最后更新主体';

ALTER TABLE product_tsl_draft ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_tsl_draft FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_tsl_draft_tenant ON product_tsl_draft
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE product_tsl_version (
    id             uuid        NOT NULL,
    tenant_id      uuid        NOT NULL,
    product_id     uuid        NOT NULL,
    version        bigint      NOT NULL,
    content        text        NOT NULL,
    content_sha256 text        NOT NULL,
    description    text        NOT NULL DEFAULT '',
    row_bytes      integer     NOT NULL,
    column_count   integer     NOT NULL,
    charged_bytes  bigint      NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    created_by     text        NOT NULL,
    updated_by     text        NOT NULL,
    CONSTRAINT pk_product_tsl_version PRIMARY KEY (id),
    CONSTRAINT ck_product_tsl_version_version CHECK (version >= 1),
    CONSTRAINT ck_product_tsl_version_content CHECK (octet_length(content) BETWEEN 1 AND 524288),
    CONSTRAINT ck_product_tsl_version_content_sha256 CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    CONSTRAINT ck_product_tsl_version_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_product_tsl_version_row_bytes CHECK (row_bytes >= 0),
    CONSTRAINT ck_product_tsl_version_column_count CHECK (column_count >= 0),
    CONSTRAINT ck_product_tsl_version_charged_bytes CHECK (charged_bytes >= 0)
);

CREATE UNIQUE INDEX uk_product_tsl_version_tenant_id_product_id_version
    ON product_tsl_version (tenant_id, product_id, version);

COMMENT ON TABLE product_tsl_version IS '物模型版本（租户级，启用 RLS，只插入）：每次发布一行，不可变；每产品不超过 quota.thing_model_versions_per_product 个';
COMMENT ON COLUMN product_tsl_version.id IS '版本记录 ID（UUIDv7）';
COMMENT ON COLUMN product_tsl_version.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product_tsl_version.product_id IS '产品 ID（逻辑引用 product.id）';
COMMENT ON COLUMN product_tsl_version.version IS '版本号：按产品从 1 递增，即 thingModelVersions/{thing_model_version}';
COMMENT ON COLUMN product_tsl_version.content IS '发布时草稿存储的规范 TSL JSON 字节（原样写入，不重新序列化）';
COMMENT ON COLUMN product_tsl_version.content_sha256 IS 'content 的 SHA-256（小写十六进制）；返回文档前核对，不一致按数据损坏处理';
COMMENT ON COLUMN product_tsl_version.description IS '版本说明，空串表示未设置，不超过 256 个字符';
COMMENT ON COLUMN product_tsl_version.row_bytes IS '发布后 prop_{pid} 的累积行长（字节，含 ts，与 pkg/tdx.RowBytes 同口径）';
COMMENT ON COLUMN product_tsl_version.column_count IS '发布后 prop_{pid} 的累积列数（含 ts 与 3 个标签）';
COMMENT ON COLUMN product_tsl_version.charged_bytes IS '计入租户 tsl_bytes 的字节：版本文档字节 + 该版本 tsl.published 存储 schema 的编码字节（P4 删除 saga 据此退还）';
COMMENT ON COLUMN product_tsl_version.created_at IS '创建时间（UTC），即发布时间';
COMMENT ON COLUMN product_tsl_version.updated_at IS '最后更新时间（UTC，版本不可变，与创建时间相同）';
COMMENT ON COLUMN product_tsl_version.created_by IS '发布主体';
COMMENT ON COLUMN product_tsl_version.updated_by IS '最后更新主体（与发布主体相同）';

ALTER TABLE product_tsl_version ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_tsl_version FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_tsl_version_tenant ON product_tsl_version
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE product_tsl_ledger (
    id           uuid        NOT NULL,
    tenant_id    uuid        NOT NULL,
    product_id   uuid        NOT NULL,
    version      bigint      NOT NULL DEFAULT 0,
    ledger       jsonb       NOT NULL,
    row_bytes    integer     NOT NULL,
    column_count integer     NOT NULL,
    revision     bigint      NOT NULL DEFAULT 1,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    created_by   text        NOT NULL,
    updated_by   text        NOT NULL,
    CONSTRAINT pk_product_tsl_ledger PRIMARY KEY (id),
    CONSTRAINT ck_product_tsl_ledger_version CHECK (version >= 0),
    CONSTRAINT ck_product_tsl_ledger_ledger CHECK (jsonb_typeof(ledger) = 'object'),
    CONSTRAINT ck_product_tsl_ledger_row_bytes CHECK (row_bytes >= 0),
    CONSTRAINT ck_product_tsl_ledger_column_count CHECK (column_count >= 0),
    CONSTRAINT ck_product_tsl_ledger_revision CHECK (revision >= 1)
);

CREATE UNIQUE INDEX uk_product_tsl_ledger_tenant_id_product_id ON product_tsl_ledger (tenant_id, product_id);

COMMENT ON TABLE product_tsl_ledger IS '物模型发布台账（租户级，启用 RLS）：每产品一行，全部已发布版本的累积要素签名与存储列，兼容性与预算的唯一基准；只增不减';
COMMENT ON COLUMN product_tsl_ledger.id IS '台账记录 ID（UUIDv7）';
COMMENT ON COLUMN product_tsl_ledger.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN product_tsl_ledger.product_id IS '产品 ID（逻辑引用 product.id）';
COMMENT ON COLUMN product_tsl_ledger.version IS '台账对应的最新已发布版本号；0 表示从未发布（空台账）';
COMMENT ON COLUMN product_tsl_ledger.ledger IS 'tsl.Ledger 的 JSON（带 format 版本号，不超过 2 MiB，由发布规则 ledger_size_exceeded 保证）；读取方忽略未知字段';
COMMENT ON COLUMN product_tsl_ledger.row_bytes IS '累积行长（字节，含 ts）';
COMMENT ON COLUMN product_tsl_ledger.column_count IS '累积列数（含 ts 与 3 个标签）';
COMMENT ON COLUMN product_tsl_ledger.revision IS '乐观锁版本号，每次发布加 1';
COMMENT ON COLUMN product_tsl_ledger.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN product_tsl_ledger.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN product_tsl_ledger.created_by IS '创建主体';
COMMENT ON COLUMN product_tsl_ledger.updated_by IS '最后更新主体';

ALTER TABLE product_tsl_ledger ENABLE ROW LEVEL SECURITY;
ALTER TABLE product_tsl_ledger FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_product_tsl_ledger_tenant ON product_tsl_ledger
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS product_tsl_ledger;
DROP TABLE IF EXISTS product_tsl_version;
DROP TABLE IF EXISTS product_tsl_draft;
