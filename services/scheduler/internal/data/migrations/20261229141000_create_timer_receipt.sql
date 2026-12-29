-- +goose Up
CREATE TABLE timer_receipt (
    id              uuid        NOT NULL,
    tenant_id       uuid        NOT NULL,
    owner           text        NOT NULL,
    intent_id       uuid        NOT NULL,
    shard           bigint      NOT NULL,
    digest          bytea       NOT NULL,
    outcome         text        NOT NULL,
    current_version bigint      NOT NULL,
    fire_id         uuid,
    expires_at      timestamptz NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    created_by      text        NOT NULL,
    updated_by      text        NOT NULL,
    CONSTRAINT pk_timer_receipt PRIMARY KEY (id),
    CONSTRAINT ck_timer_receipt_owner CHECK (owner ~ '^[a-z][a-z0-9_-]{0,31}$'),
    CONSTRAINT ck_timer_receipt_shard CHECK (shard BETWEEN 0 AND 15),
    CONSTRAINT ck_timer_receipt_digest CHECK (octet_length(digest) = 32),
    CONSTRAINT ck_timer_receipt_current_version CHECK (current_version >= 0),
    CONSTRAINT ck_timer_receipt_outcome CHECK (
        (outcome IN ('reserved', 'superseded') AND fire_id IS NULL)
        OR (outcome IN ('created', 'replaced', 'unchanged') AND fire_id IS NOT NULL)
    )
) WITH (autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 10000);

CREATE UNIQUE INDEX uk_timer_receipt_tenant_id_owner_intent_id ON timer_receipt (tenant_id, owner, intent_id);
CREATE INDEX idx_timer_receipt_shard_expires_at_id ON timer_receipt (shard, expires_at, id);

COMMENT ON TABLE timer_receipt IS '一次性定时器登记意图的首个事务结果，不含配额拒绝项';
COMMENT ON COLUMN timer_receipt.id IS '回执行 ID（UUIDv7）';
COMMENT ON COLUMN timer_receipt.tenant_id IS '所属租户，作为 RLS 边界';
COMMENT ON COLUMN timer_receipt.owner IS '已认证的登记方服务名';
COMMENT ON COLUMN timer_receipt.intent_id IS '调用方固定的登记意图标识（UUIDv7）';
COMMENT ON COLUMN timer_receipt.shard IS '对应定时器的清理分片号，范围 0～15';
COMMENT ON COLUMN timer_receipt.digest IS '种类、业务键、版本、微秒到期时刻和原载荷的 SHA-256 摘要';
COMMENT ON COLUMN timer_receipt.outcome IS '首次登记结果，reserved 仅供提交前占位';
COMMENT ON COLUMN timer_receipt.current_version IS '首次处理该项后的最高版本，占位期间为 0';
COMMENT ON COLUMN timer_receipt.fire_id IS '首次返回的到期事件 ID，占位或已被取代时为空';
COMMENT ON COLUMN timer_receipt.expires_at IS '可清理时刻，不早于受理窗口结束与首次裁决后 24 小时';
COMMENT ON COLUMN timer_receipt.created_at IS '占位时刻（微秒）';
COMMENT ON COLUMN timer_receipt.updated_at IS '登记结算时刻（微秒）';
COMMENT ON COLUMN timer_receipt.created_by IS '占位主体，按 system:服务名 记录';
COMMENT ON COLUMN timer_receipt.updated_by IS '登记主体，按 system:服务名 记录';

ALTER TABLE timer_receipt ENABLE ROW LEVEL SECURITY;
ALTER TABLE timer_receipt FORCE ROW LEVEL SECURITY;

-- +goose Down
-- 仅供本地与测试回退。生产回退应用时保留回执。
DROP TABLE IF EXISTS timer_receipt;
