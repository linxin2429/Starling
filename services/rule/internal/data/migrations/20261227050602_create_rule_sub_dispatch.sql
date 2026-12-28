-- 托管订阅。全部逻辑关联及后台清理均在租户作用域内操作。
-- +goose Up
CREATE TABLE rule_sub_dispatch (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    subscription_id          uuid NOT NULL,
    action_id                uuid NOT NULL,
    subscription_revision    bigint NOT NULL,
    owner_auth               jsonb NOT NULL,
    source_auth              jsonb NOT NULL,
    wire_cipher              bytea,
    wire_digest              bytea NOT NULL,
    wire_bytes               bigint NOT NULL,
    -- PG-57 和 PG-63 要求密钥列与 tenant_data_key.version 保持一致，仅此列使用正整数版本。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    traceparent              text NOT NULL,
    event_time               timestamptz NOT NULL,
    deadline                 timestamptz NOT NULL,
    expire_at                timestamptz NOT NULL,
    stream_epoch             text NOT NULL,
    stream_created_ns        bigint NOT NULL,
    publish_seq              bigint,
    observed_seq             bigint,
    observed_at              timestamptz,
    observed_bytes           bigint,
    index_slo_at             timestamptz,
    index_slo_met            boolean,
    position                 bigint,
    state                    text NOT NULL,
    reason                   text NOT NULL,
    retry_at                 timestamptz NOT NULL,
    attempt                  bigint NOT NULL,
    revision                 bigint NOT NULL,
    accepted_at              timestamptz,
    completed_at             timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_dispatch PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_dispatch_state CHECK (state IN ('WAITING','INDEXING','SUCCEEDED','FAILED','EXPIRED','SKIPPED')),
    CONSTRAINT ck_rule_sub_dispatch_hash CHECK (octet_length(wire_digest)=32 AND wire_bytes BETWEEN 1 AND 49152 AND key_version>0),
    CONSTRAINT ck_rule_sub_dispatch_bytes CHECK (observed_bytes BETWEEN 1 AND wire_bytes),
    CONSTRAINT ck_rule_sub_dispatch_slo CHECK ((index_slo_at IS NULL) = (index_slo_met IS NULL)),
    CONSTRAINT ck_rule_sub_dispatch_seq CHECK (publish_seq>0 AND observed_seq>0 AND position>0)
);

CREATE UNIQUE INDEX uk_rule_sub_dispatch_action ON rule_sub_dispatch (tenant_id, action_id);
CREATE INDEX idx_rule_sub_dispatch_sub ON rule_sub_dispatch (tenant_id, subscription_id, expire_at);
CREATE INDEX idx_rule_sub_dispatch_pending ON rule_sub_dispatch (tenant_id, retry_at, id) WHERE completed_at IS NULL;
CREATE INDEX idx_rule_sub_dispatch_slo ON rule_sub_dispatch (tenant_id, accepted_at, id)
    WHERE state='INDEXING' AND index_slo_at IS NULL;
CREATE INDEX idx_rule_sub_dispatch_expiry ON rule_sub_dispatch (tenant_id, completed_at) WHERE completed_at IS NOT NULL;

COMMENT ON TABLE rule_sub_dispatch IS '冻结的订阅发布意图和首次发布与接收两份独立证据（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_dispatch.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_dispatch.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_dispatch.subscription_id IS '目标订阅';
COMMENT ON COLUMN rule_sub_dispatch.action_id IS '唯一规则动作标识，同时用作发布消息标识';
COMMENT ON COLUMN rule_sub_dispatch.subscription_revision IS '冻结时的订阅配置修订';
COMMENT ON COLUMN rule_sub_dispatch.owner_auth IS '原启用授权者及三项代次';
COMMENT ON COLUMN rule_sub_dispatch.source_auth IS '原发布动作授权、来源成员段和对象定位';
COMMENT ON COLUMN rule_sub_dispatch.wire_cipher IS '含密文投影的不可变消息体，证据核齐或终结后擦除';
COMMENT ON COLUMN rule_sub_dispatch.wire_digest IS '不可变消息体的 SHA-256 摘要';
COMMENT ON COLUMN rule_sub_dispatch.wire_bytes IS '初始消息的存储字节估算';
COMMENT ON COLUMN rule_sub_dispatch.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN rule_sub_dispatch.traceparent IS '原派发调用链路关联';
COMMENT ON COLUMN rule_sub_dispatch.event_time IS '原始事件发生时间';
COMMENT ON COLUMN rule_sub_dispatch.deadline IS '派发最迟期限，不能因重试延长';
COMMENT ON COLUMN rule_sub_dispatch.expire_at IS '初始逻辑保留期限，收缩后只减不增';
COMMENT ON COLUMN rule_sub_dispatch.stream_epoch IS '首次发布对应的流代次';
COMMENT ON COLUMN rule_sub_dispatch.stream_created_ns IS '流创建时刻（UTC 纳秒）';
COMMENT ON COLUMN rule_sub_dispatch.publish_seq IS '首次持久化发布回执对应的原序号';
COMMENT ON COLUMN rule_sub_dispatch.observed_seq IS '实际见到并校验通过的接收序号';
COMMENT ON COLUMN rule_sub_dispatch.observed_at IS '接收证据所对应的总线写入时间';
COMMENT ON COLUMN rule_sub_dispatch.observed_bytes IS '原序号消息头、主题、内容和文件记录预留的实际计费字节';
COMMENT ON COLUMN rule_sub_dispatch.index_slo_at IS '首次发布回执后两秒内的索引判定结算时刻，结算后不再更新';
COMMENT ON COLUMN rule_sub_dispatch.index_slo_met IS '首次回执后是否在两秒内形成索引，未结算或不适用时为空';
COMMENT ON COLUMN rule_sub_dispatch.position IS '首次发布回执提交分配的业务位置';
COMMENT ON COLUMN rule_sub_dispatch.state IS '发布及索引责任状态';
COMMENT ON COLUMN rule_sub_dispatch.reason IS '终态原因码';
COMMENT ON COLUMN rule_sub_dispatch.retry_at IS '可重新接管的最早时刻';
COMMENT ON COLUMN rule_sub_dispatch.attempt IS '后台抢占的租约代次';
COMMENT ON COLUMN rule_sub_dispatch.revision IS '返回动作层的单调结果版本';
COMMENT ON COLUMN rule_sub_dispatch.accepted_at IS '正式位置已提交的时刻';
COMMENT ON COLUMN rule_sub_dispatch.completed_at IS '本动作责任已终结的时刻';
COMMENT ON COLUMN rule_sub_dispatch.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_dispatch.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_dispatch.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_dispatch.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_dispatch ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_dispatch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_dispatch_tenant ON rule_sub_dispatch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sub_entry (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    subscription_id          uuid NOT NULL,
    position                 bigint NOT NULL,
    action_id                uuid NOT NULL,
    dispatch_id              uuid NOT NULL,
    subscription_revision    bigint NOT NULL,
    owner_auth               jsonb NOT NULL,
    source_auth              jsonb NOT NULL,
    stream_epoch             text NOT NULL,
    stream_created_ns        bigint NOT NULL,
    stream_seq               bigint NOT NULL,
    wire_digest              bytea NOT NULL,
    wire_bytes               bigint NOT NULL,
    published_at             timestamptz,
    expire_at                timestamptz NOT NULL,
    state                    text NOT NULL,
    cause                    text NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_entry PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_entry_position CHECK (position>0 AND stream_seq>0 AND stream_created_ns>0),
    CONSTRAINT ck_rule_sub_entry_state CHECK (state IN ('INDEXING','AVAILABLE','MISSING')),
    CONSTRAINT ck_rule_sub_entry_digest CHECK (octet_length(wire_digest)=32)
);

CREATE UNIQUE INDEX uk_rule_sub_entry_position ON rule_sub_entry (tenant_id, subscription_id, position);
CREATE UNIQUE INDEX uk_rule_sub_entry_action ON rule_sub_entry (tenant_id, action_id);
CREATE UNIQUE INDEX uk_rule_sub_entry_dispatch ON rule_sub_entry (tenant_id, dispatch_id);
CREATE UNIQUE INDEX uk_rule_sub_entry_seq ON rule_sub_entry (tenant_id, stream_epoch, stream_created_ns, stream_seq);
CREATE INDEX idx_rule_sub_entry_expiry ON rule_sub_entry (tenant_id, subscription_id, expire_at, position);
CREATE INDEX idx_rule_sub_entry_cleanup ON rule_sub_entry (tenant_id, expire_at, id);
CREATE INDEX idx_rule_sub_entry_pending ON rule_sub_entry (tenant_id, subscription_id, position) WHERE state='INDEXING';

COMMENT ON TABLE rule_sub_entry IS '按租户和订阅定位消息原序号的热索引，不保存密文或明文（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_entry.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_entry.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_entry.subscription_id IS '所属订阅';
COMMENT ON COLUMN rule_sub_entry.position IS '由订阅头部原子分配的业务位置';
COMMENT ON COLUMN rule_sub_entry.action_id IS '原规则动作标识';
COMMENT ON COLUMN rule_sub_entry.dispatch_id IS '原派发意图标识';
COMMENT ON COLUMN rule_sub_entry.subscription_revision IS '首次批准的订阅修订';
COMMENT ON COLUMN rule_sub_entry.owner_auth IS '原启用授权者及三项代次';
COMMENT ON COLUMN rule_sub_entry.source_auth IS '原发布动作授权及来源成员段';
COMMENT ON COLUMN rule_sub_entry.stream_epoch IS '原始流的部署代次';
COMMENT ON COLUMN rule_sub_entry.stream_created_ns IS '流创建时刻（UTC 纳秒）';
COMMENT ON COLUMN rule_sub_entry.stream_seq IS '首次发布回执对应的流序号';
COMMENT ON COLUMN rule_sub_entry.wire_digest IS '已获准消息体的 SHA-256 摘要';
COMMENT ON COLUMN rule_sub_entry.wire_bytes IS '保守计费字节数';
COMMENT ON COLUMN rule_sub_entry.published_at IS '原序号实际写入流的时间';
COMMENT ON COLUMN rule_sub_entry.expire_at IS '逻辑到期终点（不含），只能收缩';
COMMENT ON COLUMN rule_sub_entry.state IS '原序号索引状态';
COMMENT ON COLUMN rule_sub_entry.cause IS '位置不可用的原因码';
COMMENT ON COLUMN rule_sub_entry.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_entry.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_entry.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_entry.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_entry ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_entry FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_entry_tenant ON rule_sub_entry
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅供本地和测试环境回退。生产环境只前滚。
DROP TABLE IF EXISTS rule_sub_entry;
DROP TABLE IF EXISTS rule_sub_dispatch;
