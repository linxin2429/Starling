-- 托管订阅。全部逻辑关联及后台清理均在租户作用域内操作。
-- +goose Up
CREATE TABLE rule_sub_lease (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    group_id                 uuid NOT NULL,
    generation               bigint NOT NULL,
    position                 bigint NOT NULL,
    attempt                  bigint NOT NULL,
    group_revision           bigint NOT NULL,
    recipient                jsonb NOT NULL,
    delivery_count           bigint NOT NULL,
    failures                 bigint NOT NULL,
    token_hash               bytea,
    first_at                 timestamptz,
    lease_until              timestamptz,
    visible_at               timestamptz,
    acked_at                 timestamptz,
    stub_until               timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_lease PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_lease_position CHECK (generation>0 AND position>0 AND attempt>0),
    CONSTRAINT ck_rule_sub_lease_count CHECK (delivery_count>0 AND failures>=0),
    CONSTRAINT ck_rule_sub_lease_hash CHECK (octet_length(token_hash)=32)
);

CREATE UNIQUE INDEX uk_rule_sub_lease_position ON rule_sub_lease (tenant_id, group_id, generation, position);
CREATE INDEX idx_rule_sub_lease_token ON rule_sub_lease (tenant_id, token_hash) WHERE token_hash IS NOT NULL;
CREATE INDEX idx_rule_sub_lease_expire ON rule_sub_lease (tenant_id, lease_until) WHERE acked_at IS NULL;
CREATE INDEX idx_rule_sub_lease_visible ON rule_sub_lease (tenant_id, visible_at) WHERE visible_at IS NOT NULL;
CREATE INDEX idx_rule_sub_lease_stub ON rule_sub_lease (tenant_id, stub_until) WHERE acked_at IS NOT NULL;
CREATE INDEX idx_rule_sub_lease_app ON rule_sub_lease (tenant_id, (recipient->>'ID'), (recipient->>'KeyRef')) WHERE acked_at IS NULL;

COMMENT ON TABLE rule_sub_lease IS '未连续确认窗口及短期回执存根，不存储原始回执令牌（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_lease.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_lease.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_lease.group_id IS '所属消费组';
COMMENT ON COLUMN rule_sub_lease.generation IS '领取所属消费代次';
COMMENT ON COLUMN rule_sub_lease.position IS '订阅内位置';
COMMENT ON COLUMN rule_sub_lease.attempt IS '单调递增的领取代次';
COMMENT ON COLUMN rule_sub_lease.group_revision IS '领取时的组授权修订';
COMMENT ON COLUMN rule_sub_lease.recipient IS '原领取应用、密钥引用、应用修订和三项授权代次';
COMMENT ON COLUMN rule_sub_lease.delivery_count IS '有效投递总次数';
COMMENT ON COLUMN rule_sub_lease.failures IS '连续未确认次数';
COMMENT ON COLUMN rule_sub_lease.token_hash IS '回执令牌摘要，撤销后为空';
COMMENT ON COLUMN rule_sub_lease.first_at IS '此次连续领取的首次时间';
COMMENT ON COLUMN rule_sub_lease.lease_until IS '租期终点（不含）';
COMMENT ON COLUMN rule_sub_lease.visible_at IS '否定确认后重新可见时刻';
COMMENT ON COLUMN rule_sub_lease.acked_at IS '客户确认的时刻，不由清理流程写入';
COMMENT ON COLUMN rule_sub_lease.stub_until IS '已确认回执允许幂等复核的终点';
COMMENT ON COLUMN rule_sub_lease.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_lease.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_lease.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_lease.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_lease ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_lease FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_lease_tenant ON rule_sub_lease
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sub_gap (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    group_id                 uuid NOT NULL,
    generation               bigint NOT NULL,
    from_position            bigint NOT NULL,
    through_position         bigint NOT NULL,
    cause                    text NOT NULL,
    earliest_available       bigint NOT NULL,
    last_committed           bigint NOT NULL,
    tail                     bigint NOT NULL,
    resolved_at              timestamptz,
    resolution_id            uuid,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_gap PRIMARY KEY (id, created_at),
    CONSTRAINT ck_rule_sub_gap_span CHECK (generation>0 AND from_position>0 AND through_position BETWEEN from_position AND tail),
    CONSTRAINT ck_rule_sub_gap_cause CHECK (cause IN ('AGE','COUNT','STREAM_EVICTED','INDEX_GAP','RESTORE_GAP','SOURCE_REVOKED'))
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_rule_sub_gap_active ON rule_sub_gap (tenant_id, group_id, generation, from_position, through_position) WHERE resolved_at IS NULL;
CREATE INDEX idx_rule_sub_gap_history ON rule_sub_gap (tenant_id, group_id, created_at DESC, id DESC);

COMMENT ON TABLE rule_sub_gap IS '消费组在指定代次尚未确认且不可交付的位置区间（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_gap.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_gap.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_gap.group_id IS '所属消费组';
COMMENT ON COLUMN rule_sub_gap.generation IS '缺口对应的消费代次';
COMMENT ON COLUMN rule_sub_gap.from_position IS '缺口首位置（含）';
COMMENT ON COLUMN rule_sub_gap.through_position IS '缺口末位置（含）';
COMMENT ON COLUMN rule_sub_gap.cause IS '已核实的缺口原因';
COMMENT ON COLUMN rule_sub_gap.earliest_available IS '发现时的最早可读位置';
COMMENT ON COLUMN rule_sub_gap.last_committed IS '发现时该组连续确认的位置';
COMMENT ON COLUMN rule_sub_gap.tail IS '发现时订阅头部尾位置';
COMMENT ON COLUMN rule_sub_gap.resolved_at IS '处置时间，未处置的缺口禁止删除';
COMMENT ON COLUMN rule_sub_gap.resolution_id IS '处置请求的审计关联标识';
COMMENT ON COLUMN rule_sub_gap.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_gap.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_gap.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_gap.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_gap ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_gap FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_gap_tenant ON rule_sub_gap
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sub_ticket (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    subscription_id          uuid NOT NULL,
    group_id                 uuid NOT NULL,
    token_hash               bytea NOT NULL,
    source_hash              bytea NOT NULL,
    recipient                jsonb NOT NULL,
    revision                 bigint NOT NULL,
    group_revision           bigint NOT NULL,
    generation               bigint NOT NULL,
    expire_at                timestamptz NOT NULL,
    consumed_at              timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_ticket PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_ticket_hash CHECK (octet_length(token_hash)=32 AND octet_length(source_hash)=32),
    CONSTRAINT ck_rule_sub_ticket_ttl CHECK (expire_at<=created_at+interval '30 seconds')
);

CREATE UNIQUE INDEX uk_rule_sub_ticket_token ON rule_sub_ticket (tenant_id, token_hash);
CREATE INDEX idx_rule_sub_ticket_group ON rule_sub_ticket (tenant_id, group_id, generation) WHERE consumed_at IS NULL;
CREATE INDEX idx_rule_sub_ticket_expiry ON rule_sub_ticket (tenant_id, expire_at);
CREATE INDEX idx_rule_sub_ticket_sub ON rule_sub_ticket (tenant_id, subscription_id) WHERE consumed_at IS NULL;

COMMENT ON TABLE rule_sub_ticket IS 'WebSocket 单次握手定位与密钥和来源绑定（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_ticket.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_ticket.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_ticket.subscription_id IS '路径所属订阅';
COMMENT ON COLUMN rule_sub_ticket.group_id IS '已授权的消费组';
COMMENT ON COLUMN rule_sub_ticket.token_hash IS '票据摘要';
COMMENT ON COLUMN rule_sub_ticket.source_hash IS '可信来源地址摘要';
COMMENT ON COLUMN rule_sub_ticket.recipient IS '签发应用、密钥引用、应用修订和三项授权代次';
COMMENT ON COLUMN rule_sub_ticket.revision IS '组配置修订';
COMMENT ON COLUMN rule_sub_ticket.group_revision IS '成员授权修订';
COMMENT ON COLUMN rule_sub_ticket.generation IS '消费代次';
COMMENT ON COLUMN rule_sub_ticket.expire_at IS '最迟兑换时间（不含）';
COMMENT ON COLUMN rule_sub_ticket.consumed_at IS '成功兑换或主动撤销时间';
COMMENT ON COLUMN rule_sub_ticket.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_ticket.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_ticket.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_ticket.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_ticket ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_ticket FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_ticket_tenant ON rule_sub_ticket
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sub_request (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    method                   text NOT NULL,
    request_id               uuid NOT NULL,
    request_hash             bytea NOT NULL,
    result                   jsonb,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_request PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_request_hash CHECK (octet_length(request_hash)=32)
);

CREATE UNIQUE INDEX uk_rule_sub_request_request ON rule_sub_request (tenant_id, method, request_id);
CREATE INDEX idx_rule_sub_request_expiry ON rule_sub_request (tenant_id, created_at);

COMMENT ON TABLE rule_sub_request IS '订阅接口的短期幂等记录，机密结果只记成功标识（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_request.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_request.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_request.method IS '规范化的业务方法';
COMMENT ON COLUMN rule_sub_request.request_id IS '调用方请求标识';
COMMENT ON COLUMN rule_sub_request.request_hash IS '绑定主体、授权和规范请求的摘要';
COMMENT ON COLUMN rule_sub_request.result IS '可安全重放的管理操作或逐项回执结果，机密响应为空';
COMMENT ON COLUMN rule_sub_request.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_request.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_request.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_request.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_request ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_request FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_request_tenant ON rule_sub_request
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sub_slot (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    subscription_id          uuid NOT NULL,
    group_id                 uuid NOT NULL,
    app_id                   uuid NOT NULL,
    kind                     text NOT NULL,
    expire_at                timestamptz NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_slot PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_slot_kind CHECK (kind IN ('pull','session'))
);

CREATE INDEX idx_rule_sub_slot_quota ON rule_sub_slot (tenant_id, kind, expire_at);
CREATE INDEX idx_rule_sub_slot_app ON rule_sub_slot (tenant_id, app_id, group_id);
CREATE INDEX idx_rule_sub_slot_sub ON rule_sub_slot (tenant_id, subscription_id);

COMMENT ON TABLE rule_sub_slot IS '跨副本订阅拉取和连接的短期额度租约（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_slot.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_slot.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_slot.subscription_id IS '所属订阅';
COMMENT ON COLUMN rule_sub_slot.group_id IS '所属消费组';
COMMENT ON COLUMN rule_sub_slot.app_id IS '已认证的消费应用';
COMMENT ON COLUMN rule_sub_slot.kind IS '租约用途';
COMMENT ON COLUMN rule_sub_slot.expire_at IS '配额自动释放的时刻';
COMMENT ON COLUMN rule_sub_slot.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_slot.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_slot.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_slot.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_slot ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_slot FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_slot_tenant ON rule_sub_slot
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅供本地和测试环境回退。生产环境只前滚。
DROP TABLE IF EXISTS rule_sub_slot;
DROP TABLE IF EXISTS rule_sub_request;
DROP TABLE IF EXISTS rule_sub_ticket;
DROP TABLE IF EXISTS rule_sub_gap;
DROP TABLE IF EXISTS rule_sub_lease;
