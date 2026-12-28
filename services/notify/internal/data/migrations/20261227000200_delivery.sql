-- 通知接管、身份、调度工作、跨月定位、投递与站内信。分区由受限迁移身份预建。
-- +goose Up

CREATE TABLE notification_intake (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    mid                      uuid NOT NULL,
    source                   text NOT NULL,
    notification_id          uuid NOT NULL,
    action_id                uuid NOT NULL,
    request_digest           bytea NOT NULL,
    state                    text NOT NULL,
    expires_at               timestamptz NOT NULL,
    payload_cipher           bytea,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notification_intake PRIMARY KEY (id),
    CONSTRAINT ck_notification_intake_digest CHECK (octet_length(request_digest) = 32),
    CONSTRAINT ck_notification_intake_state CHECK (state IN ('pending', 'bound', 'quarantined') AND (state = 'pending') = (payload_cipher IS NOT NULL)),
    CONSTRAINT ck_notification_intake_key_version CHECK (key_version >= 1)
);

CREATE UNIQUE INDEX uk_notification_intake_mid ON notification_intake (tenant_id, mid);
CREATE INDEX idx_notification_intake_expire ON notification_intake (tenant_id, updated_at);

COMMENT ON TABLE notification_intake IS '接管意图，原始来源核实以前不绑定业务身份（租户级）';
COMMENT ON COLUMN notification_intake.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notification_intake.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notification_intake.mid IS '原始消息ID';
COMMENT ON COLUMN notification_intake.source IS '来源服务';
COMMENT ON COLUMN notification_intake.notification_id IS '申请的通知ID';
COMMENT ON COLUMN notification_intake.action_id IS '来源动作ID';
COMMENT ON COLUMN notification_intake.request_digest IS '审核前的规范请求摘要';
COMMENT ON COLUMN notification_intake.state IS '待核验、已接管或隔离';
COMMENT ON COLUMN notification_intake.expires_at IS '来源给定的发送截止';
COMMENT ON COLUMN notification_intake.payload_cipher IS '未核验意图密文，接管完成或隔离后立即清除';
COMMENT ON COLUMN notification_intake.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notification_intake.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notification_intake.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notification_intake.created_by IS '创建主体';
COMMENT ON COLUMN notification_intake.updated_by IS '最后更新主体';

ALTER TABLE notification_intake ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_intake FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notification_intake_tenant ON notification_intake
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notification_identity (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    notification_id          uuid NOT NULL,
    notification_at          timestamptz NOT NULL,
    source                   text NOT NULL,
    action_id                uuid NOT NULL,
    request_digest           bytea NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notification_identity PRIMARY KEY (id),
    CONSTRAINT ck_notification_identity_digest CHECK (octet_length(request_digest) = 32)
);

CREATE UNIQUE INDEX uk_notification_identity_request ON notification_identity (tenant_id, notification_id);
CREATE UNIQUE INDEX uk_notification_identity_source ON notification_identity (tenant_id, source, action_id);
CREATE INDEX idx_notification_identity_retention ON notification_identity (tenant_id, notification_at);

COMMENT ON TABLE notification_identity IS '跨分区通知身份与来源动作的双重唯一键（租户级）';
COMMENT ON COLUMN notification_identity.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notification_identity.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notification_identity.notification_id IS '业务通知ID';
COMMENT ON COLUMN notification_identity.notification_at IS '固定分区创建时刻';
COMMENT ON COLUMN notification_identity.source IS '核验过的来源';
COMMENT ON COLUMN notification_identity.action_id IS '原始动作ID';
COMMENT ON COLUMN notification_identity.request_digest IS '核实后的请求摘要';
COMMENT ON COLUMN notification_identity.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notification_identity.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notification_identity.created_by IS '创建主体';
COMMENT ON COLUMN notification_identity.updated_by IS '最后更新主体';

ALTER TABLE notification_identity ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_identity FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notification_identity_tenant ON notification_identity
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notification (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    source                   text NOT NULL,
    action_id                uuid NOT NULL,
    category                 text NOT NULL,
    actor_id                 uuid,
    root_mid                 uuid,
    route_id                 uuid,
    route_revision           bigint NOT NULL,
    occurred_at              timestamptz NOT NULL,
    expires_at               timestamptz NOT NULL,
    state                    text NOT NULL,
    reason                   text NOT NULL,
    revision                 bigint NOT NULL,
    total_count              bigint NOT NULL,
    pending_count            bigint NOT NULL,
    accepted_count           bigint NOT NULL,
    delivered_count          bigint NOT NULL,
    failed_count             bigint NOT NULL,
    suppressed_count         bigint NOT NULL,
    unknown_count            bigint NOT NULL,
    retryable_count          bigint NOT NULL,
    ever_accepted_count      bigint NOT NULL,
    receipt_pending          bigint NOT NULL,
    reconcile_until          timestamptz,
    request_cipher           bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notification PRIMARY KEY (id, created_at),
    CONSTRAINT ck_notification_range CHECK (revision >= 1 AND total_count BETWEEN 0 AND 500 AND LEAST(pending_count, accepted_count, delivered_count, failed_count, suppressed_count, unknown_count) >= 0),
    CONSTRAINT ck_notification_counts CHECK (total_count = pending_count + accepted_count + delivered_count + failed_count + suppressed_count + unknown_count),
    CONSTRAINT ck_notification_evidence CHECK (retryable_count BETWEEN 0 AND failed_count AND ever_accepted_count BETWEEN 0 AND total_count AND receipt_pending BETWEEN 0 AND accepted_count + unknown_count),
    CONSTRAINT ck_notification_key_version CHECK (key_version >= 1)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_notification_list ON notification (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_notification_trace ON notification (tenant_id, root_mid, created_at);
CREATE INDEX idx_notification_route ON notification (tenant_id, route_id, created_at DESC, id DESC);
CREATE INDEX idx_notification_status ON notification (tenant_id, state, created_at DESC, id DESC);

COMMENT ON TABLE notification IS '逻辑通知及最新结果，计数互斥且守恒（租户级）';
COMMENT ON COLUMN notification.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notification.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notification.source IS '意图来源';
COMMENT ON COLUMN notification.action_id IS '业务动作ID';
COMMENT ON COLUMN notification.category IS '业务分类';
COMMENT ON COLUMN notification.actor_id IS '测试发起人';
COMMENT ON COLUMN notification.root_mid IS '原始跟踪根消息';
COMMENT ON COLUMN notification.route_id IS '路由ID';
COMMENT ON COLUMN notification.route_revision IS '路由修订，渠道测试为零';
COMMENT ON COLUMN notification.occurred_at IS '来源动作发生时刻';
COMMENT ON COLUMN notification.expires_at IS '最迟发起发送时刻';
COMMENT ON COLUMN notification.state IS '当前聚合状态';
COMMENT ON COLUMN notification.reason IS '有限原因码';
COMMENT ON COLUMN notification.revision IS '单调增长的投递结果版本';
COMMENT ON COLUMN notification.total_count IS '逻辑目标总数';
COMMENT ON COLUMN notification.pending_count IS '仍待处理的目标数';
COMMENT ON COLUMN notification.accepted_count IS '仅受理的目标数';
COMMENT ON COLUMN notification.delivered_count IS '已送达目标数';
COMMENT ON COLUMN notification.failed_count IS '失败目标数';
COMMENT ON COLUMN notification.suppressed_count IS '策略抑制目标数';
COMMENT ON COLUMN notification.unknown_count IS '结果不明目标数';
COMMENT ON COLUMN notification.retryable_count IS '满足内部补偿条件的失败目标数';
COMMENT ON COLUMN notification.ever_accepted_count IS '曾被受理的目标数';
COMMENT ON COLUMN notification.receipt_pending IS '尚在查证的目标数';
COMMENT ON COLUMN notification.reconcile_until IS '最晚查证截止';
COMMENT ON COLUMN notification.request_cipher IS '来源、审批、变量与结果的加密快照';
COMMENT ON COLUMN notification.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notification.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notification.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notification.created_by IS '创建主体';
COMMENT ON COLUMN notification.updated_by IS '最后更新主体';

ALTER TABLE notification ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notification_tenant ON notification
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_target_key (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    notification_id          uuid NOT NULL,
    branch_key               text NOT NULL,
    fingerprint_version      bigint NOT NULL,
    recipient_hmac           bytea NOT NULL,
    delivery_id              uuid NOT NULL,
    delivery_at              timestamptz NOT NULL,
    dispatch_id              uuid,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_target_key PRIMARY KEY (id),
    CONSTRAINT ck_notify_target_key_hash CHECK (fingerprint_version > 0 AND octet_length(recipient_hmac) = 32)
);

CREATE UNIQUE INDEX uk_notify_target_key_target ON notify_target_key (tenant_id, notification_id, branch_key, recipient_hmac);
CREATE UNIQUE INDEX uk_notify_target_key_delivery ON notify_target_key (tenant_id, delivery_id);
CREATE INDEX idx_notify_target_key_dispatch ON notify_target_key (tenant_id, dispatch_id, notification_id, delivery_id) WHERE dispatch_id IS NOT NULL;
CREATE INDEX idx_notify_target_key_retention ON notify_target_key (tenant_id, delivery_at);

COMMENT ON TABLE notify_target_key IS '跨月目标去重与物理投递成员映射（租户级）';
COMMENT ON COLUMN notify_target_key.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_target_key.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_target_key.notification_id IS '逻辑通知ID';
COMMENT ON COLUMN notify_target_key.branch_key IS '去重后的渠道种类';
COMMENT ON COLUMN notify_target_key.fingerprint_version IS '按业务时间独立派生的盲索引版本';
COMMENT ON COLUMN notify_target_key.recipient_hmac IS '目的指纹';
COMMENT ON COLUMN notify_target_key.delivery_id IS '逻辑目标ID';
COMMENT ON COLUMN notify_target_key.delivery_at IS '目标分区时刻';
COMMENT ON COLUMN notify_target_key.dispatch_id IS '合并桶或物理派发ID';
COMMENT ON COLUMN notify_target_key.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_target_key.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_target_key.created_by IS '创建主体';
COMMENT ON COLUMN notify_target_key.updated_by IS '最后更新主体';

ALTER TABLE notify_target_key ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_target_key FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_target_key_tenant ON notify_target_key
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notification_delivery (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    notification_id          uuid NOT NULL,
    branch                   bigint NOT NULL,
    channel_id               uuid NOT NULL,
    delivery_capable         boolean NOT NULL,
    channel_kind             text NOT NULL,
    dispatch_id              uuid,
    state                    text NOT NULL,
    reason                   text NOT NULL,
    retryable                boolean NOT NULL,
    receipt_pending          boolean NOT NULL,
    accepted_at              timestamptz,
    delivered_at             timestamptz,
    reconcile_until          timestamptz,
    sli_due_at               timestamptz,
    sli_settled_at           timestamptz,
    sli_result               text,
    recipient_cipher         bytea NOT NULL,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notification_delivery PRIMARY KEY (id, created_at),
    CONSTRAINT ck_notification_delivery_sli CHECK (
        (sli_result IS NULL AND sli_settled_at IS NULL) OR
        (sli_due_at IS NOT NULL AND sli_settled_at IS NOT NULL AND
            sli_result IS NOT NULL AND sli_result IN ('good','bad','excluded'))),
    CONSTRAINT ck_notification_delivery_retry CHECK (NOT retryable OR (state = 'failed' AND accepted_at IS NULL)),
    CONSTRAINT ck_notification_delivery_receipt CHECK (NOT receipt_pending OR state IN ('accepted', 'unknown')),
    CONSTRAINT ck_notification_delivery_branch CHECK (branch BETWEEN 0 AND 7),
    CONSTRAINT ck_notification_delivery_key_version CHECK (key_version >= 1)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_notification_delivery_notice ON notification_delivery (tenant_id, notification_id, created_at DESC, id DESC);
CREATE INDEX idx_notification_delivery_dispatch ON notification_delivery (tenant_id, dispatch_id, created_at) WHERE dispatch_id IS NOT NULL;

CREATE INDEX idx_notification_delivery_sli ON notification_delivery (tenant_id, sli_due_at)
    WHERE sli_due_at IS NOT NULL AND sli_settled_at IS NULL;
CREATE INDEX idx_notification_delivery_pending ON notification_delivery (tenant_id, channel_id, created_at)
    WHERE state IN ('processing', 'queued');

COMMENT ON TABLE notification_delivery IS '逻辑投递及冻结的收件依据（租户级）';
COMMENT ON COLUMN notification_delivery.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notification_delivery.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notification_delivery.notification_id IS '通知ID，分区时刻与本记录相同';
COMMENT ON COLUMN notification_delivery.branch IS '起始分支位置';
COMMENT ON COLUMN notification_delivery.channel_id IS '固定的渠道资源ID，供租户和渠道待办上限检查';
COMMENT ON COLUMN notification_delivery.delivery_capable IS '首次生成时该分支能取得送达证明';
COMMENT ON COLUMN notification_delivery.channel_kind IS '实际使用的渠道';
COMMENT ON COLUMN notification_delivery.dispatch_id IS '物理发送ID，抑制及占位可为空';
COMMENT ON COLUMN notification_delivery.state IS '当前投递结论';
COMMENT ON COLUMN notification_delivery.reason IS '有限原因码';
COMMENT ON COLUMN notification_delivery.retryable IS '是否有明确未受理证据且允许内部补偿';
COMMENT ON COLUMN notification_delivery.receipt_pending IS '是否尚有待查证回执';
COMMENT ON COLUMN notification_delivery.accepted_at IS '首次受理时刻';
COMMENT ON COLUMN notification_delivery.delivered_at IS '最早送达时刻';
COMMENT ON COLUMN notification_delivery.reconcile_until IS '最晚查证时刻';
COMMENT ON COLUMN notification_delivery.sli_due_at IS '单目标即时入箱或未进入派发账本的外发截止时刻';
COMMENT ON COLUMN notification_delivery.sli_settled_at IS '首次结算时刻，超时巡检与终态竞争';
COMMENT ON COLUMN notification_delivery.sli_result IS '达标、超时或因撤权排除';
COMMENT ON COLUMN notification_delivery.recipient_cipher IS '不可扩张的收件范围与投递依据密文';
COMMENT ON COLUMN notification_delivery.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN notification_delivery.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notification_delivery.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notification_delivery.created_by IS '创建主体';
COMMENT ON COLUMN notification_delivery.updated_by IS '最后更新主体';

ALTER TABLE notification_delivery ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_delivery FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notification_delivery_tenant ON notification_delivery
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_batch (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    fingerprint_version      bigint NOT NULL,
    group_hmac               bytea NOT NULL,
    bucket_start             timestamptz NOT NULL,
    member_count             bigint NOT NULL,
    sealed                   boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_batch PRIMARY KEY (id),
    CONSTRAINT ck_notify_batch_count CHECK (member_count BETWEEN 1 AND 50),
    CONSTRAINT ck_notify_batch_digest CHECK (fingerprint_version > 0 AND octet_length(group_hmac) = 32)
);

CREATE UNIQUE INDEX uk_notify_batch_open ON notify_batch (tenant_id, group_hmac, bucket_start) WHERE NOT sealed;
CREATE INDEX idx_notify_batch_retention ON notify_batch (tenant_id, updated_at) WHERE sealed;

COMMENT ON TABLE notify_batch IS '待封口合并桶，封口后不可新增成员（租户级）';
COMMENT ON COLUMN notify_batch.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_batch.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_batch.fingerprint_version IS '按业务时间独立派生的盲索引版本';
COMMENT ON COLUMN notify_batch.group_hmac IS '租户、路由、目标与摘要变体的合并指纹';
COMMENT ON COLUMN notify_batch.bucket_start IS '固定UTC窗口起点';
COMMENT ON COLUMN notify_batch.member_count IS '封口前的成员数';
COMMENT ON COLUMN notify_batch.sealed IS '是否已封口';
COMMENT ON COLUMN notify_batch.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_batch.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_batch.created_by IS '创建主体';
COMMENT ON COLUMN notify_batch.updated_by IS '最后更新主体';

ALTER TABLE notify_batch ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_batch FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_batch_tenant ON notify_batch
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE inbox_identity (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    user_id                  uuid NOT NULL,
    dispatch_id              uuid NOT NULL,
    inbox_id                 uuid NOT NULL,
    inbox_at                 timestamptz NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_inbox_identity PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_inbox_identity_dispatch ON inbox_identity (tenant_id, user_id, dispatch_id);
CREATE UNIQUE INDEX uk_inbox_identity_message ON inbox_identity (tenant_id, inbox_id);
CREATE INDEX idx_inbox_identity_retention ON inbox_identity (tenant_id, inbox_at);

COMMENT ON TABLE inbox_identity IS '跨月站内信定位及去重，删除正文不破坏唯一键（租户级）';
COMMENT ON COLUMN inbox_identity.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN inbox_identity.tenant_id IS '所属租户ID';
COMMENT ON COLUMN inbox_identity.user_id IS '本人用户ID';
COMMENT ON COLUMN inbox_identity.dispatch_id IS '唯一物理发送ID';
COMMENT ON COLUMN inbox_identity.inbox_id IS '站内信ID';
COMMENT ON COLUMN inbox_identity.inbox_at IS '固定消息分区时刻';
COMMENT ON COLUMN inbox_identity.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN inbox_identity.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN inbox_identity.created_by IS '创建主体';
COMMENT ON COLUMN inbox_identity.updated_by IS '最后更新主体';

ALTER TABLE inbox_identity ENABLE ROW LEVEL SECURITY;
ALTER TABLE inbox_identity FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_inbox_identity_tenant ON inbox_identity
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE inbox_message (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    user_id                  uuid NOT NULL,
    dispatch_id              uuid NOT NULL,
    category                 text NOT NULL,
    read_at                  timestamptz,
    deleted_at               timestamptz,
    revision                 bigint NOT NULL,
    content_cipher           bytea,
    -- PG-57、PG-63：按 tenant_data_key.version 与信封版本约定，使用带正数约束的 integer。
    -- squawk-ignore prefer-bigint-over-int
    key_version              integer NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_inbox_message PRIMARY KEY (id, created_at),
    CONSTRAINT ck_inbox_message_deleted CHECK ((deleted_at IS NULL) = (content_cipher IS NOT NULL)),
    CONSTRAINT ck_inbox_message_revision CHECK (revision > 0),
    CONSTRAINT ck_inbox_message_key_version CHECK (key_version >= 1)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_inbox_message_messages ON inbox_message (tenant_id, user_id, created_at DESC, id DESC) WHERE deleted_at IS NULL;
CREATE INDEX idx_inbox_message_unread ON inbox_message (tenant_id, user_id, created_at DESC) WHERE deleted_at IS NULL AND read_at IS NULL;

COMMENT ON TABLE inbox_message IS '本人站内信，只允许按租户和用户读取（租户级）';
COMMENT ON COLUMN inbox_message.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN inbox_message.tenant_id IS '所属租户ID';
COMMENT ON COLUMN inbox_message.user_id IS '收件用户';
COMMENT ON COLUMN inbox_message.dispatch_id IS '物理发送ID';
COMMENT ON COLUMN inbox_message.category IS '业务分类';
COMMENT ON COLUMN inbox_message.read_at IS '首次已读时间';
COMMENT ON COLUMN inbox_message.deleted_at IS '主动删除时间';
COMMENT ON COLUMN inbox_message.revision IS '消息单调版本';
COMMENT ON COLUMN inbox_message.content_cipher IS '加密主题与正文，删除时清空';
COMMENT ON COLUMN inbox_message.key_version IS '租户数据密钥版本';
COMMENT ON COLUMN inbox_message.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN inbox_message.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN inbox_message.created_by IS '创建主体';
COMMENT ON COLUMN inbox_message.updated_by IS '最后更新主体';

ALTER TABLE inbox_message ENABLE ROW LEVEL SECURITY;
ALTER TABLE inbox_message FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_inbox_message_tenant ON inbox_message
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_inbox_budget (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    subject_id               uuid NOT NULL,
    dimension                text NOT NULL,
    window_start             timestamptz NOT NULL,
    used                     bigint NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_inbox_budget PRIMARY KEY (id),
    CONSTRAINT ck_notify_inbox_budget_used CHECK (used BETWEEN 0 AND 100)
);

CREATE UNIQUE INDEX uk_notify_inbox_budget_slot ON notify_inbox_budget (tenant_id, dimension, subject_id, window_start);
CREATE INDEX idx_notify_inbox_budget_expiry ON notify_inbox_budget (tenant_id, window_start);

COMMENT ON TABLE notify_inbox_budget IS '站内信每秒配额，写入失败同事务回滚（租户级）';
COMMENT ON COLUMN notify_inbox_budget.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_inbox_budget.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_inbox_budget.subject_id IS '限额主体，租户或用户ID';
COMMENT ON COLUMN notify_inbox_budget.dimension IS '租户级或本人级';
COMMENT ON COLUMN notify_inbox_budget.window_start IS 'UTC自然秒';
COMMENT ON COLUMN notify_inbox_budget.used IS '已用配额';
COMMENT ON COLUMN notify_inbox_budget.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_inbox_budget.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_inbox_budget.created_by IS '创建主体';
COMMENT ON COLUMN notify_inbox_budget.updated_by IS '最后更新主体';

ALTER TABLE notify_inbox_budget ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_inbox_budget FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_inbox_budget_tenant ON notify_inbox_budget
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_due (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    shard                    bigint NOT NULL,
    due_at                   timestamptz,
    turn                     bigint NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_due PRIMARY KEY (id),
    CONSTRAINT ck_notify_due_shard CHECK (shard BETWEEN 0 AND 63),
    CONSTRAINT ck_notify_due_turn CHECK (turn >= 0)
);

CREATE UNIQUE INDEX uk_notify_due_tenant ON notify_due (tenant_id);
CREATE INDEX idx_notify_due_scan ON notify_due (turn, due_at, tenant_id) WHERE due_at IS NOT NULL;

COMMENT ON TABLE notify_due IS '租户常驻候选索引，平台角色只能读取候选键与调度时间（租户级）';
COMMENT ON COLUMN notify_due.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_due.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_due.shard IS '稳定分片';
COMMENT ON COLUMN notify_due.due_at IS '最早唤醒时间，无任务时为空';
COMMENT ON COLUMN notify_due.turn IS '已领取的轮次';
COMMENT ON COLUMN notify_due.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_due.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_due.created_by IS '创建主体';
COMMENT ON COLUMN notify_due.updated_by IS '最后更新主体';

ALTER TABLE notify_due ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_due FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_due_tenant ON notify_due
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_work (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    kind                     text NOT NULL,
    object_id                uuid NOT NULL,
    trace_parent             text,
    due_at                   timestamptz NOT NULL,
    generation               bigint NOT NULL,
    lease_until              timestamptz,
    finished_at              timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_work PRIMARY KEY (id),
    CONSTRAINT ck_notify_work_kind CHECK (kind IN ('resolve', 'deliver', 'expire')),
    CONSTRAINT ck_notify_work_generation CHECK (generation >= 0)
);

CREATE UNIQUE INDEX uk_notify_work_task ON notify_work (tenant_id, kind, object_id);
CREATE INDEX idx_notify_work_active ON notify_work (tenant_id, due_at, id) WHERE finished_at IS NULL;
CREATE INDEX idx_notify_work_leases ON notify_work (tenant_id, lease_until) WHERE lease_until IS NOT NULL;
CREATE INDEX idx_notify_work_retention ON notify_work (tenant_id, finished_at) WHERE finished_at IS NOT NULL;

COMMENT ON TABLE notify_work IS '本地解析和封口的待办及短租约（租户级）';
COMMENT ON COLUMN notify_work.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_work.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_work.kind IS '待办类别';
COMMENT ON COLUMN notify_work.trace_parent IS '上游跨度链接，仅 W3C traceparent，不持久化 baggage';
COMMENT ON COLUMN notify_work.object_id IS '消息或合并桶ID';
COMMENT ON COLUMN notify_work.due_at IS '可领取时刻';
COMMENT ON COLUMN notify_work.generation IS '领取代次';
COMMENT ON COLUMN notify_work.lease_until IS '租约过期时间';
COMMENT ON COLUMN notify_work.finished_at IS '完成时间';
COMMENT ON COLUMN notify_work.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_work.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_work.created_by IS '创建主体';
COMMENT ON COLUMN notify_work.updated_by IS '最后更新主体';

ALTER TABLE notify_work ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_work FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_work_tenant ON notify_work
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_check (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    planned_date             date NOT NULL,
    last_tenant              uuid,
    gap_days                 bigint NOT NULL,
    checked_count            bigint NOT NULL,
    issue_count              bigint NOT NULL,
    oldest_pending           timestamptz,
    finished_at              timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_check PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_notify_check_date ON notify_check (tenant_id, planned_date);

COMMENT ON TABLE notify_check IS '每日按UTC计划的巡检进度，记录缺口与发现数（租户级）';
COMMENT ON COLUMN notify_check.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_check.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_check.planned_date IS '计划日期';
COMMENT ON COLUMN notify_check.last_tenant IS '最近完成的租户';
COMMENT ON COLUMN notify_check.gap_days IS '合并补查的漏日数';
COMMENT ON COLUMN notify_check.checked_count IS '已检查租户数';
COMMENT ON COLUMN notify_check.issue_count IS '异常数';
COMMENT ON COLUMN notify_check.oldest_pending IS '扫描到仍有业务引用的最早时间，供分区维护判断安全边界';
COMMENT ON COLUMN notify_check.finished_at IS '检查结束时刻';
COMMENT ON COLUMN notify_check.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_check.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_check.created_by IS '创建主体';
COMMENT ON COLUMN notify_check.updated_by IS '最后更新主体';

ALTER TABLE notify_check ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_check FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_check_tenant ON notify_check
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE notify_issue (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    stage                    text NOT NULL,
    object_id                uuid NOT NULL,
    resolved_at              timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_issue PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_notify_issue_pending ON notify_issue (tenant_id, stage, object_id) WHERE resolved_at IS NULL;

COMMENT ON TABLE notify_issue IS '隔离的身份冲突或巡检异常，等待人工处理（租户级）';
COMMENT ON COLUMN notify_issue.id IS '记录ID（UUIDv7）';
COMMENT ON COLUMN notify_issue.tenant_id IS '所属租户ID';
COMMENT ON COLUMN notify_issue.stage IS '异常类别';
COMMENT ON COLUMN notify_issue.object_id IS '发生异常的对象';
COMMENT ON COLUMN notify_issue.resolved_at IS '人工处理时间';
COMMENT ON COLUMN notify_issue.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN notify_issue.updated_at IS '最近变更时间（UTC）';
COMMENT ON COLUMN notify_issue.created_by IS '创建主体';
COMMENT ON COLUMN notify_issue.updated_by IS '最后更新主体';

ALTER TABLE notify_issue ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_issue FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_issue_tenant ON notify_issue
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅供本地及测试回退，生产环境只前滚。
DROP TABLE IF EXISTS notify_issue;
DROP TABLE IF EXISTS notify_check;
DROP TABLE IF EXISTS notify_work;
DROP TABLE IF EXISTS notify_due;
DROP TABLE IF EXISTS notify_inbox_budget;
DROP TABLE IF EXISTS inbox_message;
DROP TABLE IF EXISTS inbox_identity;
DROP TABLE IF EXISTS notify_batch;
DROP TABLE IF EXISTS notification_delivery;
DROP TABLE IF EXISTS notify_target_key;
DROP TABLE IF EXISTS notification;
DROP TABLE IF EXISTS notification_identity;
DROP TABLE IF EXISTS notification_intake;
