-- +goose Up
CREATE TABLE alarm_candidate (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    alarm_id                 uuid NOT NULL,
    policy_id                uuid NOT NULL,
    opening_revision         bigint NOT NULL,
    origin_action_id         uuid NOT NULL,
    stage                    bigint NOT NULL,
    disposition              text NOT NULL,
    bucket_id                uuid,
    notification_id          uuid,
    recheck_at               timestamptz,
    snapshot                 jsonb NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_candidate PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_candidate_stage ON alarm_candidate (tenant_id, alarm_id, stage);
CREATE INDEX idx_alarm_candidate_bucket ON alarm_candidate (tenant_id, bucket_id, id) WHERE notification_id IS NULL;
CREATE INDEX idx_alarm_candidate_notification ON alarm_candidate (tenant_id, notification_id, id);
CREATE INDEX idx_alarm_candidate_recheck ON alarm_candidate (tenant_id, policy_id, id) WHERE recheck_at IS NOT NULL;
CREATE INDEX idx_alarm_candidate_time ON alarm_candidate (tenant_id, updated_at);

COMMENT ON TABLE alarm_candidate IS '处置意图成员，终态只关联一份实际通知（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_candidate.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_candidate.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_candidate.alarm_id IS '实例';
COMMENT ON COLUMN alarm_candidate.policy_id IS '策略';
COMMENT ON COLUMN alarm_candidate.opening_revision IS '处置策略修订';
COMMENT ON COLUMN alarm_candidate.origin_action_id IS '原始开单动作';
COMMENT ON COLUMN alarm_candidate.stage IS '处置阶段';
COMMENT ON COLUMN alarm_candidate.disposition IS '最终或当前阻断结论';
COMMENT ON COLUMN alarm_candidate.bucket_id IS '汇总桶';
COMMENT ON COLUMN alarm_candidate.notification_id IS '正式通知';
COMMENT ON COLUMN alarm_candidate.recheck_at IS '待复核的时间';
COMMENT ON COLUMN alarm_candidate.snapshot IS '有界候选及原始引用';
COMMENT ON COLUMN alarm_candidate.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_candidate.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_candidate.created_by IS '创建主体';
COMMENT ON COLUMN alarm_candidate.updated_by IS '最后修改主体';

ALTER TABLE alarm_candidate ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_candidate FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_candidate_tenant ON alarm_candidate
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_bucket (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    policy_id                uuid NOT NULL,
    opening_revision         bigint NOT NULL,
    level                    bigint NOT NULL,
    stage                    bigint NOT NULL,
    route_id                 uuid NOT NULL,
    route_revision           bigint NOT NULL,
    window_start             timestamptz NOT NULL,
    due_at                   timestamptz NOT NULL,
    sealed                   boolean NOT NULL,
    done                     boolean NOT NULL,
    snapshot                 jsonb NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_bucket PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_alarm_bucket_window ON alarm_bucket (tenant_id, policy_id, opening_revision, level, stage, route_id, route_revision, window_start);
CREATE INDEX idx_alarm_bucket_due ON alarm_bucket (tenant_id, due_at) WHERE NOT sealed;

COMMENT ON TABLE alarm_bucket IS '封闭成员集的风暴合并窗口（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_bucket.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_bucket.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_bucket.policy_id IS '处置策略';
COMMENT ON COLUMN alarm_bucket.opening_revision IS '处置修订';
COMMENT ON COLUMN alarm_bucket.level IS '首发级别';
COMMENT ON COLUMN alarm_bucket.stage IS '处置阶段';
COMMENT ON COLUMN alarm_bucket.route_id IS '路由';
COMMENT ON COLUMN alarm_bucket.route_revision IS '路由修订';
COMMENT ON COLUMN alarm_bucket.window_start IS '窗口起点';
COMMENT ON COLUMN alarm_bucket.due_at IS '计划封桶时间';
COMMENT ON COLUMN alarm_bucket.sealed IS '已封闭';
COMMENT ON COLUMN alarm_bucket.done IS '已全部处理';
COMMENT ON COLUMN alarm_bucket.snapshot IS '锁定的分组维度与当前分组号';
COMMENT ON COLUMN alarm_bucket.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_bucket.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_bucket.created_by IS '创建主体';
COMMENT ON COLUMN alarm_bucket.updated_by IS '最后修改主体';

ALTER TABLE alarm_bucket ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_bucket FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_bucket_tenant ON alarm_bucket
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_timer (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    kind                     text NOT NULL,
    timer_key                uuid NOT NULL,
    version                  bigint NOT NULL,
    fire_at                  timestamptz NOT NULL,
    payload_digest           bytea NOT NULL,
    fire_id                  uuid,
    state                    text NOT NULL,
    next_check_at            timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_timer PRIMARY KEY (id),
    CONSTRAINT ck_alarm_timer_positive CHECK (version > 0),
    CONSTRAINT ck_alarm_timer_digest CHECK (octet_length(payload_digest) = 32)
);

CREATE UNIQUE INDEX uk_alarm_timer_version ON alarm_timer (tenant_id, kind, timer_key, version);
CREATE INDEX idx_alarm_timer_pending ON alarm_timer (tenant_id, next_check_at) WHERE next_check_at IS NOT NULL;

COMMENT ON TABLE alarm_timer IS '原始调度意图及权威响应（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_timer.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_timer.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_timer.kind IS '定时器种类';
COMMENT ON COLUMN alarm_timer.timer_key IS '实例或桶';
COMMENT ON COLUMN alarm_timer.version IS '本业务代次';
COMMENT ON COLUMN alarm_timer.fire_at IS '计划时刻';
COMMENT ON COLUMN alarm_timer.payload_digest IS '空载荷摘要';
COMMENT ON COLUMN alarm_timer.fire_id IS '调度实际到期标识';
COMMENT ON COLUMN alarm_timer.state IS '登记、取消和到期状态';
COMMENT ON COLUMN alarm_timer.next_check_at IS '逾期待查证时刻';
COMMENT ON COLUMN alarm_timer.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_timer.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_timer.created_by IS '创建主体';
COMMENT ON COLUMN alarm_timer.updated_by IS '最后修改主体';

ALTER TABLE alarm_timer ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_timer FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_timer_tenant ON alarm_timer
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE alarm_notification (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    action_id                uuid NOT NULL,
    outbox_id                uuid NOT NULL,
    request_digest           bytea NOT NULL,
    body                     bytea NOT NULL,
    snapshot                 jsonb NOT NULL,
    bucket_id                uuid,
    candidate_id             uuid,
    group_no                 bigint NOT NULL,
    result_revision          bigint NOT NULL,
    receipt_pending          bigint NOT NULL,
    reconcile_until          timestamptz,
    expires_at               timestamptz NOT NULL,
    next_check_at            timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_alarm_notification PRIMARY KEY (id),
    CONSTRAINT ck_alarm_notification_digest CHECK (octet_length(request_digest) = 32)
);

CREATE UNIQUE INDEX uk_alarm_notification_action ON alarm_notification (tenant_id, action_id);
CREATE UNIQUE INDEX uk_alarm_notification_bucket ON alarm_notification (tenant_id, bucket_id, group_no) WHERE bucket_id IS NOT NULL;
CREATE UNIQUE INDEX uk_alarm_notification_direct ON alarm_notification (tenant_id, candidate_id) WHERE candidate_id IS NOT NULL;
CREATE INDEX idx_alarm_notification_receipt ON alarm_notification (tenant_id, next_check_at) WHERE next_check_at IS NOT NULL;

COMMENT ON TABLE alarm_notification IS '等待通知服务接管或有待核实结果的实际请求（租户级，启用 RLS）';
COMMENT ON COLUMN alarm_notification.id IS '记录标识（UUIDv7）';
COMMENT ON COLUMN alarm_notification.tenant_id IS '所属租户';
COMMENT ON COLUMN alarm_notification.action_id IS '本次处置的唯一动作';
COMMENT ON COLUMN alarm_notification.outbox_id IS '原始发件箱标识';
COMMENT ON COLUMN alarm_notification.request_digest IS '按跨服务规范计算的业务摘要';
COMMENT ON COLUMN alarm_notification.body IS '原始通知 protobuf';
COMMENT ON COLUMN alarm_notification.snapshot IS '不含联系方式的请求及最后回执快照';
COMMENT ON COLUMN alarm_notification.bucket_id IS '所属汇总桶';
COMMENT ON COLUMN alarm_notification.candidate_id IS '直发候选';
COMMENT ON COLUMN alarm_notification.group_no IS '汇总分组号';
COMMENT ON COLUMN alarm_notification.result_revision IS '已对账的最后修订';
COMMENT ON COLUMN alarm_notification.receipt_pending IS '待查证逻辑目标数';
COMMENT ON COLUMN alarm_notification.reconcile_until IS '回证核实截止';
COMMENT ON COLUMN alarm_notification.expires_at IS '派发失效时间';
COMMENT ON COLUMN alarm_notification.next_check_at IS '下次回查时间';
COMMENT ON COLUMN alarm_notification.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN alarm_notification.updated_at IS '最后变更时刻（UTC）';
COMMENT ON COLUMN alarm_notification.created_by IS '创建主体';
COMMENT ON COLUMN alarm_notification.updated_by IS '最后修改主体';

ALTER TABLE alarm_notification ENABLE ROW LEVEL SECURITY;
ALTER TABLE alarm_notification FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_alarm_notification_tenant ON alarm_notification
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅本地与测试环境回退。生产环境只前滚。
DROP TABLE IF EXISTS alarm_notification;
DROP TABLE IF EXISTS alarm_timer;
DROP TABLE IF EXISTS alarm_bucket;
DROP TABLE IF EXISTS alarm_candidate;
