-- 托管订阅。全部逻辑关联及后台清理均在租户作用域内操作。
-- +goose Up
CREATE TABLE rule_subscription (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    display_name             text NOT NULL,
    sources                  jsonb NOT NULL,
    fields                   jsonb NOT NULL,
    schema_revision          bigint NOT NULL,
    retention_us             bigint NOT NULL,
    max_messages             bigint NOT NULL,
    enabled                  boolean NOT NULL,
    owner_auth               jsonb NOT NULL,
    revision                 bigint NOT NULL,
    deleted_at               timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_subscription PRIMARY KEY (id),
    CONSTRAINT ck_rule_subscription_name CHECK (char_length(display_name) BETWEEN 1 AND 128),
    CONSTRAINT ck_rule_subscription_revision CHECK (revision>0 AND schema_revision>0),
    CONSTRAINT ck_rule_subscription_retention CHECK (retention_us BETWEEN 3600000000 AND 259200000000 AND max_messages BETWEEN 1 AND 1000000)
);

CREATE UNIQUE INDEX uk_rule_subscription_name ON rule_subscription (tenant_id, display_name) WHERE deleted_at IS NULL;
CREATE INDEX idx_rule_subscription_list ON rule_subscription (tenant_id, id) WHERE deleted_at IS NULL;
CREATE INDEX idx_rule_subscription_creator ON rule_subscription (tenant_id, created_by, id) WHERE deleted_at IS NULL;

COMMENT ON TABLE rule_subscription IS '托管订阅的不可变投影契约、当前保留策略和启用授权（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_subscription.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_subscription.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_subscription.display_name IS '租户内活动订阅的显示名称';
COMMENT ON COLUMN rule_subscription.sources IS '允许的事件来源、产品和主题类别';
COMMENT ON COLUMN rule_subscription.fields IS '获准的标量投影字段及精度约束';
COMMENT ON COLUMN rule_subscription.schema_revision IS '只读投影契约修订';
COMMENT ON COLUMN rule_subscription.retention_us IS '当前逻辑保留时间（微秒）';
COMMENT ON COLUMN rule_subscription.max_messages IS '最新允许保留的位置数';
COMMENT ON COLUMN rule_subscription.enabled IS '是否允许发布和消费';
COMMENT ON COLUMN rule_subscription.owner_auth IS '最近启用时的授权主体和三项代次';
COMMENT ON COLUMN rule_subscription.revision IS '仅配置操作增加的资源修订';
COMMENT ON COLUMN rule_subscription.deleted_at IS '删除墓碑时刻';
COMMENT ON COLUMN rule_subscription.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_subscription.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_subscription.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_subscription.updated_by IS '最后更新主体标识';

ALTER TABLE rule_subscription ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_subscription FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_subscription_tenant ON rule_subscription
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sub_head (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    subscription_id          uuid NOT NULL,
    tail                     bigint NOT NULL,
    retention_floor          bigint NOT NULL,
    stream_epoch             text NOT NULL,
    stream_created_ns        bigint NOT NULL,
    revision                 bigint NOT NULL,
    last_indexed_at          timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_head PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_head_bounds CHECK (tail>=0 AND retention_floor BETWEEN 1 AND tail+1 AND revision>0)
);

CREATE UNIQUE INDEX uk_rule_sub_head_sub ON rule_sub_head (tenant_id, subscription_id);

COMMENT ON TABLE rule_sub_head IS '订阅内位置分配和不可倒退的保留下界（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_head.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_head.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_head.subscription_id IS '所属订阅';
COMMENT ON COLUMN rule_sub_head.tail IS '已取得正式发布回执的末尾位置';
COMMENT ON COLUMN rule_sub_head.retention_floor IS '条数限制确定的首个允许位置';
COMMENT ON COLUMN rule_sub_head.stream_epoch IS '运维维护的总线代次';
COMMENT ON COLUMN rule_sub_head.stream_created_ns IS '流创建时刻（UTC 纳秒，未发布时为零）';
COMMENT ON COLUMN rule_sub_head.revision IS '头记录变更序号，不参与配置修订';
COMMENT ON COLUMN rule_sub_head.last_indexed_at IS '最近一次索引证据核齐时刻';
COMMENT ON COLUMN rule_sub_head.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_head.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_head.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_head.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_head ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_head FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_head_tenant ON rule_sub_head
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_subscription_group (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    subscription_id          uuid NOT NULL,
    display_name             text NOT NULL,
    start_mode               text NOT NULL,
    lease_us                 bigint NOT NULL,
    max_inflight             bigint NOT NULL,
    revision                 bigint NOT NULL,
    group_revision           bigint NOT NULL,
    paused                   boolean NOT NULL,
    poison                   bigint NOT NULL,
    deleted_at               timestamptz,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_subscription_group PRIMARY KEY (id),
    CONSTRAINT ck_rule_subscription_group_name CHECK (char_length(display_name) BETWEEN 1 AND 128),
    CONSTRAINT ck_rule_subscription_group_start CHECK (start_mode IN ('EARLIEST','LATEST')),
    CONSTRAINT ck_rule_subscription_group_window CHECK (max_inflight BETWEEN 1 AND 128 AND lease_us BETWEEN 10000000 AND 120000000),
    CONSTRAINT ck_rule_subscription_group_revision CHECK (revision>0 AND group_revision>0 AND poison>=0)
);

CREATE UNIQUE INDEX uk_rule_subscription_group_name ON rule_subscription_group (tenant_id, subscription_id, display_name) WHERE deleted_at IS NULL;
CREATE INDEX idx_rule_subscription_group_list ON rule_subscription_group (tenant_id, subscription_id, id) WHERE deleted_at IS NULL;

COMMENT ON TABLE rule_subscription_group IS '消费组配置和与消费代次独立的授权修订（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_subscription_group.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_subscription_group.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_subscription_group.subscription_id IS '所属订阅';
COMMENT ON COLUMN rule_subscription_group.display_name IS '订阅内活动消费组的显示名称';
COMMENT ON COLUMN rule_subscription_group.start_mode IS '建组时选择的起点';
COMMENT ON COLUMN rule_subscription_group.lease_us IS '首次领取的租期（微秒）';
COMMENT ON COLUMN rule_subscription_group.max_inflight IS '未连续确认窗口大小';
COMMENT ON COLUMN rule_subscription_group.revision IS '资源配置修订';
COMMENT ON COLUMN rule_subscription_group.group_revision IS '成员授权修订';
COMMENT ON COLUMN rule_subscription_group.paused IS '已暂停领取和续租';
COMMENT ON COLUMN rule_subscription_group.poison IS '连续失败触发暂停的位置，零表示无';
COMMENT ON COLUMN rule_subscription_group.deleted_at IS '删除墓碑时刻';
COMMENT ON COLUMN rule_subscription_group.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_subscription_group.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_subscription_group.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_subscription_group.updated_by IS '最后更新主体标识';

ALTER TABLE rule_subscription_group ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_subscription_group FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_subscription_group_tenant ON rule_subscription_group
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_group_member (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    group_id                 uuid NOT NULL,
    app_id                   uuid NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_group_member PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_group_member_member ON rule_group_member (tenant_id, group_id, app_id);
CREATE INDEX idx_rule_group_member_app ON rule_group_member (tenant_id, app_id, group_id);

COMMENT ON TABLE rule_group_member IS '消费组当前允许的应用清单（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_group_member.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_group_member.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_group_member.group_id IS '所属消费组';
COMMENT ON COLUMN rule_group_member.app_id IS '获准的消费应用';
COMMENT ON COLUMN rule_group_member.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_group_member.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_group_member.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_group_member.updated_by IS '最后更新主体标识';

ALTER TABLE rule_group_member ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_group_member FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_group_member_tenant ON rule_group_member
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_group_cursor (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    group_id                 uuid NOT NULL,
    generation               bigint NOT NULL,
    anchor                   bigint NOT NULL,
    committed                bigint NOT NULL,
    issued                   bigint NOT NULL,
    read_floor               bigint NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_group_cursor PRIMARY KEY (id),
    CONSTRAINT ck_rule_group_cursor_bounds CHECK (generation>0 AND read_floor>0 AND anchor>=read_floor-1 AND committed>=anchor AND issued BETWEEN committed AND committed+128)
);

CREATE UNIQUE INDEX uk_rule_group_cursor_group ON rule_group_cursor (tenant_id, group_id);

COMMENT ON TABLE rule_group_cursor IS '消费组内连续确认位置及未连续确认窗口（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_group_cursor.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_group_cursor.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_group_cursor.group_id IS '所属消费组';
COMMENT ON COLUMN rule_group_cursor.generation IS '仅由重定位增加的消费代次';
COMMENT ON COLUMN rule_group_cursor.anchor IS '本代起始位置减一';
COMMENT ON COLUMN rule_group_cursor.committed IS '已连续确认的最高位置';
COMMENT ON COLUMN rule_group_cursor.issued IS '纳入当前窗口的最高位置';
COMMENT ON COLUMN rule_group_cursor.read_floor IS '建组时确定的可读下界，不得因重定位越过';
COMMENT ON COLUMN rule_group_cursor.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_group_cursor.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_group_cursor.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_group_cursor.updated_by IS '最后更新主体标识';

ALTER TABLE rule_group_cursor ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_group_cursor FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_group_cursor_tenant ON rule_group_cursor
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_sub_budget (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    allocated                bigint NOT NULL,
    tokens                   bigint NOT NULL,
    refilled_at              timestamptz NOT NULL,
    pending_count            bigint NOT NULL,
    pending_bytes            bigint NOT NULL,
    backpressure             boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_rule_sub_budget PRIMARY KEY (id),
    CONSTRAINT ck_rule_sub_budget_budget CHECK (allocated>=0 AND tokens>=0 AND pending_count>=0 AND pending_bytes>=0)
);

CREATE UNIQUE INDEX uk_rule_sub_budget_tenant ON rule_sub_budget (tenant_id);

COMMENT ON TABLE rule_sub_budget IS '租户的静态订阅容量预留和发布字节令牌桶（租户级，强制执行行级安全策略）';
COMMENT ON COLUMN rule_sub_budget.id IS '记录唯一标识（UUIDv7）';
COMMENT ON COLUMN rule_sub_budget.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_sub_budget.allocated IS '已预留活跃位置数';
COMMENT ON COLUMN rule_sub_budget.tokens IS '仍可写入的保守字节数';
COMMENT ON COLUMN rule_sub_budget.refilled_at IS '计费桶上次补充的时刻';
COMMENT ON COLUMN rule_sub_budget.pending_count IS '已接管但尚未取得发布回执的消息数';
COMMENT ON COLUMN rule_sub_budget.pending_bytes IS '仍等待发布的冻结密文字节数';
COMMENT ON COLUMN rule_sub_budget.backpressure IS '共享传输故障已达到停止接管的高水位';
COMMENT ON COLUMN rule_sub_budget.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_sub_budget.updated_at IS '最后更新时刻（UTC）';
COMMENT ON COLUMN rule_sub_budget.created_by IS '创建主体标识';
COMMENT ON COLUMN rule_sub_budget.updated_by IS '最后更新主体标识';

ALTER TABLE rule_sub_budget ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_sub_budget FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_sub_budget_tenant ON rule_sub_budget
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅供本地和测试环境回退。生产环境只前滚。
DROP TABLE IF EXISTS rule_sub_budget;
DROP TABLE IF EXISTS rule_group_cursor;
DROP TABLE IF EXISTS rule_group_member;
DROP TABLE IF EXISTS rule_subscription_group;
DROP TABLE IF EXISTS rule_sub_head;
DROP TABLE IF EXISTS rule_subscription;
