-- iam：审计日志与登录日志（按月分区，只追加，设计文档第 8.2 节、ADR-0028）。
-- 分区由 pkg/db partman 预建（新分区同步启用 RLS 并撤销应用账号的 UPDATE / DELETE / TRUNCATE）；
-- 父表的权限收紧依赖部署的角色名，见 Go 迁移 20261111019000（migrations.go）。
-- +goose Up
CREATE TABLE audit_log (
    id                 uuid        NOT NULL,
    created_at         timestamptz NOT NULL,
    tenant_id          uuid        NOT NULL,
    received_at        timestamptz NOT NULL,
    source             text        NOT NULL,
    actor_type         text        NOT NULL,
    actor_id           text        NOT NULL,
    actor_display_name text        NOT NULL DEFAULT '',
    actor_tenant_id    uuid,
    session_id         text,
    method             text        NOT NULL DEFAULT '',
    permission         text        NOT NULL DEFAULT '',
    action             text        NOT NULL,
    resource_type      text        NOT NULL,
    resource_name      text        NOT NULL DEFAULT '',
    old_value          jsonb,
    new_value          jsonb,
    changed_fields     text[]      NOT NULL DEFAULT '{}',
    is_truncated       boolean     NOT NULL DEFAULT false,
    result             text        NOT NULL,
    error_reason       text        NOT NULL DEFAULT '',
    request_id         text        NOT NULL DEFAULT '',
    trace_id           text        NOT NULL DEFAULT '',
    client_ip          inet,
    source_id          uuid,
    origin_tenant_id   uuid,
    updated_at         timestamptz NOT NULL DEFAULT now(),
    created_by         text        NOT NULL,
    updated_by         text        NOT NULL,
    CONSTRAINT pk_audit_log PRIMARY KEY (id, created_at),
    CONSTRAINT ck_audit_log_source CHECK (source ~ '^[a-z][a-z0-9_]{0,63}$'),
    CONSTRAINT ck_audit_log_actor_type CHECK (actor_type IN ('user', 'app', 'service', 'device', 'unspecified')),
    CONSTRAINT ck_audit_log_actor_id CHECK (char_length(actor_id) <= 128),
    CONSTRAINT ck_audit_log_session_id CHECK (session_id IS NULL OR char_length(session_id) <= 64),
    CONSTRAINT ck_audit_log_action CHECK (action ~ '^[a-z][a-z0-9_]{0,63}$'),
    CONSTRAINT ck_audit_log_resource_type CHECK (char_length(resource_type) BETWEEN 1 AND 128),
    CONSTRAINT ck_audit_log_resource_name CHECK (char_length(resource_name) <= 512),
    CONSTRAINT ck_audit_log_result CHECK (result IN ('succeeded', 'failed')),
    CONSTRAINT ck_audit_log_mirror CHECK ((source_id IS NULL) = (origin_tenant_id IS NULL))
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_audit_log_tenant_id_created_at_id ON audit_log (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_audit_log_tenant_id_origin_tenant_id_created_at ON audit_log (tenant_id, origin_tenant_id, created_at DESC)
    WHERE origin_tenant_id IS NOT NULL;
CREATE INDEX idx_audit_log_tenant_id_resource_type_resource_name_created_at
    ON audit_log (tenant_id, resource_type, resource_name, created_at DESC);
CREATE INDEX idx_audit_log_tenant_id_actor_id_created_at ON audit_log (tenant_id, actor_id, created_at DESC);

COMMENT ON TABLE audit_log IS '业务审计日志（租户级，启用 RLS，按月分区，只追加）：iam-audit 消费 AUDIT 流落库，主键即幂等键；保留期默认 365 天（≥ 180 天）';
COMMENT ON COLUMN audit_log.id IS '审计记录 ID（UUIDv7，等于消息 ce-id；跨租户副本为确定性派生 ID）';
COMMENT ON COLUMN audit_log.created_at IS '事件发生时间（AuditRecord.occur_time），分区键';
COMMENT ON COLUMN audit_log.tenant_id IS '所属租户 ID：被操作数据所属租户；跨租户副本为平台租户';
COMMENT ON COLUMN audit_log.received_at IS 'iam 接收并落库的时间';
COMMENT ON COLUMN audit_log.source IS '产生审计的服务名（等于 subject 第 2 段）';
COMMENT ON COLUMN audit_log.actor_type IS '操作者主体类型：user、app、service、device、unspecified';
COMMENT ON COLUMN audit_log.actor_id IS '操作者 ID（用户 ID、应用 ID、服务名）';
COMMENT ON COLUMN audit_log.actor_display_name IS '操作者显示名，空串表示未知';
COMMENT ON COLUMN audit_log.actor_tenant_id IS '操作者所属租户（代租户时为平台租户）；为空表示服务等无租户主体';
COMMENT ON COLUMN audit_log.session_id IS '操作者会话 ID（用户主体的 sid）；为空表示非用户主体';
COMMENT ON COLUMN audit_log.method IS 'gRPC 方法全名；空串表示非 RPC 触发（消费者、定时任务）';
COMMENT ON COLUMN audit_log.permission IS '方法声明的权限码；空串表示无权限码';
COMMENT ON COLUMN audit_log.action IS '动作（小写过去式），如 created、updated、deleted';
COMMENT ON COLUMN audit_log.resource_type IS '资源类型，如 iam.iot/User';
COMMENT ON COLUMN audit_log.resource_name IS '资源名，如 users/<id>；空串表示无具体资源';
COMMENT ON COLUMN audit_log.old_value IS '变更前的值（生产方已脱敏，≤ 32 KiB）；为空表示创建类操作或已截断丢弃';
COMMENT ON COLUMN audit_log.new_value IS '变更后的值（生产方已脱敏，≤ 32 KiB）；为空表示删除类操作或已截断丢弃';
COMMENT ON COLUMN audit_log.changed_fields IS '发生变化的字段路径（lower_snake_case）';
COMMENT ON COLUMN audit_log.is_truncated IS '前后值是否因超过大小上限被截断';
COMMENT ON COLUMN audit_log.result IS '操作结果：succeeded、failed（P1 只记录成功操作）';
COMMENT ON COLUMN audit_log.error_reason IS '失败时的错误 reason；空串表示成功';
COMMENT ON COLUMN audit_log.request_id IS '请求 ID；空串表示未知';
COMMENT ON COLUMN audit_log.trace_id IS '追踪 ID（W3C trace-id）；空串表示未知';
COMMENT ON COLUMN audit_log.client_ip IS '客户端 IP（由 apigw 还原）；为空表示未知';
COMMENT ON COLUMN audit_log.source_id IS '跨租户副本指向的原记录 ID；为空表示原记录';
COMMENT ON COLUMN audit_log.origin_tenant_id IS '跨租户副本的被操作租户 ID（只在平台租户的副本中非空）；为空表示原记录';
COMMENT ON COLUMN audit_log.updated_at IS '最后更新时间（UTC；只追加表，等于写入时间）';
COMMENT ON COLUMN audit_log.created_by IS '写入主体（system:iam）';
COMMENT ON COLUMN audit_log.updated_by IS '最后更新主体（system:iam）';

ALTER TABLE audit_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_log FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_audit_log_tenant ON audit_log
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE login_log (
    id                    uuid        NOT NULL,
    created_at            timestamptz NOT NULL,
    tenant_id             uuid        NOT NULL,
    user_id               uuid,
    username              text        NOT NULL,
    event                 text        NOT NULL,
    result                text        NOT NULL,
    failure_reason        text        NOT NULL DEFAULT '',
    client_ip             inet,
    user_agent            text        NOT NULL DEFAULT '',
    session_id            uuid,
    attempted_tenant_code text,
    updated_at            timestamptz NOT NULL DEFAULT now(),
    created_by            text        NOT NULL,
    updated_by            text        NOT NULL,
    CONSTRAINT pk_login_log PRIMARY KEY (id, created_at),
    CONSTRAINT ck_login_log_username CHECK (char_length(username) <= 128),
    CONSTRAINT ck_login_log_event CHECK (event IN ('login', 'logout', 'change_expired_password', 'refresh_token_reused')),
    CONSTRAINT ck_login_log_result CHECK (result IN ('succeeded', 'failed')),
    CONSTRAINT ck_login_log_failure_reason CHECK (char_length(failure_reason) <= 64),
    CONSTRAINT ck_login_log_user_agent CHECK (char_length(user_agent) <= 256),
    CONSTRAINT ck_login_log_attempted_tenant_code CHECK (
        attempted_tenant_code IS NULL OR char_length(attempted_tenant_code) <= 32)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_login_log_tenant_id_created_at_id ON login_log (tenant_id, created_at DESC, id DESC);
CREATE INDEX idx_login_log_tenant_id_user_id_created_at ON login_log (tenant_id, user_id, created_at DESC)
    WHERE user_id IS NOT NULL;
CREATE INDEX idx_login_log_tenant_id_username_created_at ON login_log (tenant_id, username, created_at DESC);

COMMENT ON TABLE login_log IS '登录日志（租户级，启用 RLS，按月分区，只追加）：认证流程直接写入，不经 NATS；保留期默认 180 天';
COMMENT ON COLUMN login_log.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN login_log.created_at IS '事件发生时间，分区键';
COMMENT ON COLUMN login_log.tenant_id IS '所属租户 ID；租户编码不存在的失败登录记入平台租户';
COMMENT ON COLUMN login_log.user_id IS '用户 ID；为空表示登录名或租户不存在';
COMMENT ON COLUMN login_log.username IS '尝试的登录名（小写）';
COMMENT ON COLUMN login_log.event IS '事件：login、logout、change_expired_password、refresh_token_reused';
COMMENT ON COLUMN login_log.result IS '结果：succeeded、failed';
COMMENT ON COLUMN login_log.failure_reason IS '失败原因（如 bad_credentials、locked、captcha_invalid）；空串表示成功';
COMMENT ON COLUMN login_log.client_ip IS '客户端 IP（由 apigw 还原）；为空表示来源不可信或未知';
COMMENT ON COLUMN login_log.user_agent IS 'User-Agent（≤ 256 字符），空串表示未知';
COMMENT ON COLUMN login_log.session_id IS '成功登录建立的会话 ID；为空表示失败或与会话无关';
COMMENT ON COLUMN login_log.attempted_tenant_code IS '尝试的租户编码（只在平台租户中记录不存在的编码，便于发现探测）；为空表示租户存在';
COMMENT ON COLUMN login_log.updated_at IS '最后更新时间（UTC；只追加表，等于写入时间）';
COMMENT ON COLUMN login_log.created_by IS '写入主体（被认证的用户 user:<id> 或 system:iam）';
COMMENT ON COLUMN login_log.updated_by IS '最后更新主体';

ALTER TABLE login_log ENABLE ROW LEVEL SECURITY;
ALTER TABLE login_log FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_login_log_tenant ON login_log
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS login_log;
DROP TABLE IF EXISTS audit_log;
