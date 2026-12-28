-- +goose Up
-- 历史终态的首次修订无法可靠推断，保持 NULL。
ALTER TABLE command ADD COLUMN terminal_revision bigint,
    ADD CONSTRAINT ck_command_terminal_revision CHECK (terminal_revision BETWEEN 1 AND revision) NOT VALID;
COMMENT ON COLUMN command.terminal_revision IS '首次终结的修订，未终结或无历史证据为空，补记时不变';

CREATE TABLE command_rule_action (
    id                   uuid NOT NULL,
    tenant_id            uuid NOT NULL,
    rule_id              uuid NOT NULL,
    version_id           uuid NOT NULL,
    action_id            uuid NOT NULL,
    device_id            uuid NOT NULL,
    command_id           uuid NOT NULL,
    command_created_at   timestamptz NOT NULL,
    request_id           uuid NOT NULL,
    request_hash         bytea NOT NULL,
    grant_snapshot       jsonb NOT NULL,
    target_policy_digest bytea NOT NULL,
    root_mid             uuid NOT NULL,
    causation_mid        uuid NOT NULL,
    -- 规则跳数由 ck_command_rule_action_hop 固定在 1..8，与事件的 32 位跳数一致。
    -- squawk-ignore prefer-bigint-over-int
    hop                  integer NOT NULL,
    issued_at            timestamptz NOT NULL,
    expire_at            timestamptz NOT NULL,
    write_state          text NOT NULL,
    write_generation     bigint NOT NULL,
    payload_digest       bytea,
    first_attempt_at     timestamptz,
    review_at            timestamptz,
    review_trigger       text NOT NULL,
    finished_at          timestamptz,
    created_at           timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL,
    created_by           text NOT NULL,
    updated_by           text NOT NULL,
    CONSTRAINT pk_command_rule_action PRIMARY KEY (id),
    CONSTRAINT ck_command_rule_action_hash CHECK (octet_length(request_hash)=32 AND octet_length(target_policy_digest)=32),
    CONSTRAINT ck_command_rule_action_grant CHECK (jsonb_typeof(grant_snapshot)='object'),
    CONSTRAINT ck_command_rule_action_hop CHECK (hop BETWEEN 1 AND 8),
    CONSTRAINT ck_command_rule_action_expire CHECK (issued_at < expire_at AND expire_at <= issued_at + INTERVAL '24 hours'),
    CONSTRAINT ck_command_rule_action_state CHECK (write_state IN ('READY','SENDING','WRITTEN','UNKNOWN')),
    CONSTRAINT ck_command_rule_action_attempt CHECK (
        (write_generation=0 AND first_attempt_at IS NULL AND payload_digest IS NULL AND write_state IN ('READY','WRITTEN'))
        OR (write_generation>0 AND first_attempt_at IS NOT NULL AND payload_digest IS NOT NULL AND octet_length(payload_digest)=32)
    ),
    CONSTRAINT ck_command_rule_action_review CHECK (
        (review_at IS NULL AND review_trigger='') OR
        (review_at IS NOT NULL AND review_trigger IN ('retry','resend','sweep') AND finished_at IS NULL)
    ),
    CONSTRAINT ck_command_rule_action_actor CHECK (created_by='system:rule' AND octet_length(updated_by) BETWEEN 1 AND 128)
);

CREATE UNIQUE INDEX uk_command_rule_action ON command_rule_action (tenant_id,action_id);
CREATE UNIQUE INDEX uk_command_rule_action_command ON command_rule_action (tenant_id,command_id);
CREATE UNIQUE INDEX uk_command_rule_action_request ON command_rule_action (tenant_id,request_id);
CREATE INDEX idx_command_rule_action_tenant_created_at ON command_rule_action (tenant_id,created_at,id);
CREATE INDEX idx_command_rule_action_cleanup ON command_rule_action (created_at,command_id) WHERE finished_at IS NOT NULL;
CREATE INDEX idx_command_rule_action_review ON command_rule_action (review_at,command_id) WHERE review_at IS NOT NULL;

COMMENT ON TABLE command_rule_action IS '规则控制动作跨分区幂等、原授权和写出事实，租户隔离';
COMMENT ON COLUMN command_rule_action.id IS '记录标识，UUIDv7';
COMMENT ON COLUMN command_rule_action.tenant_id IS '动作所属租户';
COMMENT ON COLUMN command_rule_action.rule_id IS '原始规则标识';
COMMENT ON COLUMN command_rule_action.version_id IS '不可变规则版本标识';
COMMENT ON COLUMN command_rule_action.action_id IS '稳定业务动作标识';
COMMENT ON COLUMN command_rule_action.device_id IS '目标设备标识';
COMMENT ON COLUMN command_rule_action.command_id IS '首次接管时分配的指令标识';
COMMENT ON COLUMN command_rule_action.command_created_at IS '原指令分区定位时刻';
COMMENT ON COLUMN command_rule_action.request_id IS '由来源动作首次确定的请求 UUIDv4';
COMMENT ON COLUMN command_rule_action.request_hash IS '动作与授权不可变输入的规范化 SHA-256';
COMMENT ON COLUMN command_rule_action.grant_snapshot IS '授权用户、三代次、权限集合、产品版本与成员段凭据，不含令牌';
COMMENT ON COLUMN command_rule_action.target_policy_digest IS '审核清单中本动作所需项的规范化 SHA-256';
COMMENT ON COLUMN command_rule_action.root_mid IS '原事实因果根';
COMMENT ON COLUMN command_rule_action.causation_mid IS '触发本动作的直接事实';
COMMENT ON COLUMN command_rule_action.hop IS '动作联动跳数，1 至 8';
COMMENT ON COLUMN command_rule_action.issued_at IS '原动作签发时刻';
COMMENT ON COLUMN command_rule_action.expire_at IS '原动作截止，计算实际指令时限的上界';
COMMENT ON COLUMN command_rule_action.write_state IS '写出证据，只有 READY 允许再发';
COMMENT ON COLUMN command_rule_action.write_generation IS '每次实际尝试前持久递增，旧代次不可覆盖当前代次';
COMMENT ON COLUMN command_rule_action.payload_digest IS '首次编码后的实际下行报文 SHA-256，重试不得变更';
COMMENT ON COLUMN command_rule_action.first_attempt_at IS '首次预置 SENDING 时刻，限定去重窗口上界';
COMMENT ON COLUMN command_rule_action.review_at IS '最早复核或恢复时刻，被占用时等于命令租约截止';
COMMENT ON COLUMN command_rule_action.review_trigger IS '复核来源，未待复核时为空串';
COMMENT ON COLUMN command_rule_action.finished_at IS '同事务确认指令已终结的时刻，供最短留存期后的清理复查';
COMMENT ON COLUMN command_rule_action.created_at IS '记录创建时刻';
COMMENT ON COLUMN command_rule_action.updated_at IS '最近变更时刻';
COMMENT ON COLUMN command_rule_action.created_by IS '创建来源 system:rule';
COMMENT ON COLUMN command_rule_action.updated_by IS '最近执行更新的主体';

ALTER TABLE command_rule_action ENABLE ROW LEVEL SECURITY;
ALTER TABLE command_rule_action FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_command_rule_action_tenant ON command_rule_action
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅限本地与测试环境。
DROP TABLE IF EXISTS command_rule_action;
ALTER TABLE command DROP COLUMN terminal_revision;
