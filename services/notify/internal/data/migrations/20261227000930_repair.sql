-- +goose Up
-- 原始隔离事件与受控修复的关联。应用角色只有租户内查询和追加策略。
CREATE TABLE notify_intake_repair (
    id                       uuid NOT NULL,
    tenant_id                uuid NOT NULL,
    request_id               uuid NOT NULL,
    issue_id                 uuid NOT NULL,
    mid                      uuid NOT NULL,
    inspector_id             uuid NOT NULL,
    approver_id              uuid NOT NULL,
    audit_id                 uuid NOT NULL,
    candidate_digest         bytea NOT NULL,
    request_digest           bytea NOT NULL,
    wire_sha256              bytea NOT NULL,
    approval_sha256          bytea NOT NULL,
    isolation_sha256         bytea NOT NULL,
    external_denied          boolean NOT NULL,
    created_at               timestamptz NOT NULL,
    updated_at               timestamptz NOT NULL,
    created_by               text NOT NULL,
    updated_by               text NOT NULL,
    CONSTRAINT pk_notify_intake_repair PRIMARY KEY (id),
    CONSTRAINT ck_notify_intake_repair_people CHECK (inspector_id <> approver_id),
    CONSTRAINT ck_notify_intake_repair_digest CHECK (
        octet_length(candidate_digest) = 32 AND octet_length(request_digest) = 32 AND
        octet_length(wire_sha256) = 32 AND octet_length(approval_sha256) = 32 AND
        octet_length(isolation_sha256) = 32
    )
);

CREATE UNIQUE INDEX uk_notify_intake_repair_request ON notify_intake_repair (tenant_id, request_id);
CREATE UNIQUE INDEX uk_notify_intake_repair_issue ON notify_intake_repair (tenant_id, issue_id);
CREATE INDEX idx_notify_intake_repair_mid ON notify_intake_repair (tenant_id, mid);

COMMENT ON TABLE notify_intake_repair IS '受控恢复未验证候选的不可更新凭证（租户级）';
COMMENT ON COLUMN notify_intake_repair.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN notify_intake_repair.tenant_id IS '意图所属租户';
COMMENT ON COLUMN notify_intake_repair.request_id IS '双签工单的幂等请求 ID（UUIDv4）';
COMMENT ON COLUMN notify_intake_repair.issue_id IS '本次处理的隔离流水 ID';
COMMENT ON COLUMN notify_intake_repair.mid IS '原服务持久化的消息 ID';
COMMENT ON COLUMN notify_intake_repair.inspector_id IS '核实发布凭据已隔离的人员';
COMMENT ON COLUMN notify_intake_repair.approver_id IS '独立审批人';
COMMENT ON COLUMN notify_intake_repair.audit_id IS '同事务写入发件箱的审计事件 ID';
COMMENT ON COLUMN notify_intake_repair.candidate_digest IS '被隔离候选的业务摘要';
COMMENT ON COLUMN notify_intake_repair.request_digest IS '原服务核实的意图摘要';
COMMENT ON COLUMN notify_intake_repair.wire_sha256 IS '原始序列化消息的 SHA-256';
COMMENT ON COLUMN notify_intake_repair.approval_sha256 IS '签名覆盖的工单原文字节 SHA-256';
COMMENT ON COLUMN notify_intake_repair.isolation_sha256 IS '凭据隔离与接管放量核验记录的 SHA-256';
COMMENT ON COLUMN notify_intake_repair.external_denied IS '恢复时是否禁止外发，后续放量不自动解除';
COMMENT ON COLUMN notify_intake_repair.created_at IS '修复时间（UTC）';
COMMENT ON COLUMN notify_intake_repair.updated_at IS '最后变更时间（UTC）';
COMMENT ON COLUMN notify_intake_repair.created_by IS '审批人 ID';
COMMENT ON COLUMN notify_intake_repair.updated_by IS '审批人 ID';

ALTER TABLE notify_intake_repair ENABLE ROW LEVEL SECURITY;
ALTER TABLE notify_intake_repair FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_notify_intake_repair_select ON notify_intake_repair FOR SELECT
    USING (tenant_id = current_setting('app.tenant_id')::uuid);
CREATE POLICY rls_notify_intake_repair_insert ON notify_intake_repair FOR INSERT
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
DROP TABLE IF EXISTS notify_intake_repair;
