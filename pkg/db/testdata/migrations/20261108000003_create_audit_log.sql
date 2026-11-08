-- 集成测试用迁移：按月分区的审计日志（分区由 partman 预建，RLS 由 Go 迁移 20261108000004 生成）。
-- +goose Up
CREATE TABLE audit_log (
    id         uuid        NOT NULL,
    tenant_id  uuid        NOT NULL,
    action     text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text        NOT NULL,
    updated_by text        NOT NULL,
    CONSTRAINT pk_audit_log PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

COMMENT ON TABLE audit_log IS '审计日志（集成测试用，按月分区，租户级，启用 RLS）';
COMMENT ON COLUMN audit_log.id IS '日志 ID（UUIDv7）';
COMMENT ON COLUMN audit_log.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN audit_log.action IS '操作';
COMMENT ON COLUMN audit_log.created_at IS '创建时间（UTC），分区键';
COMMENT ON COLUMN audit_log.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN audit_log.created_by IS '创建主体';
COMMENT ON COLUMN audit_log.updated_by IS '最后更新主体';

-- +goose Down
DROP TABLE IF EXISTS audit_log;
