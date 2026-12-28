-- +goose Up
CREATE TABLE command_resend_cursor (
    id            uuid NOT NULL,
    tenant_id     uuid NOT NULL,
    device_id     uuid NOT NULL,
    session_epoch bigint NOT NULL CHECK (session_epoch > 0),
    start_id      uuid,
    owner         uuid,
    next_at       timestamptz NOT NULL,
    created_at    timestamptz NOT NULL,
    updated_at    timestamptz NOT NULL,
    created_by    text NOT NULL,
    updated_by    text NOT NULL,
    CONSTRAINT pk_command_resend_cursor PRIMARY KEY (id),
    CONSTRAINT uq_command_resend_cursor UNIQUE (tenant_id, device_id),
    CONSTRAINT ck_command_resend_cursor_owner CHECK (start_id IS NOT NULL OR owner IS NULL)
);
CREATE INDEX idx_command_resend_cursor_due ON command_resend_cursor (next_at,id);

COMMENT ON TABLE command_resend_cursor IS '含规则动作的设备补发进度，按会话串行领取，末批后保留一轮限速窗口';
COMMENT ON COLUMN command_resend_cursor.id IS '补发进度 UUIDv7';
COMMENT ON COLUMN command_resend_cursor.tenant_id IS '所属租户';
COMMENT ON COLUMN command_resend_cursor.device_id IS '设备标识，同一设备仅有一个未完成进度';
COMMENT ON COLUMN command_resend_cursor.session_epoch IS '上线补发绑定的会话代次';
COMMENT ON COLUMN command_resend_cursor.start_id IS '下一批首个指令 UUIDv7，空表示已完成待清理';
COMMENT ON COLUMN command_resend_cursor.owner IS '领取批次的排他令牌，过期接管后重新生成';
COMMENT ON COLUMN command_resend_cursor.next_at IS '开批最早时刻，已领取时为接管时刻，结束后为限速窗口截止';
COMMENT ON COLUMN command_resend_cursor.created_at IS '首次登记时刻';
COMMENT ON COLUMN command_resend_cursor.updated_at IS '最近领取或推进时刻';
COMMENT ON COLUMN command_resend_cursor.created_by IS '首次登记主体';
COMMENT ON COLUMN command_resend_cursor.updated_by IS '最近推进主体';

ALTER TABLE command_resend_cursor ENABLE ROW LEVEL SECURITY;
ALTER TABLE command_resend_cursor FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_command_resend_cursor_tenant ON command_resend_cursor
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅限本地与测试环境。
DROP TABLE IF EXISTS command_resend_cursor;
