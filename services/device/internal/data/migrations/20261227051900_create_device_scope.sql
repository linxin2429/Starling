-- +goose Up
CREATE TABLE device_scope_clock (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    head_seq          bigint NOT NULL,
    floor_seq         bigint NOT NULL,
    changed_at        timestamptz NOT NULL,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_device_scope_clock PRIMARY KEY (id),
    CONSTRAINT ck_device_scope_clock_range CHECK (floor_seq >= 0 AND floor_seq <= head_seq)
);

CREATE UNIQUE INDEX uk_device_scope_clock_tenant ON device_scope_clock (tenant_id);

COMMENT ON TABLE device_scope_clock IS '规则设备范围事务时钟，每租户一行';
COMMENT ON COLUMN device_scope_clock.id IS '行主键 UUIDv7';
COMMENT ON COLUMN device_scope_clock.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_scope_clock.head_seq IS '最近完整提交的范围版本';
COMMENT ON COLUMN device_scope_clock.floor_seq IS '已删除的最大完整版本';
COMMENT ON COLUMN device_scope_clock.changed_at IS '单调观测时刻，不代表精确提交时间';
COMMENT ON COLUMN device_scope_clock.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_scope_clock.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN device_scope_clock.created_by IS '创建主体';
COMMENT ON COLUMN device_scope_clock.updated_by IS '最后更新主体';

ALTER TABLE device_scope_clock ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_scope_clock FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_scope_clock_tenant ON device_scope_clock
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE device_scope_change (
    id                uuid NOT NULL,
    tenant_id         uuid NOT NULL,
    scope_seq         bigint NOT NULL,
    ordinal           bigint NOT NULL,
    part_count        bigint NOT NULL,
    kind              text NOT NULL,
    object_id         uuid NOT NULL,
    image             jsonb NOT NULL,
    changed_at        timestamptz NOT NULL,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    created_by        text NOT NULL,
    updated_by        text NOT NULL,
    CONSTRAINT pk_device_scope_change PRIMARY KEY (id),
    CONSTRAINT ck_device_scope_change_position CHECK (scope_seq > 0 AND ordinal >= 0 AND
        ordinal < part_count AND part_count <= 2147483647),
    CONSTRAINT ck_device_scope_change_kind CHECK (kind IN ('device.created', 'device.updated', 'device.deleted',
        'group.created', 'group.updated', 'group.deleted', 'member.added', 'member.removed')),
    CONSTRAINT ck_device_scope_change_image CHECK (jsonb_typeof(image) = 'object' AND octet_length(image::text) <= 32768)
);

CREATE UNIQUE INDEX uk_device_scope_change_position ON device_scope_change (tenant_id, scope_seq, ordinal);
CREATE INDEX idx_device_scope_change_expiry ON device_scope_change (changed_at, tenant_id, scope_seq);

COMMENT ON TABLE device_scope_change IS '规则范围增量，按版本与序号连续追赶，仅存稳定列或墓碑';
COMMENT ON COLUMN device_scope_change.id IS '行主键 UUIDv7';
COMMENT ON COLUMN device_scope_change.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_scope_change.scope_seq IS '租户内事务版本';
COMMENT ON COLUMN device_scope_change.ordinal IS '事务内序号，从零连续递增';
COMMENT ON COLUMN device_scope_change.part_count IS '本事务的变化总条数';
COMMENT ON COLUMN device_scope_change.kind IS '实体类型及变更操作';
COMMENT ON COLUMN device_scope_change.object_id IS '变化设备或分组 ID，成员变化对应分组';
COMMENT ON COLUMN device_scope_change.image IS '最小前后像或单项成员操作，禁止包含密钥、位置与会话明细';
COMMENT ON COLUMN device_scope_change.changed_at IS '对应范围版本的单调观测时刻（UTC）';
COMMENT ON COLUMN device_scope_change.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_scope_change.updated_at IS '更新时间（UTC）';
COMMENT ON COLUMN device_scope_change.created_by IS '创建主体';
COMMENT ON COLUMN device_scope_change.updated_by IS '最后更新主体';

ALTER TABLE device_scope_change ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_scope_change FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_scope_change_tenant ON device_scope_change
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境，生产禁止执行 down（PG-50）。
DROP TABLE IF EXISTS device_scope_change;
DROP TABLE IF EXISTS device_scope_clock;
