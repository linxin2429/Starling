-- device：设备分组与静态分组成员（租户表），设计文档 D13、第 5.6、8.2 节。
-- +goose Up
CREATE TABLE device_group (
    id           uuid        NOT NULL,
    tenant_id    uuid        NOT NULL,
    display_name text        NOT NULL,
    description  text        NOT NULL DEFAULT '',
    type         text        NOT NULL,
    filter       text,
    member_count integer     NOT NULL DEFAULT 0,
    revision     bigint      NOT NULL DEFAULT 1,
    deleted_at   timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    created_by   text        NOT NULL,
    updated_by   text        NOT NULL,
    CONSTRAINT pk_device_group PRIMARY KEY (id),
    CONSTRAINT ck_device_group_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_device_group_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_device_group_type CHECK (type IN ('static', 'dynamic')),
    CONSTRAINT ck_device_group_filter CHECK ((type = 'dynamic') = (filter IS NOT NULL) AND octet_length(filter) <= 1024),
    CONSTRAINT ck_device_group_member_count CHECK (member_count >= 0 AND (type = 'static' OR member_count = 0)),
    CONSTRAINT ck_device_group_revision CHECK (revision >= 1)
);

CREATE UNIQUE INDEX uk_device_group_tenant_id_display_name ON device_group (tenant_id, display_name) WHERE deleted_at IS NULL;
CREATE INDEX idx_device_group_tenant_id_created_at ON device_group (tenant_id, created_at) WHERE deleted_at IS NULL;

COMMENT ON TABLE device_group IS '设备分组（租户级，启用 RLS）：静态（成员表）或动态（保存规范化 DSL，查询时求值）；租户内共享，不受数据范围约束；软删除';
COMMENT ON COLUMN device_group.id IS '分组 ID（UUIDv7，应用生成），即 deviceGroups/{device_group} 资源 ID';
COMMENT ON COLUMN device_group.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_group.display_name IS '显示名，1 到 64 个字符，租户内未删除的分组中唯一';
COMMENT ON COLUMN device_group.description IS '描述，空串表示未设置，不超过 256 个字符';
COMMENT ON COLUMN device_group.type IS '类型：static 静态、dynamic 动态；创建后不可修改';
COMMENT ON COLUMN device_group.filter IS '动态分组的条件（规范化的设备检索 DSL，不超过 1024 字节，不引用 group）；静态分组为空';
COMMENT ON COLUMN device_group.member_count IS '静态分组的全组成员数（含调用方范围外的设备），随成员增删与设备删除条件更新；动态分组恒为 0';
COMMENT ON COLUMN device_group.revision IS '乐观锁版本（etag），每次修改加 1';
COMMENT ON COLUMN device_group.deleted_at IS '软删除时间；为空表示未删除（删除时同一事务物理删除成员行）';
COMMENT ON COLUMN device_group.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_group.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device_group.created_by IS '创建主体';
COMMENT ON COLUMN device_group.updated_by IS '最后更新主体';

ALTER TABLE device_group ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_group FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_group_tenant ON device_group
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE device_group_member (
    id         uuid        NOT NULL,
    tenant_id  uuid        NOT NULL,
    group_id   uuid        NOT NULL,
    device_id  uuid        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text        NOT NULL,
    updated_by text        NOT NULL,
    CONSTRAINT pk_device_group_member PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_device_group_member_tenant_id_group_id_device_id
    ON device_group_member (tenant_id, group_id, device_id);
CREATE INDEX idx_device_group_member_tenant_id_device_id ON device_group_member (tenant_id, device_id);

COMMENT ON TABLE device_group_member IS '静态分组成员（租户级，启用 RLS）：成员增删、删除设备与删除分组时物理增删';
COMMENT ON COLUMN device_group_member.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN device_group_member.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_group_member.group_id IS '分组 ID（逻辑引用 device_group.id，只能是静态分组）';
COMMENT ON COLUMN device_group_member.device_id IS '设备 ID（逻辑引用 device.id，未删除的设备）';
COMMENT ON COLUMN device_group_member.created_at IS '加入时间（UTC）';
COMMENT ON COLUMN device_group_member.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device_group_member.created_by IS '加入的主体';
COMMENT ON COLUMN device_group_member.updated_by IS '最后更新主体';

ALTER TABLE device_group_member ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_group_member FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_group_member_tenant ON device_group_member
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS device_group_member;
DROP TABLE IF EXISTS device_group;
