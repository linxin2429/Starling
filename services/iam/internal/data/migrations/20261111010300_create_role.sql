-- iam：角色、角色权限、角色自定义部门与角色绑定（设计文档第 8.2 节）。
-- +goose Up
CREATE TABLE role (
    id            uuid        NOT NULL,
    tenant_id     uuid        NOT NULL,
    code          text        NOT NULL,
    display_name  text        NOT NULL,
    description   text        NOT NULL DEFAULT '',
    template_code text,
    data_scope    text        NOT NULL,
    revision      bigint      NOT NULL DEFAULT 1,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    created_by    text        NOT NULL,
    updated_by    text        NOT NULL,
    CONSTRAINT pk_role PRIMARY KEY (id),
    CONSTRAINT ck_role_code CHECK (code ~ '^[a-z][a-z0-9_]{1,63}$'),
    CONSTRAINT ck_role_display_name CHECK (char_length(display_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_role_description CHECK (char_length(description) <= 256),
    CONSTRAINT ck_role_data_scope CHECK (data_scope IN ('all', 'department_and_below', 'department', 'self', 'custom'))
);

CREATE UNIQUE INDEX uk_role_tenant_id_code ON role (tenant_id, code);
CREATE INDEX idx_role_tenant_id_template_code ON role (tenant_id, template_code) WHERE template_code IS NOT NULL;

COMMENT ON TABLE role IS '角色（租户级，启用 RLS）：权限模式集合 + 数据范围；内置角色引用平台模板，权限由目录同步写入 role_permission';
COMMENT ON COLUMN role.id IS '角色 ID（UUIDv7）';
COMMENT ON COLUMN role.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN role.code IS '角色编码（令牌 roles 中的值），租户内唯一；内置角色等于模板编码';
COMMENT ON COLUMN role.display_name IS '显示名，1 到 64 个字符';
COMMENT ON COLUMN role.description IS '描述，空串表示未设置';
COMMENT ON COLUMN role.template_code IS '内置角色引用的平台模板编码；为空表示自定义角色';
COMMENT ON COLUMN role.data_scope IS '数据范围：all、department_and_below、department、self、custom';
COMMENT ON COLUMN role.revision IS '乐观锁版本号，每次更新加 1，API etag 由其生成';
COMMENT ON COLUMN role.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN role.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN role.created_by IS '创建主体';
COMMENT ON COLUMN role.updated_by IS '最后更新主体';

ALTER TABLE role ENABLE ROW LEVEL SECURITY;
ALTER TABLE role FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_role_tenant ON role
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE role_permission (
    id         uuid        NOT NULL,
    tenant_id  uuid        NOT NULL,
    role_id    uuid        NOT NULL,
    permission text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text        NOT NULL,
    updated_by text        NOT NULL,
    CONSTRAINT pk_role_permission PRIMARY KEY (id),
    CONSTRAINT ck_role_permission_permission CHECK (char_length(permission) BETWEEN 1 AND 128)
);

CREATE UNIQUE INDEX uk_role_permission_tenant_id_role_id_permission ON role_permission (tenant_id, role_id, permission);

COMMENT ON TABLE role_permission IS '角色的权限模式（租户级，启用 RLS）：内置角色与自定义角色一样存于本表，每角色 ≤ 500 条';
COMMENT ON COLUMN role_permission.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN role_permission.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN role_permission.role_id IS '角色 ID（逻辑引用 role.id）';
COMMENT ON COLUMN role_permission.permission IS '权限模式：{模块}:{资源}:{动作}，段可为 *（authz.ParsePattern 校验）';
COMMENT ON COLUMN role_permission.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN role_permission.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN role_permission.created_by IS '创建主体';
COMMENT ON COLUMN role_permission.updated_by IS '最后更新主体';

ALTER TABLE role_permission ENABLE ROW LEVEL SECURITY;
ALTER TABLE role_permission FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_role_permission_tenant ON role_permission
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE role_department (
    id            uuid        NOT NULL,
    tenant_id     uuid        NOT NULL,
    role_id       uuid        NOT NULL,
    department_id uuid        NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    created_by    text        NOT NULL,
    updated_by    text        NOT NULL,
    CONSTRAINT pk_role_department PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_role_department_tenant_id_role_id_department_id
    ON role_department (tenant_id, role_id, department_id);
CREATE INDEX idx_role_department_tenant_id_department_id ON role_department (tenant_id, department_id);

COMMENT ON TABLE role_department IS '角色的自定义数据范围部门（租户级，启用 RLS）：仅 data_scope 为 custom 时有效，每角色 ≤ 50 个';
COMMENT ON COLUMN role_department.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN role_department.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN role_department.role_id IS '角色 ID（逻辑引用 role.id）';
COMMENT ON COLUMN role_department.department_id IS '部门 ID（逻辑引用 department.id，不自动包含下级）';
COMMENT ON COLUMN role_department.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN role_department.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN role_department.created_by IS '创建主体';
COMMENT ON COLUMN role_department.updated_by IS '最后更新主体';

ALTER TABLE role_department ENABLE ROW LEVEL SECURITY;
ALTER TABLE role_department FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_role_department_tenant ON role_department
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE role_binding (
    id           uuid        NOT NULL,
    tenant_id    uuid        NOT NULL,
    subject_type text        NOT NULL,
    subject_id   uuid        NOT NULL,
    role_id      uuid        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    created_by   text        NOT NULL,
    updated_by   text        NOT NULL,
    CONSTRAINT pk_role_binding PRIMARY KEY (id),
    CONSTRAINT ck_role_binding_subject_type CHECK (subject_type IN ('user', 'app'))
);

CREATE UNIQUE INDEX uk_role_binding_tenant_id_subject_type_subject_id_role_id
    ON role_binding (tenant_id, subject_type, subject_id, role_id);
CREATE INDEX idx_role_binding_tenant_id_role_id ON role_binding (tenant_id, role_id);

COMMENT ON TABLE role_binding IS '角色绑定（租户级，启用 RLS）：用户或应用 ↔ 角色，每主体 ≤ 50 个';
COMMENT ON COLUMN role_binding.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN role_binding.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN role_binding.subject_type IS '主体类型：user 用户、app 应用';
COMMENT ON COLUMN role_binding.subject_id IS '主体 ID（逻辑引用 iam_user.id 或 app.id）';
COMMENT ON COLUMN role_binding.role_id IS '角色 ID（逻辑引用 role.id）';
COMMENT ON COLUMN role_binding.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN role_binding.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN role_binding.created_by IS '创建主体';
COMMENT ON COLUMN role_binding.updated_by IS '最后更新主体';

ALTER TABLE role_binding ENABLE ROW LEVEL SECURITY;
ALTER TABLE role_binding FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_role_binding_tenant ON role_binding
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS role_binding;
DROP TABLE IF EXISTS role_department;
DROP TABLE IF EXISTS role_permission;
DROP TABLE IF EXISTS role;
