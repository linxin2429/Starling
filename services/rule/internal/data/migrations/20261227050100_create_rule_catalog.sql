-- 规则、绑定、脚本和发布目录。完整对象由业务库保管，消息只携带已授权的引用。
-- +goose Up
CREATE TABLE rule_catalog (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    generation                bigint NOT NULL,
    scope_seq                 bigint NOT NULL,
    scope_ready               boolean NOT NULL,
    checked_at                timestamptz,
    covered_before            timestamptz NOT NULL,
    scope_covered_before      timestamptz NOT NULL DEFAULT 'epoch',
    last_cutover              timestamptz NOT NULL,
    lease_owner               text NOT NULL,
    lease_until               timestamptz NOT NULL,
    fence                     bigint NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_catalog PRIMARY KEY (id),
    CONSTRAINT ck_rule_catalog_watermark CHECK (generation >= 0 AND scope_seq >= 0 AND fence >= 0)
);

CREATE UNIQUE INDEX uk_rule_catalog_tenant ON rule_catalog (tenant_id);

COMMENT ON TABLE rule_catalog IS '目录选版边界，只有完成同代加载后的副本才能按覆盖上界判定（租户级，强制 RLS）';
COMMENT ON COLUMN rule_catalog.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_catalog.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_catalog.generation IS '目录代，每次切换或范围变更递增';
COMMENT ON COLUMN rule_catalog.scope_seq IS '已处理的连续设备事务序号';
COMMENT ON COLUMN rule_catalog.scope_ready IS '已完成首次范围快照';
COMMENT ON COLUMN rule_catalog.checked_at IS '最近核对完整设备范围的时刻';
COMMENT ON COLUMN rule_catalog.covered_before IS '已授权判定的严格上界';
COMMENT ON COLUMN rule_catalog.scope_covered_before IS '具有新鲜设备范围证据的严格上界，不随纯平台目录续期跨越失联窗口';
COMMENT ON COLUMN rule_catalog.last_cutover IS '最后分配的统一切换时刻';
COMMENT ON COLUMN rule_catalog.lease_owner IS '当前目录写者';
COMMENT ON COLUMN rule_catalog.lease_until IS '写租约截止时刻';
COMMENT ON COLUMN rule_catalog.fence IS '目录写租约代次';
COMMENT ON COLUMN rule_catalog.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_catalog.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_catalog.created_by IS '创建主体';
COMMENT ON COLUMN rule_catalog.updated_by IS '最近更新主体';

ALTER TABLE rule_catalog ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_catalog FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_catalog_tenant ON rule_catalog
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_replica (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    replica_id                text NOT NULL,
    generation                bigint NOT NULL,
    digest                    bytea NOT NULL,
    lease_until               timestamptz NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_replica PRIMARY KEY (id),
    CONSTRAINT ck_rule_replica_digest CHECK (octet_length(digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_replica_replica ON rule_replica (tenant_id, replica_id);
CREATE INDEX idx_rule_replica_lease ON rule_replica (tenant_id, lease_until);

COMMENT ON TABLE rule_replica IS '求值副本的已加载目录和待切换清单（租户级，强制 RLS）';
COMMENT ON COLUMN rule_replica.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_replica.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_replica.replica_id IS '副本实例标识';
COMMENT ON COLUMN rule_replica.generation IS '已核对的目录代';
COMMENT ON COLUMN rule_replica.digest IS '完整候选清单和编译计划摘要';
COMMENT ON COLUMN rule_replica.lease_until IS '本次加载见证失效时刻';
COMMENT ON COLUMN rule_replica.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_replica.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_replica.created_by IS '创建主体';
COMMENT ON COLUMN rule_replica.updated_by IS '最近更新主体';

ALTER TABLE rule_replica ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_replica FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_replica_tenant ON rule_replica
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_definition (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    display_name              text NOT NULL,
    kind                      text NOT NULL,
    description               text NOT NULL,
    revision                  bigint NOT NULL,
    draft                     bytea NOT NULL,
    draft_hash                bytea NOT NULL,
    policy_id                 uuid,
    deleted_at                timestamptz,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_definition PRIMARY KEY (id),
    CONSTRAINT ck_rule_definition_revision CHECK (revision > 0),
    CONSTRAINT ck_rule_definition_draft CHECK (octet_length(draft_hash) = 32),
    CONSTRAINT ck_rule_definition_kind CHECK ((kind IN ('SCENE','FORWARD','AGGREGATE','MANAGED')) AND ((kind = 'MANAGED') = (policy_id IS NOT NULL)))
);

CREATE INDEX idx_rule_definition_created ON rule_definition (tenant_id, created_at, id);
CREATE INDEX idx_rule_definition_kind ON rule_definition (tenant_id, kind, created_at, id);
CREATE INDEX idx_rule_definition_name ON rule_definition (tenant_id, display_name, id);
CREATE UNIQUE INDEX uk_rule_definition_policy ON rule_definition (tenant_id, policy_id) WHERE policy_id IS NOT NULL;

COMMENT ON TABLE rule_definition IS '规则身份、编辑修订和未发布草稿（租户级，强制 RLS）';
COMMENT ON COLUMN rule_definition.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_definition.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_definition.display_name IS '规则或绑定显示名';
COMMENT ON COLUMN rule_definition.kind IS '场景、转发、聚合或托管';
COMMENT ON COLUMN rule_definition.description IS '用途说明';
COMMENT ON COLUMN rule_definition.revision IS '编辑修订，按资源严格递增';
COMMENT ON COLUMN rule_definition.draft IS '定义原文、类型化投影与脚本引用，不含脚本源码';
COMMENT ON COLUMN rule_definition.draft_hash IS '规范定义摘要';
COMMENT ON COLUMN rule_definition.policy_id IS '托管规则所属告警策略';
COMMENT ON COLUMN rule_definition.deleted_at IS '删除时刻，非空时只保留引用证据';
COMMENT ON COLUMN rule_definition.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_definition.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_definition.created_by IS '创建主体';
COMMENT ON COLUMN rule_definition.updated_by IS '最近更新主体';

ALTER TABLE rule_definition ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_definition FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_definition_tenant ON rule_definition
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_script (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    node_id                   text NOT NULL,
    source_sha256             text NOT NULL,
    source_cipher             bytea NOT NULL,
    key_version               bigint NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_script PRIMARY KEY (id),
    CONSTRAINT ck_rule_script_key_version CHECK (key_version > 0),
    CONSTRAINT ck_rule_script_digest CHECK (octet_length(source_sha256) = 64)
);

CREATE UNIQUE INDEX uk_rule_script_source ON rule_script (tenant_id, rule_id, node_id, source_sha256);

COMMENT ON TABLE rule_script IS '不可变脚本密文，草稿和每次发布按摘要引用（租户级，强制 RLS）';
COMMENT ON COLUMN rule_script.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_script.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_script.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_script.node_id IS '图内稳定节点号';
COMMENT ON COLUMN rule_script.source_sha256 IS '源码摘要，小写十六进制';
COMMENT ON COLUMN rule_script.source_cipher IS '绑定租户和当前记录 UUID 的源码密文';
COMMENT ON COLUMN rule_script.key_version IS '数据密钥版本';
COMMENT ON COLUMN rule_script.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_script.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_script.created_by IS '创建主体';
COMMENT ON COLUMN rule_script.updated_by IS '最近更新主体';

ALTER TABLE rule_script ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_script FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_script_tenant ON rule_script
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_binding (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    display_name              text NOT NULL,
    revision                  bigint NOT NULL,
    selector                  bytea NOT NULL,
    deleted_at                timestamptz,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_binding PRIMARY KEY (id),
    CONSTRAINT ck_rule_binding_revision CHECK (revision > 0)
);

CREATE INDEX idx_rule_binding_rule ON rule_binding (tenant_id, rule_id, created_at, id);
CREATE INDEX idx_rule_binding_name ON rule_binding (tenant_id, rule_id, display_name);

COMMENT ON TABLE rule_binding IS '规则范围和参数的编辑副本（租户级，强制 RLS）';
COMMENT ON COLUMN rule_binding.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_binding.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_binding.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_binding.display_name IS '规则或绑定显示名';
COMMENT ON COLUMN rule_binding.revision IS '编辑修订，按资源严格递增';
COMMENT ON COLUMN rule_binding.selector IS '静态选择器、参数和稀疏覆盖';
COMMENT ON COLUMN rule_binding.deleted_at IS '删除时刻，非空时只保留引用证据';
COMMENT ON COLUMN rule_binding.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_binding.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_binding.created_by IS '创建主体';
COMMENT ON COLUMN rule_binding.updated_by IS '最近更新主体';

ALTER TABLE rule_binding ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_binding FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_binding_tenant ON rule_binding
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_version (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    version_no                bigint NOT NULL,
    digest                    bytea NOT NULL,
    spec                      bytea NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_version PRIMARY KEY (id),
    CONSTRAINT ck_rule_version_version CHECK (version_no > 0),
    CONSTRAINT ck_rule_version_digest CHECK (octet_length(digest) = 32)
);

CREATE UNIQUE INDEX uk_rule_version_version ON rule_version (tenant_id, rule_id, version_no);
CREATE INDEX idx_rule_version_created ON rule_version (tenant_id, rule_id, created_at, id);

COMMENT ON TABLE rule_version IS '逻辑版本及可恢复的不可变编译输入（租户级，强制 RLS）';
COMMENT ON COLUMN rule_version.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_version.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_version.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_version.version_no IS '规则内递增版本号';
COMMENT ON COLUMN rule_version.digest IS '编译器、定义与固定依赖的摘要';
COMMENT ON COLUMN rule_version.spec IS '定义、模型、依赖和脚本摘要，不含源码和可执行代码';
COMMENT ON COLUMN rule_version.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_version.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_version.created_by IS '创建主体';
COMMENT ON COLUMN rule_version.updated_by IS '最近更新主体';

ALTER TABLE rule_version ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_version FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_version_tenant ON rule_version
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_binding_revision (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    binding_id                uuid NOT NULL,
    binding_revision          bigint NOT NULL,
    selector                  bytea NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_binding_revision PRIMARY KEY (id),
    CONSTRAINT ck_rule_binding_revision_revision CHECK (binding_revision > 0)
);

CREATE UNIQUE INDEX uk_rule_binding_revision_binding ON rule_binding_revision (tenant_id, binding_id, binding_revision);
CREATE INDEX idx_rule_binding_revision_rule ON rule_binding_revision (tenant_id, rule_id, id);

COMMENT ON TABLE rule_binding_revision IS '发布选择的不可变范围和参数（租户级，强制 RLS）';
COMMENT ON COLUMN rule_binding_revision.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_binding_revision.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_binding_revision.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_binding_revision.binding_id IS '所属绑定 UUID';
COMMENT ON COLUMN rule_binding_revision.binding_revision IS '原始绑定编辑修订';
COMMENT ON COLUMN rule_binding_revision.selector IS '规范范围和产品级参数';
COMMENT ON COLUMN rule_binding_revision.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_binding_revision.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_binding_revision.created_by IS '创建主体';
COMMENT ON COLUMN rule_binding_revision.updated_by IS '最近更新主体';

ALTER TABLE rule_binding_revision ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_binding_revision FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_binding_revision_tenant ON rule_binding_revision
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_override (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    binding_revision_id       uuid NOT NULL,
    device_id                 uuid NOT NULL,
    parameters                bytea NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_override PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_override_device ON rule_override (tenant_id, binding_revision_id, device_id);
CREATE INDEX idx_rule_override_object ON rule_override (tenant_id, device_id, binding_revision_id);

COMMENT ON TABLE rule_override IS '绑定明细中按设备稀疏覆盖的参数（租户级，强制 RLS）';
COMMENT ON COLUMN rule_override.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_override.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_override.binding_revision_id IS '所属绑定快照';
COMMENT ON COLUMN rule_override.device_id IS '显式覆盖设备';
COMMENT ON COLUMN rule_override.parameters IS '仅保存该设备显式设置的槽值和时间参数';
COMMENT ON COLUMN rule_override.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_override.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_override.created_by IS '创建主体';
COMMENT ON COLUMN rule_override.updated_by IS '最近更新主体';

ALTER TABLE rule_override ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_override FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_override_tenant ON rule_override
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_grant (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    authorizer_id             uuid NOT NULL,
    tenant_epoch              bigint NOT NULL,
    principal_epoch           bigint NOT NULL,
    grant_epoch               bigint NOT NULL,
    org_tree_version          bigint NOT NULL,
    permissions               bytea NOT NULL,
    revoked_at                timestamptz,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_grant PRIMARY KEY (id),
    CONSTRAINT ck_rule_grant_epoch CHECK (tenant_epoch > 0 AND principal_epoch > 0 AND grant_epoch > 0)
);

CREATE INDEX idx_rule_grant_authorizer ON rule_grant (tenant_id, authorizer_id, tenant_epoch);

COMMENT ON TABLE rule_grant IS '发布授权的不可变上界，后续许可仍须强复核（租户级，强制 RLS）';
COMMENT ON COLUMN rule_grant.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_grant.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_grant.authorizer_id IS '直接授权人';
COMMENT ON COLUMN rule_grant.tenant_epoch IS '授权时的租户纪元';
COMMENT ON COLUMN rule_grant.principal_epoch IS '授权时的主体纪元';
COMMENT ON COLUMN rule_grant.grant_epoch IS '授权时的共享权限纪元';
COMMENT ON COLUMN rule_grant.org_tree_version IS '原始组织树版本';
COMMENT ON COLUMN rule_grant.permissions IS '有序的必要权限码';
COMMENT ON COLUMN rule_grant.revoked_at IS '确认失权时刻，不允许重新激活';
COMMENT ON COLUMN rule_grant.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_grant.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_grant.created_by IS '创建主体';
COMMENT ON COLUMN rule_grant.updated_by IS '最近更新主体';

ALTER TABLE rule_grant ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_grant FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_grant_tenant ON rule_grant
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE TABLE rule_reference (
    id                        uuid NOT NULL,
    tenant_id                 uuid NOT NULL,
    rule_id                   uuid NOT NULL,
    version_id                uuid NOT NULL,
    resource_kind             text NOT NULL,
    resource_id               uuid NOT NULL,
    resource_revision         bigint NOT NULL,
    created_at                timestamptz NOT NULL,
    updated_at                timestamptz NOT NULL,
    created_by                text NOT NULL,
    updated_by                text NOT NULL,
    CONSTRAINT pk_rule_reference PRIMARY KEY (id)
);

CREATE UNIQUE INDEX uk_rule_reference_resource ON rule_reference (tenant_id, resource_kind, resource_id, resource_revision, version_id);
CREATE INDEX idx_rule_reference_version ON rule_reference (tenant_id, version_id, id);
CREATE INDEX idx_rule_reference_rule ON rule_reference (tenant_id, rule_id, id);

COMMENT ON TABLE rule_reference IS '版本依赖反向索引（租户级，强制 RLS）';
COMMENT ON COLUMN rule_reference.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_reference.tenant_id IS '所属租户 UUID';
COMMENT ON COLUMN rule_reference.rule_id IS '所属规则 UUID';
COMMENT ON COLUMN rule_reference.version_id IS '逻辑版本 UUID';
COMMENT ON COLUMN rule_reference.resource_kind IS '目标的语义类型';
COMMENT ON COLUMN rule_reference.resource_id IS '引用的不可变资源标识';
COMMENT ON COLUMN rule_reference.resource_revision IS '锁定的目标修订';
COMMENT ON COLUMN rule_reference.created_at IS '创建时刻（UTC）';
COMMENT ON COLUMN rule_reference.updated_at IS '最近更新时刻（UTC）';
COMMENT ON COLUMN rule_reference.created_by IS '创建主体';
COMMENT ON COLUMN rule_reference.updated_by IS '最近更新主体';

ALTER TABLE rule_reference ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_reference FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_reference_tenant ON rule_reference
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地及测试环境。生产只前滚。
DROP TABLE IF EXISTS rule_reference;
DROP TABLE IF EXISTS rule_grant;
DROP TABLE IF EXISTS rule_override;
DROP TABLE IF EXISTS rule_binding_revision;
DROP TABLE IF EXISTS rule_version;
DROP TABLE IF EXISTS rule_binding;
DROP TABLE IF EXISTS rule_script;
DROP TABLE IF EXISTS rule_definition;
DROP TABLE IF EXISTS rule_replica;
DROP TABLE IF EXISTS rule_catalog;
