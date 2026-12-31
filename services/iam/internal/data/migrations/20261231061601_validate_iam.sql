-- +goose Up
-- PG-54：释放扩展列的排他锁后再扫描存量行。
ALTER TABLE tenant_setting VALIDATE CONSTRAINT ck_tenant_setting_resource_grant_version;
ALTER TABLE tenant VALIDATE CONSTRAINT ck_tenant_quota_overrides;
ALTER TABLE tenant VALIDATE CONSTRAINT ck_tenant_state;
ALTER TABLE audit_log VALIDATE CONSTRAINT ck_audit_log_repeat_count;
ALTER TABLE login_log VALIDATE CONSTRAINT ck_login_log_event;

-- +goose Down
-- 仅校验约束，上一份迁移负责回退。
