-- +goose Up
-- 先锁 tenant_setting，再锁 tenant。列使用常量默认值或允许为空，兼容 N-1 的写入列清单。
ALTER TABLE tenant_setting ADD COLUMN resource_grant_version bigint NOT NULL DEFAULT 0;
ALTER TABLE tenant_setting ADD CONSTRAINT ck_tenant_setting_resource_grant_version
    CHECK (resource_grant_version >= 0) NOT VALID;
COMMENT ON COLUMN tenant_setting.resource_grant_version IS '租户资源授权版本，新增、撤销或清理到期授权时递增';

ALTER TABLE tenant ADD COLUMN quota_overrides jsonb NOT NULL DEFAULT '{}';
ALTER TABLE tenant ADD COLUMN delete_time timestamptz;
ALTER TABLE tenant ADD COLUMN purge_time timestamptz;
ALTER TABLE tenant ADD CONSTRAINT ck_tenant_quota_overrides CHECK (jsonb_typeof(quota_overrides) = 'object') NOT VALID;
-- 同一语句保留全部原有状态并增加注销状态，旧行另行校验。
-- squawk-ignore ban-drop-constraint
ALTER TABLE tenant DROP CONSTRAINT ck_tenant_state,
    ADD CONSTRAINT ck_tenant_state CHECK (state IN ('active', 'disabled', 'deleting', 'purging', 'deleted')) NOT VALID;
COMMENT ON COLUMN tenant.quota_overrides IS '租户配额覆盖，未指定的键沿用套餐限额';
COMMENT ON COLUMN tenant.delete_time IS '申请注销的时间，未申请或已撤回时为空';
COMMENT ON COLUMN tenant.purge_time IS '允许开始清除的时间，未申请或已撤回时为空';
COMMENT ON COLUMN tenant.state IS '状态：active 正常、disabled 停用、deleting 冷静期、purging 清除中、deleted 已注销';

ALTER TABLE role_binding ADD COLUMN source_provider_id uuid;
COMMENT ON COLUMN role_binding.source_provider_id IS '同步该角色绑定的身份源 ID，人工分配时为空';
ALTER TABLE session ADD COLUMN identity_provider_id uuid;
COMMENT ON COLUMN session.identity_provider_id IS '外部登录的身份源 ID，本地登录时为空';

-- P4 约束上限为一百万，沿用审计契约的 32 位计数。
-- squawk-ignore prefer-bigint-over-int
ALTER TABLE audit_log ADD COLUMN repeat_count integer NOT NULL DEFAULT 1;
ALTER TABLE audit_log ADD CONSTRAINT ck_audit_log_repeat_count CHECK (repeat_count BETWEEN 1 AND 1000000) NOT VALID;
COMMENT ON COLUMN audit_log.repeat_count IS '合并的同类审计操作次数，单次操作为 1，最多一百万次';

ALTER TABLE login_log ADD COLUMN provider_id uuid;
-- 同一语句保留全部原有事件并增加第二步挑战，旧行另行校验。
-- squawk-ignore ban-drop-constraint
ALTER TABLE login_log DROP CONSTRAINT ck_login_log_event,
    ADD CONSTRAINT ck_login_log_event CHECK (
        event IN ('login', 'logout', 'change_expired_password', 'refresh_token_reused', 'mfa_challenge')) NOT VALID;
COMMENT ON COLUMN login_log.provider_id IS '外部登录的身份源 ID，本地登录或未确定身份源时为空';
COMMENT ON COLUMN login_log.event IS '事件：login、logout、change_expired_password、refresh_token_reused、mfa_challenge';

-- +goose Down
-- 仅限本地和测试，若已有新状态或新事件，回退将失败。
ALTER TABLE tenant_setting DROP COLUMN resource_grant_version;
ALTER TABLE tenant DROP CONSTRAINT ck_tenant_state,
    ADD CONSTRAINT ck_tenant_state CHECK (state IN ('active', 'disabled')),
    DROP COLUMN quota_overrides, DROP COLUMN delete_time, DROP COLUMN purge_time;
COMMENT ON COLUMN tenant.state IS '状态：active 正常、disabled 已停用';
ALTER TABLE role_binding DROP COLUMN source_provider_id;
ALTER TABLE session DROP COLUMN identity_provider_id;
ALTER TABLE audit_log DROP COLUMN repeat_count;
ALTER TABLE login_log DROP CONSTRAINT ck_login_log_event,
    ADD CONSTRAINT ck_login_log_event CHECK (event IN ('login', 'logout', 'change_expired_password', 'refresh_token_reused')),
    DROP COLUMN provider_id;
COMMENT ON COLUMN login_log.event IS '事件：login、logout、change_expired_password、refresh_token_reused';
