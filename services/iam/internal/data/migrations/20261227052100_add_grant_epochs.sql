-- +goose Up
-- PG-51、PG-54：常量默认值保证旧写者仍可用。待所有授权写路径完成滚动升级后才能启用长期授权。
ALTER TABLE tenant ADD COLUMN tenant_epoch bigint NOT NULL DEFAULT 1;
ALTER TABLE tenant ADD CONSTRAINT ck_tenant_tenant_epoch CHECK (tenant_epoch > 0) NOT VALID;
COMMENT ON COLUMN tenant.tenant_epoch IS '租户授权代次，停用时递增，恢复不回退';

ALTER TABLE tenant_setting ADD COLUMN grant_epoch bigint NOT NULL DEFAULT 1;
ALTER TABLE tenant_setting ADD CONSTRAINT ck_tenant_setting_grant_epoch CHECK (grant_epoch > 0) NOT VALID;
COMMENT ON COLUMN tenant_setting.grant_epoch IS '租户共享授权代次，角色、组织、套餐或内置授权连续性中断时递增';

COMMENT ON COLUMN tenant_setting.perm_version IS '租户权限版本（令牌 pv），角色权限或范围变化、删除角色、目录升级、无会话用户停用或删除、套餐权益收缩时递增';

ALTER TABLE iam_user ADD COLUMN principal_epoch bigint NOT NULL DEFAULT 1;
ALTER TABLE iam_user ADD CONSTRAINT ck_iam_user_principal_epoch CHECK (principal_epoch > 0) NOT VALID;
COMMENT ON COLUMN iam_user.principal_epoch IS '用户授权代次，停用、删除、移除角色或部门变动时递增';

ALTER TABLE app ADD COLUMN principal_epoch bigint NOT NULL DEFAULT 1;
ALTER TABLE app ADD CONSTRAINT ck_app_principal_epoch CHECK (principal_epoch > 0) NOT VALID;
COMMENT ON COLUMN app.principal_epoch IS '应用授权代次，应用、负责人或密钥授权连续性中断时递增';

-- +goose Down
-- 仅用于本地和测试。生产回退时保留授权代次，重新核对受影响的授权。
ALTER TABLE app DROP COLUMN principal_epoch;
ALTER TABLE iam_user DROP COLUMN principal_epoch;
COMMENT ON COLUMN tenant_setting.perm_version IS '租户权限版本（令牌 pv）：角色权限 / 数据范围变化、删除角色、目录升级时加 1';
ALTER TABLE tenant_setting DROP COLUMN grant_epoch;
ALTER TABLE tenant DROP COLUMN tenant_epoch;
