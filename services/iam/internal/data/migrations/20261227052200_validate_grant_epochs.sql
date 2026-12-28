-- +goose Up
-- PG-54：与添加约束分开验证，避免持有排他锁扫描存量行。
ALTER TABLE tenant VALIDATE CONSTRAINT ck_tenant_tenant_epoch;
ALTER TABLE tenant_setting VALIDATE CONSTRAINT ck_tenant_setting_grant_epoch;
ALTER TABLE iam_user VALIDATE CONSTRAINT ck_iam_user_principal_epoch;
ALTER TABLE app VALIDATE CONSTRAINT ck_app_principal_epoch;

-- +goose Down
-- 验证不改动数据；回退到上一版仍保留约束，前一个迁移负责删列。
