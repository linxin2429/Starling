-- +goose Up
ALTER TABLE device VALIDATE CONSTRAINT ck_device_create_source;
ALTER TABLE security_sample VALIDATE CONSTRAINT ck_security_sample_source;

-- +goose Down
-- 验证不改变约束的写入语义，回退建表迁移时一并移除。
