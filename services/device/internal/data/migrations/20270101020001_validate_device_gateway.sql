-- +goose Up
-- 单独验证，避免在扩列的排他锁内扫描设备表。
ALTER TABLE device VALIDATE CONSTRAINT ck_device_gateway;

-- +goose Down
-- 本地回退扩列时一并删除约束。
SELECT 1;
