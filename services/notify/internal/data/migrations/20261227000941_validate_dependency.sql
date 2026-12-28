-- +goose Up
ALTER TABLE notify_work VALIDATE CONSTRAINT ck_notify_work_dependency;

-- +goose Down
-- 回退 00940 时统一移除约束，单独回退校验保持已有约束。
SELECT 1;
