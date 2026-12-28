-- +goose Up
-- 与前一迁移分开验证，不在持有强锁时扫描历史表。
ALTER TABLE announcement VALIDATE CONSTRAINT ck_announcement_activation;
ALTER TABLE notify_work VALIDATE CONSTRAINT ck_notify_work_kind;

-- +goose Down
-- 保持已验证的约束，约束定义随前一迁移回退。
SELECT 1;
