-- +goose Up
-- PG-54 要求添加 CHECK 与存量行校验分开执行。已校验的先行部署执行此步也安全。
ALTER TABLE command VALIDATE CONSTRAINT ck_command_terminal_revision;

-- +goose Down
-- 校验不改变数据，回退到上一版仍保留约束，添加列的迁移负责删除。
