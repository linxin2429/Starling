-- device：删除设备标签的 GIN 索引 idx_device_tags（ADR-0038，设计文档第 8.2 节、附录 A D-N-27）。
-- 设备表 FORCE ROW LEVEL SECURITY，jsonb 的 @>（jsonb_contains）与 ?（jsonb_exists）不是 LEAKPROOF，
-- 应用账号的查询不能以它们走该索引，DSL 的 tags.<key> 条件为租户内过滤；索引只带来写放大与存储开销。
-- DROP INDEX CONCURRENTLY 不阻塞设备表的读写，不能在事务块内执行，单独成文件（PG-55）；
-- 中途失败留下的 INVALID 索引由重新执行本迁移删除（IF EXISTS 使重试幂等）。
-- +goose NO TRANSACTION
-- +goose Up
DROP INDEX CONCURRENTLY IF EXISTS idx_device_tags;

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）。按 20261207010100_create_device.sql 的原定义重建
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_device_tags ON device USING gin (tags) WHERE deleted_at IS NULL;
