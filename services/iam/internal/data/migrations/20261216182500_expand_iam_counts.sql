-- PG-16、PG-51：兼容扩展。旧实例只写原列，切读前须在旧实例退出后分批核对与回填。
-- +goose Up
ALTER TABLE department ADD COLUMN sort_order_v2 bigint;
COMMENT ON COLUMN department.sort_order_v2 IS '同级排序号，双写过渡期仍以 sort_order 为准，历史记录可为空';

ALTER TABLE iam_user ADD COLUMN failed_login_count_v2 bigint;
-- 沿用原列非负约束。允许 NULL，待旧实例退出并分批回填后再验证历史行（PG-54）。
ALTER TABLE iam_user ADD CONSTRAINT ck_iam_user_failed_login_count_v2
    CHECK (failed_login_count_v2 >= 0) NOT VALID;
COMMENT ON COLUMN iam_user.failed_login_count_v2 IS '窗口内连续登录失败次数，双写过渡期仍以 failed_login_count 为准，历史记录可为空';

-- +goose Down
-- 仅供本地和测试回退。生产保留两列，按 PG-50 只前滚。
ALTER TABLE iam_user DROP COLUMN failed_login_count_v2;
ALTER TABLE department DROP COLUMN sort_order_v2;
