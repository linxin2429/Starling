-- +goose Up
ALTER TABLE status_prefix
    ADD COLUMN status_gap_revision bigint NOT NULL DEFAULT 0 CHECK (status_gap_revision >= 0);
COMMENT ON COLUMN status_prefix.status_gap_revision IS '最近可信静止切换时的租户状态覆盖修订，0 表示尚无该证明';
ALTER TABLE coverage_gap
    ADD COLUMN device_id uuid,
    ADD COLUMN status_loss_revision bigint CHECK (status_loss_revision > 0);
COMMENT ON COLUMN coverage_gap.device_id IS '仅可确证为单台设备的状态缺口填写，空表示按产品或租户范围保守处理';
COMMENT ON COLUMN coverage_gap.status_loss_revision IS '确认状态损失时推进的租户状态覆盖修订，早于该版本的设备前缀不可使用';

-- +goose Down
ALTER TABLE coverage_gap DROP COLUMN status_loss_revision, DROP COLUMN device_id;
ALTER TABLE status_prefix DROP COLUMN status_gap_revision;
