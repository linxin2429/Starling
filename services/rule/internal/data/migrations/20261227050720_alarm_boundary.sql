-- +goose Up
-- 默认值让已有进度和滚动升级期间旧副本写入的行沿用原前缀，不重取起点。新代码建行时显式写 NULL，由首次对账固定。
ALTER TABLE rule_alarm_progress ADD COLUMN started_at timestamptz DEFAULT now();
COMMENT ON COLUMN rule_alarm_progress.started_at IS '起始界限固定时刻（UTC），为空时不接管告警变化';

-- +goose Down
ALTER TABLE rule_alarm_progress DROP COLUMN started_at;
