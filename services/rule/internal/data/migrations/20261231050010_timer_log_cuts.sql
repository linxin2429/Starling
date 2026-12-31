-- +goose Up
-- 到期结算除 EVENTS 外还须等待遥测日志。旧版本不读这两列，新增可空列不影响它。
ALTER TABLE rule_timer_intent
    ADD COLUMN source_raw_cut bigint,
    ADD COLUMN source_log_cut bigint;
COMMENT ON COLUMN rule_timer_intent.source_raw_cut IS '本次结算首次观察到的遥测原始日志末尾序号，0 表示当时没有数据，空表示尚未固定';
COMMENT ON COLUMN rule_timer_intent.source_log_cut IS '标准化日志越过 source_raw_cut 之后固定的帧序号，读者的位置到达它才能结算，空表示尚未固定';

-- +goose Down
ALTER TABLE rule_timer_intent DROP COLUMN IF EXISTS source_raw_cut, DROP COLUMN IF EXISTS source_log_cut;
