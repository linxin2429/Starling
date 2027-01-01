-- +goose Up
-- 丢失的上报认得出设备时只影响这台设备的窗口。没有丢失就没有行。
CREATE TABLE rule_device_gap (
    id           uuid NOT NULL,
    tenant_id    uuid NOT NULL,
    device_id    uuid NOT NULL,
    gap_end      timestamptz NOT NULL,
    reason       text NOT NULL,
    created_at   timestamptz NOT NULL,
    updated_at   timestamptz NOT NULL,
    created_by   text NOT NULL,
    updated_by   text NOT NULL,
    CONSTRAINT pk_rule_device_gap PRIMARY KEY (id)
);
CREATE UNIQUE INDEX uk_rule_device_gap_tenant_id_device_id ON rule_device_gap (tenant_id, device_id);

COMMENT ON TABLE rule_device_gap IS '设备上报丢失的界限，窗口从界限之后重新计时，界限满 30 天后清理';
COMMENT ON COLUMN rule_device_gap.id IS '主键（UUIDv7）';
COMMENT ON COLUMN rule_device_gap.tenant_id IS '所属租户';
COMMENT ON COLUMN rule_device_gap.device_id IS '丢失上报的设备';
COMMENT ON COLUMN rule_device_gap.gap_end IS '缺口界限，登记时刻加时钟余量，接收时刻晚于它的上报都没有丢失，只增不减';
COMMENT ON COLUMN rule_device_gap.reason IS '最近一次丢失的稳定分类，不含业务正文';
COMMENT ON COLUMN rule_device_gap.created_at IS '首次登记时间';
COMMENT ON COLUMN rule_device_gap.updated_at IS '最后更新时间';
COMMENT ON COLUMN rule_device_gap.created_by IS '登记主体';
COMMENT ON COLUMN rule_device_gap.updated_by IS '最后更新主体';

ALTER TABLE rule_device_gap ENABLE ROW LEVEL SECURITY;
ALTER TABLE rule_device_gap FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_rule_device_gap_tenant ON rule_device_gap
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- 以下三列上一版本都不读写，可空即可兼容。
ALTER TABLE rule_state ADD COLUMN resumed_at timestamptz;
COMMENT ON COLUMN rule_state.resumed_at IS '最近一次跨越来源缺口后的计时起点，空表示没有跨越，valid_from 保持不变';

ALTER TABLE rule_source_progress
    ADD COLUMN partition_gap_end timestamptz,
    ADD COLUMN scoped_at timestamptz;
COMMENT ON COLUMN rule_source_progress.partition_gap_end IS '整个分区的缺口界限，计入认不出设备的缺口和上一版本的写入，gap_end 为空时不生效';
COMMENT ON COLUMN rule_source_progress.scoped_at IS '能区分设备缺口的版本最后写入的时刻，与 updated_at 不同说明之后有上一版本写入';
COMMENT ON COLUMN rule_source_progress.gap_end IS '最近一次缺口的界限，包含已按设备登记的缺口，上一版本据此停止判断';
COMMENT ON COLUMN rule_source_progress.gap_first IS '历次缺口中最小的序号，零为没有缺口';
COMMENT ON COLUMN rule_source_progress.gap_last IS '历次缺口中最大的序号';
COMMENT ON COLUMN rule_source_progress.gap_start IS '第一次缺口的保守影响起点';
COMMENT ON COLUMN rule_source_progress.completed IS '连续处置位置，含已登记的缺口，窗口是否完整还要核对 partition_gap_end 和 rule_device_gap，遥测日志为最近一次巡检时的读者位置';

-- +goose Down
COMMENT ON COLUMN rule_source_progress.completed IS 'EVENTS 连续处置位置，含已声明缺口，必须同时检查状态段起点和 gap_end';
COMMENT ON COLUMN rule_source_progress.gap_start IS '未恢复缺口的保守影响起点';
COMMENT ON COLUMN rule_source_progress.gap_last IS '未恢复缺口最晚受影响的序号';
COMMENT ON COLUMN rule_source_progress.gap_first IS '未恢复缺口最早受影响的序号，零为无缺口';
COMMENT ON COLUMN rule_source_progress.gap_end IS '最近一次新缺口的确认时刻，跨越此处的状态段禁止继续推断';
ALTER TABLE rule_source_progress DROP COLUMN IF EXISTS partition_gap_end, DROP COLUMN IF EXISTS scoped_at;
ALTER TABLE rule_state DROP COLUMN IF EXISTS resumed_at;
DROP TABLE IF EXISTS rule_device_gap;
