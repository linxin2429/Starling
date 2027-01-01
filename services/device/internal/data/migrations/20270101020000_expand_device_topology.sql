-- +goose Up
ALTER TABLE device
    ADD COLUMN gateway_id uuid,
    ADD COLUMN gateway_changed_at timestamptz,
    ADD COLUMN topology_request_at timestamptz,
    ADD CONSTRAINT ck_device_gateway CHECK (
        gateway_id IS NULL OR (gateway_changed_at IS NOT NULL AND gateway_id <> id)
    ) NOT VALID;

COMMENT ON COLUMN device.gateway_id IS '当前网关设备 ID，未挂载为空';
COMMENT ON COLUMN device.gateway_changed_at IS '归属最近变化时间，已挂载时为挂载时间';
COMMENT ON COLUMN device.topology_request_at IS '最近一次成功处理的拓扑请求接收时间，含未改变归属的请求';

-- +goose Down
-- 仅供本地和测试环境。
ALTER TABLE device DROP CONSTRAINT ck_device_gateway,
    DROP COLUMN topology_request_at, DROP COLUMN gateway_changed_at, DROP COLUMN gateway_id;
