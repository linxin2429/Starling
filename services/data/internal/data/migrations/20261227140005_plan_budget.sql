-- +goose Up
ALTER TABLE ingest_health ADD COLUMN maintenance_times timestamptz[];
COMMENT ON COLUMN ingest_health.maintenance_times IS '本分区近一秒计划回收管理请求的主库预留时刻，换主沿用';
ALTER TABLE ingest_health ADD CONSTRAINT ck_ingest_health_maintenance_times
    CHECK (cardinality(maintenance_times)<=10) NOT VALID;

-- +goose Down
ALTER TABLE ingest_health DROP COLUMN maintenance_times;
