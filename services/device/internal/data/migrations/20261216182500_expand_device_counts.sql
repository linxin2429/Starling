-- device：计数与行号扩展为 bigint（PG-16、PG-51）。旧实例只写原列，迁移不回填租户数据。
-- +goose Up
ALTER TABLE device_tenant_usage
    ADD COLUMN device_count_v2 bigint,
    ADD COLUMN group_count_v2 bigint,
    ADD COLUMN active_task_count_v2 bigint,
    ADD COLUMN upload_count_v2 bigint,
    ADD COLUMN export_count_v2 bigint,
    ADD CONSTRAINT ck_device_tenant_usage_counts_v2 CHECK (
        device_count_v2 >= 0 AND group_count_v2 >= 0 AND active_task_count_v2 >= 0
        AND upload_count_v2 >= 0 AND export_count_v2 >= 0
    ) NOT VALID;
COMMENT ON COLUMN device_tenant_usage.device_count_v2 IS '未删除设备数，NULL 表示旧行尚未双写，切读前以 device_count 为准';
COMMENT ON COLUMN device_tenant_usage.group_count_v2 IS '未删除分组数，NULL 表示旧行尚未双写，切读前以 group_count 为准';
COMMENT ON COLUMN device_tenant_usage.active_task_count_v2 IS '排队及运行中的导入导出任务数，NULL 表示旧行尚未双写，切读前以 active_task_count 为准';
COMMENT ON COLUMN device_tenant_usage.upload_count_v2 IS 'upload_day 当日签发的导入上传地址数，NULL 表示旧行尚未双写，切读前以 upload_count 为准';
COMMENT ON COLUMN device_tenant_usage.export_count_v2 IS 'export_day 当日创建的导出任务数，NULL 表示旧行尚未双写，切读前以 export_count 为准';

ALTER TABLE device_group
    ADD COLUMN member_count_v2 bigint,
    ADD CONSTRAINT ck_device_group_member_count_v2 CHECK (member_count_v2 >= 0) NOT VALID;
COMMENT ON COLUMN device_group.member_count_v2 IS '静态分组成员数，动态分组为零，NULL 表示旧行尚未双写，切读前以 member_count 为准';

ALTER TABLE device_import_row
    ADD COLUMN row_number_v2 bigint,
    ADD CONSTRAINT ck_device_import_row_row_number_v2 CHECK (row_number_v2 >= 1) NOT VALID;
COMMENT ON COLUMN device_import_row.row_number_v2 IS '导入数据行号，从 1 起且不含表头，NULL 表示旧行尚未双写，切读前以 row_number 为准';

-- +goose Down
-- 仅用于本地和测试环境。生产回滚应用时保留扩展列。
ALTER TABLE device_import_row DROP COLUMN row_number_v2;
ALTER TABLE device_group DROP COLUMN member_count_v2;
ALTER TABLE device_tenant_usage
    DROP COLUMN export_count_v2,
    DROP COLUMN upload_count_v2,
    DROP COLUMN active_task_count_v2,
    DROP COLUMN group_count_v2,
    DROP COLUMN device_count_v2;
