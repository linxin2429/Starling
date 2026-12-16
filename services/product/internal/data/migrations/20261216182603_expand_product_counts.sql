-- +goose Up
-- 扩展阶段不回填历史数据。旧实例只写原列，切读前须先完成校验和回填。
ALTER TABLE product_category
    ADD COLUMN sort_order_v2 bigint,
    ADD CONSTRAINT ck_product_category_sort_order_v2 CHECK (sort_order_v2 BETWEEN 0 AND 100000) NOT VALID;
COMMENT ON COLUMN product_category.sort_order_v2 IS '同级排序（0 到 100000），扩展期允许 NULL，旧实例写入或历史记录以 sort_order 为准';

ALTER TABLE product_tsl_version
    ADD COLUMN row_bytes_v2 bigint,
    ADD COLUMN column_count_v2 bigint,
    ADD CONSTRAINT ck_product_tsl_version_row_bytes_v2 CHECK (row_bytes_v2 >= 0) NOT VALID,
    ADD CONSTRAINT ck_product_tsl_version_column_count_v2 CHECK (column_count_v2 >= 0) NOT VALID;
COMMENT ON COLUMN product_tsl_version.row_bytes_v2 IS '发布后累积行长（字节，含 ts），扩展期允许 NULL，历史版本以 row_bytes 为准';
COMMENT ON COLUMN product_tsl_version.column_count_v2 IS '发布后累积列数（含 ts 与标签），扩展期允许 NULL，历史版本以 column_count 为准';

ALTER TABLE product_tsl_ledger
    ADD COLUMN row_bytes_v2 bigint,
    ADD COLUMN column_count_v2 bigint,
    ADD CONSTRAINT ck_product_tsl_ledger_row_bytes_v2 CHECK (row_bytes_v2 >= 0) NOT VALID,
    ADD CONSTRAINT ck_product_tsl_ledger_column_count_v2 CHECK (column_count_v2 >= 0) NOT VALID;
COMMENT ON COLUMN product_tsl_ledger.row_bytes_v2 IS '累积行长（字节，含 ts），扩展期允许 NULL，旧实例写入或历史记录以 row_bytes 为准';
COMMENT ON COLUMN product_tsl_ledger.column_count_v2 IS '累积列数（含 ts 与标签），扩展期允许 NULL，旧实例写入或历史记录以 column_count 为准';

ALTER TABLE product_tenant_usage
    ADD COLUMN product_count_v2 bigint,
    ADD CONSTRAINT ck_product_tenant_usage_product_count_v2 CHECK (product_count_v2 >= 0) NOT VALID;
COMMENT ON COLUMN product_tenant_usage.product_count_v2 IS '未删除的产品数，扩展期允许 NULL，旧实例写入或历史记录以 product_count 为准';

-- +goose Down
ALTER TABLE product_tenant_usage DROP COLUMN product_count_v2;
ALTER TABLE product_tsl_ledger DROP COLUMN row_bytes_v2, DROP COLUMN column_count_v2;
ALTER TABLE product_tsl_version DROP COLUMN row_bytes_v2, DROP COLUMN column_count_v2;
ALTER TABLE product_category DROP COLUMN sort_order_v2;
