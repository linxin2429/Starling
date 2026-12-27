-- +goose Up
-- 与 ADD COLUMN 分开，校验历史数据时不继续持有扩展表结构的排他锁。
ALTER TABLE product VALIDATE CONSTRAINT ck_product_script_version;
ALTER TABLE product_topic_class VALIDATE CONSTRAINT ck_product_topic_class_script_access;

-- +goose Down
-- PostgreSQL 不能把已验证的约束直接改为 NOT VALID，仅本地回退时重建约束。
ALTER TABLE product DROP CONSTRAINT ck_product_script_version;
ALTER TABLE product ADD CONSTRAINT ck_product_script_version CHECK (script_version >= 0) NOT VALID;
ALTER TABLE product_topic_class DROP CONSTRAINT ck_product_topic_class_script_access;
ALTER TABLE product_topic_class ADD CONSTRAINT ck_product_topic_class_script_access
    CHECK (NOT is_script_enabled OR access IN ('pub', 'all')) NOT VALID;
