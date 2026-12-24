-- data 的跨租户档位与结构登记是平台级表（PG-27）。重放任务配额按租户启用 RLS。
-- +goose Up
CREATE TABLE tenant_storage (
    id uuid NOT NULL,
    storage_tier text NOT NULL,
    periods jsonb NOT NULL,
    aggregate_version bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_tenant_storage PRIMARY KEY (id),
    CONSTRAINT ck_tenant_storage_tier CHECK (storage_tier IN ('d30', 'd90', 'd365', 'd1095')),
    CONSTRAINT ck_tenant_storage_periods CHECK (jsonb_typeof(periods) = 'array' AND jsonb_array_length(periods) > 0),
    CONSTRAINT ck_tenant_storage_version CHECK (aggregate_version >= 1),
    CONSTRAINT ck_tenant_storage_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
COMMENT ON TABLE tenant_storage IS '平台级档位历史，按事件接收时刻选择写入库';
COMMENT ON COLUMN tenant_storage.id IS '租户 ID，取自 iam';
COMMENT ON COLUMN tenant_storage.storage_tier IS 'iam 中最新档位';
COMMENT ON COLUMN tenant_storage.periods IS '按时间升序、相邻且左闭右开的路由段';
COMMENT ON COLUMN tenant_storage.aggregate_version IS '已应用的 iam 聚合版本';
COMMENT ON COLUMN tenant_storage.created_at IS '创建时间';
COMMENT ON COLUMN tenant_storage.updated_at IS '最后更新时间';
COMMENT ON COLUMN tenant_storage.created_by IS '创建服务';
COMMENT ON COLUMN tenant_storage.updated_by IS '更新服务';

CREATE TABLE super_table (
    id uuid NOT NULL,
    database_name text NOT NULL,
    stable_name text NOT NULL,
    product_tenant_id uuid,
    product_id uuid,
    columns jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_super_table PRIMARY KEY (id),
    CONSTRAINT ck_super_table_names CHECK (char_length(database_name) BETWEEN 1 AND 64
        AND char_length(stable_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_super_table_product CHECK ((product_tenant_id IS NULL) = (product_id IS NULL)),
    CONSTRAINT ck_super_table_columns CHECK (jsonb_typeof(columns) = 'object'),
    CONSTRAINT ck_super_table_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_super_table_database_name_stable_name ON super_table (database_name, stable_name);
COMMENT ON TABLE super_table IS '平台级超级表预期结构，先登记再执行 DDL，保留已删除产品的登记';
COMMENT ON COLUMN super_table.id IS '登记 ID（UUIDv7）';
COMMENT ON COLUMN super_table.database_name IS 'TDengine 库名';
COMMENT ON COLUMN super_table.stable_name IS '超级表名';
COMMENT ON COLUMN super_table.product_tenant_id IS '产品所属租户 ID，固定表为空';
COMMENT ON COLUMN super_table.product_id IS '所属产品 ID，固定表为空';
COMMENT ON COLUMN super_table.columns IS '列名到目标类型的映射，不含标签，仅合并新增列或扩大字符串宽度';
COMMENT ON COLUMN super_table.created_at IS '创建时间';
COMMENT ON COLUMN super_table.updated_at IS '最后更新时间';
COMMENT ON COLUMN super_table.created_by IS '创建服务';
COMMENT ON COLUMN super_table.updated_by IS '更新服务';

CREATE TABLE schema_request (
    id uuid NOT NULL,
    database_name text NOT NULL,
    stable_name text NOT NULL,
    product_tenant_id uuid,
    product_id uuid,
    request_seq bigint NOT NULL,
    handled_seq bigint NOT NULL DEFAULT 0,
    state text NOT NULL,
    error_code text,
    error_message text,
    attempts bigint NOT NULL DEFAULT 0,
    next_attempt_at timestamptz,
    requested_at timestamptz NOT NULL,
    finished_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL DEFAULT 'system:data',
    updated_by text NOT NULL DEFAULT 'system:data',
    CONSTRAINT pk_schema_request PRIMARY KEY (id),
    CONSTRAINT ck_schema_request_names CHECK (char_length(database_name) BETWEEN 1 AND 64
        AND char_length(stable_name) BETWEEN 1 AND 64),
    CONSTRAINT ck_schema_request_product CHECK ((product_tenant_id IS NULL) = (product_id IS NULL)),
    CONSTRAINT ck_schema_request_seq CHECK (request_seq >= 1 AND handled_seq BETWEEN 0 AND request_seq),
    CONSTRAINT ck_schema_request_attempts CHECK (attempts >= 0),
    CONSTRAINT ck_schema_request_error CHECK (error_code IN
        ('PRODUCT_NOT_FOUND', 'DATABASE_MISSING', 'SCHEMA_CONFLICT', 'ROW_BUDGET_EXCEEDED')),
    CONSTRAINT ck_schema_request_message CHECK (char_length(error_message) <= 1024),
    CONSTRAINT ck_schema_request_state CHECK (state IN ('pending', 'done', 'failed')
        AND (state = 'pending') = (next_attempt_at IS NOT NULL)
        AND (state = 'pending') = (finished_at IS NULL)
        AND (state = 'pending') = (handled_seq < request_seq)
        AND (state = 'failed') = (error_code IS NOT NULL)),
    CONSTRAINT ck_schema_request_actors CHECK (created_by = 'system:data' AND updated_by = 'system:data')
);
CREATE UNIQUE INDEX uk_schema_request_database_name_stable_name ON schema_request (database_name, stable_name);
CREATE INDEX idx_schema_request_next_attempt_at ON schema_request (next_attempt_at) WHERE state = 'pending';
COMMENT ON TABLE schema_request IS '平台级超级表补偿请求，每个库和超级表仅一行';
COMMENT ON COLUMN schema_request.id IS '请求 ID（UUIDv7）';
COMMENT ON COLUMN schema_request.database_name IS 'TDengine 库名';
COMMENT ON COLUMN schema_request.stable_name IS '超级表名';
COMMENT ON COLUMN schema_request.product_tenant_id IS '产品所属租户 ID，固定表为空';
COMMENT ON COLUMN schema_request.product_id IS '所属产品 ID，固定表为空';
COMMENT ON COLUMN schema_request.request_seq IS '写入方请求序号，每次新请求递增';
COMMENT ON COLUMN schema_request.handled_seq IS '已处理到的请求序号，领到旧序号不能覆盖新请求';
COMMENT ON COLUMN schema_request.state IS '处理状态，pending 待处理，done 成功，failed 终止';
COMMENT ON COLUMN schema_request.error_code IS '永久失败的原因码';
COMMENT ON COLUMN schema_request.error_message IS '最近一次失败的脱敏摘要';
COMMENT ON COLUMN schema_request.attempts IS '本轮处理次数，用于退避';
COMMENT ON COLUMN schema_request.next_attempt_at IS '预定下次重试时间，仅待处理状态非空';
COMMENT ON COLUMN schema_request.requested_at IS '本轮等待起点';
COMMENT ON COLUMN schema_request.finished_at IS '本轮结束时间，待处理时为空';
COMMENT ON COLUMN schema_request.created_at IS '创建时间';
COMMENT ON COLUMN schema_request.updated_at IS '最后更新时间';
COMMENT ON COLUMN schema_request.created_by IS '创建服务';
COMMENT ON COLUMN schema_request.updated_by IS '更新服务';

CREATE TABLE data_tenant_usage (
    id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    active_task_count bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    created_by text NOT NULL,
    updated_by text NOT NULL,
    CONSTRAINT pk_data_tenant_usage PRIMARY KEY (id),
    CONSTRAINT ck_data_tenant_usage_tasks CHECK (active_task_count >= 0),
    CONSTRAINT ck_data_tenant_usage_actors CHECK (char_length(created_by) BETWEEN 1 AND 64
        AND char_length(updated_by) BETWEEN 1 AND 64)
);
CREATE UNIQUE INDEX uk_data_tenant_usage_tenant_id ON data_tenant_usage (tenant_id);
COMMENT ON TABLE data_tenant_usage IS '租户级任务配额，随任务开始和终结在同一事务中更新';
COMMENT ON COLUMN data_tenant_usage.id IS '用量 ID（UUIDv7）';
COMMENT ON COLUMN data_tenant_usage.tenant_id IS '所属租户 ID，重放任务归属平台租户';
COMMENT ON COLUMN data_tenant_usage.active_task_count IS '未结束任务数';
COMMENT ON COLUMN data_tenant_usage.created_at IS '创建时间';
COMMENT ON COLUMN data_tenant_usage.updated_at IS '最后更新时间';
COMMENT ON COLUMN data_tenant_usage.created_by IS '创建主体';
COMMENT ON COLUMN data_tenant_usage.updated_by IS '更新主体';
ALTER TABLE data_tenant_usage ENABLE ROW LEVEL SECURITY;
ALTER TABLE data_tenant_usage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_data_tenant_usage_tenant ON data_tenant_usage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 只允许在开发、测试环境使用（PG-50）。
DROP TABLE IF EXISTS data_tenant_usage;
DROP TABLE IF EXISTS schema_request;
DROP TABLE IF EXISTS super_table;
DROP TABLE IF EXISTS tenant_storage;
