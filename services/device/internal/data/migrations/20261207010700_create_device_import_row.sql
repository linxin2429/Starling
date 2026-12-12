-- device：导入暂存行（租户表），设计文档第 6.8、8.2 节。任务的首步写入（pending / invalid），每步按行推进，
-- 任务进入终态时由终态钩子删除本任务的行。device_id 不建索引（PG-34 的偏差：临时暂存表只按任务读取，不按设备关联查询）。
-- +goose Up
CREATE TABLE device_import_row (
    id                uuid             NOT NULL,
    tenant_id         uuid             NOT NULL,
    task_id           uuid             NOT NULL,
    row_number        integer          NOT NULL,
    device_name       text             NOT NULL,
    display_name      text             NOT NULL DEFAULT '',
    tags              jsonb            NOT NULL DEFAULT '{}',
    longitude         double precision,
    latitude          double precision,
    altitude          double precision,
    coordinate_system text,
    status            text             NOT NULL,
    reason            text,
    detail            text,
    device_id         uuid,
    created_at        timestamptz      NOT NULL DEFAULT now(),
    updated_at        timestamptz      NOT NULL DEFAULT now(),
    created_by        text             NOT NULL,
    updated_by        text             NOT NULL,
    CONSTRAINT pk_device_import_row PRIMARY KEY (id),
    CONSTRAINT ck_device_import_row_row_number CHECK (row_number >= 1),
    CONSTRAINT ck_device_import_row_device_name CHECK (octet_length(device_name) <= 4096),
    CONSTRAINT ck_device_import_row_tags CHECK (jsonb_typeof(tags) = 'object'),
    CONSTRAINT ck_device_import_row_status CHECK (status IN ('pending', 'invalid', 'created', 'failed')),
    CONSTRAINT ck_device_import_row_reason CHECK ((status IN ('invalid', 'failed')) = (reason IS NOT NULL)),
    CONSTRAINT ck_device_import_row_detail CHECK (octet_length(detail) <= 256),
    CONSTRAINT ck_device_import_row_device_id CHECK (status <> 'created' OR device_id IS NOT NULL)
);

CREATE UNIQUE INDEX uk_device_import_row_tenant_id_task_id_row_number ON device_import_row (tenant_id, task_id, row_number);
CREATE INDEX idx_device_import_row_tenant_id_task_id_status ON device_import_row (tenant_id, task_id, status, row_number);

COMMENT ON TABLE device_import_row IS '导入暂存行（租户级，启用 RLS）：导入任务首步解析出的数据行，按行推进状态；任务结束时删除';
COMMENT ON COLUMN device_import_row.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN device_import_row.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_import_row.task_id IS '导入任务 ID（逻辑引用 device_task.id）';
COMMENT ON COLUMN device_import_row.row_number IS '数据行号（从 1 起，不含表头）';
COMMENT ON COLUMN device_import_row.device_name IS 'deviceName 原值（不合法的行同样保留，用于失败明细）';
COMMENT ON COLUMN device_import_row.display_name IS '昵称（已校验；空串表示未设置）';
COMMENT ON COLUMN device_import_row.tags IS '用户标签（已校验的 JSON 对象）';
COMMENT ON COLUMN device_import_row.longitude IS '安装位置经度（已校验）；未提供时为空';
COMMENT ON COLUMN device_import_row.latitude IS '安装位置纬度（已校验）；未提供时为空';
COMMENT ON COLUMN device_import_row.altitude IS '安装位置海拔（米）；未提供时为空';
COMMENT ON COLUMN device_import_row.coordinate_system IS '坐标系：wgs84、gcj02、bd09；未提供位置时为空';
COMMENT ON COLUMN device_import_row.status IS '行状态：pending 待处理、invalid 格式不合法或文件内重名、created 已创建、failed 创建失败';
COMMENT ON COLUMN device_import_row.reason IS 'invalid 与 failed 的原因（如 INVALID_ARGUMENT、DEVICE_NAME_DUPLICATED、QUOTA_EXCEEDED、NOT_PROCESSED）';
COMMENT ON COLUMN device_import_row.detail IS '失败说明：只由固定的字段路径与 rule 组成（不回显输入值），不超过 256 字节';
COMMENT ON COLUMN device_import_row.device_id IS '本行对应的设备 ID（处理时预先生成，创建成功后回填）；created 时必填';
COMMENT ON COLUMN device_import_row.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_import_row.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device_import_row.created_by IS '创建主体（system:device）';
COMMENT ON COLUMN device_import_row.updated_by IS '最后更新主体';

ALTER TABLE device_import_row ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_import_row FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_import_row_tenant ON device_import_row
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS device_import_row;
