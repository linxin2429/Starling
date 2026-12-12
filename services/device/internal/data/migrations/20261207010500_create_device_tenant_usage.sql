-- device：租户用量（配额的原子计数，PG-46；设计文档 D16、第 8.2 节）。
-- 首次使用时 INSERT … ON CONFLICT (tenant_id) DO NOTHING 建行；增加用条件 UPDATE（没有返回行即 QUOTA_EXCEEDED），
-- 减少直接减（CHECK 兜底）；当日计数按 UTC 日重置。与业务写入同一事务并放在事务的最后（第 6.1 节加锁顺序）。
-- +goose Up
CREATE TABLE device_tenant_usage (
    id                uuid        NOT NULL,
    tenant_id         uuid        NOT NULL,
    device_count      integer     NOT NULL DEFAULT 0,
    group_count       integer     NOT NULL DEFAULT 0,
    active_task_count integer     NOT NULL DEFAULT 0,
    upload_day        date,
    upload_count      integer     NOT NULL DEFAULT 0,
    export_day        date,
    export_count      integer     NOT NULL DEFAULT 0,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    created_by        text        NOT NULL,
    updated_by        text        NOT NULL,
    CONSTRAINT pk_device_tenant_usage PRIMARY KEY (id),
    CONSTRAINT ck_device_tenant_usage_counts CHECK (device_count >= 0 AND group_count >= 0 AND active_task_count >= 0
        AND upload_count >= 0 AND export_count >= 0)
);

CREATE UNIQUE INDEX uk_device_tenant_usage_tenant_id ON device_tenant_usage (tenant_id);

COMMENT ON TABLE device_tenant_usage IS '租户用量（租户级，启用 RLS）：每租户一行，设备数、分组数、活动任务数与当日签发数的原子计数（条件 UPDATE，没有返回行即超额）';
COMMENT ON COLUMN device_tenant_usage.id IS '记录 ID（UUIDv7）';
COMMENT ON COLUMN device_tenant_usage.tenant_id IS '所属租户 ID';
COMMENT ON COLUMN device_tenant_usage.device_count IS '未删除的设备数（创建、批量创建与导入加，删除减）';
COMMENT ON COLUMN device_tenant_usage.group_count IS '未删除的分组数';
COMMENT ON COLUMN device_tenant_usage.active_task_count IS '排队与运行中的导入导出任务数（进入任何终态时由终态钩子扣减）';
COMMENT ON COLUMN device_tenant_usage.upload_day IS '导入上传地址计数所属的 UTC 日；为空表示尚未签发';
COMMENT ON COLUMN device_tenant_usage.upload_count IS 'upload_day 当日签发的导入上传地址数（跨日时重置为 1）';
COMMENT ON COLUMN device_tenant_usage.export_day IS '导出任务计数所属的 UTC 日；为空表示尚未创建';
COMMENT ON COLUMN device_tenant_usage.export_count IS 'export_day 当日创建的导出任务数（跨日时重置为 1）';
COMMENT ON COLUMN device_tenant_usage.created_at IS '创建时间（UTC）';
COMMENT ON COLUMN device_tenant_usage.updated_at IS '最后更新时间（UTC）';
COMMENT ON COLUMN device_tenant_usage.created_by IS '创建主体';
COMMENT ON COLUMN device_tenant_usage.updated_by IS '最后更新主体';

ALTER TABLE device_tenant_usage ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_tenant_usage FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_tenant_usage_tenant ON device_tenant_usage
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);

-- +goose Down
-- 仅用于本地与测试环境；生产禁止执行 down（PG-50）
DROP TABLE IF EXISTS device_tenant_usage;
