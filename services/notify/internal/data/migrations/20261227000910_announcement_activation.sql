-- +goose Up
ALTER TABLE announcement ADD COLUMN activated_at timestamptz;
COMMENT ON COLUMN announcement.activated_at IS '已核验审批并冻结受众的生效时刻。定时公告为空时对本人不可见';
ALTER TABLE announcement ADD CONSTRAINT ck_announcement_activation CHECK
    (activated_at IS NULL OR (activated_at >= start_at AND activated_at < end_at)) NOT VALID;

-- 同一语句保留已有三种待办，扩展 activate。新写入即受替代约束检查，旧行另行验证。
-- squawk-ignore ban-drop-constraint
ALTER TABLE notify_work DROP CONSTRAINT ck_notify_work_kind,
    ADD CONSTRAINT ck_notify_work_kind CHECK (kind IN ('resolve', 'deliver', 'expire', 'activate')) NOT VALID;
COMMENT ON COLUMN notify_work.kind IS '待办类别：解析、交付、验证过期或定时公告生效';
COMMENT ON COLUMN notify_work.object_id IS '消息、合并桶、验证挑战或定时公告的不可变修订ID';

-- +goose Down
-- 仅供无公告生效待办的开发库使用。保留待办时回退失败，防止旧版越过强核直接展示。
ALTER TABLE notify_work DROP CONSTRAINT ck_notify_work_kind,
    ADD CONSTRAINT ck_notify_work_kind CHECK (kind IN ('resolve', 'deliver', 'expire'));
COMMENT ON COLUMN notify_work.kind IS '待办类别';
COMMENT ON COLUMN notify_work.object_id IS '消息或合并桶ID';
ALTER TABLE announcement DROP CONSTRAINT ck_announcement_activation, DROP COLUMN activated_at;
