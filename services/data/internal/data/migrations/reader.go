package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"
)

// readerPermissions 收回建库时按 schema 为 data_ro 设置的默认整表读取权。
// 独立安装可能没有只读登录，常驻平台账号仍须限制到清理任务实际读取的列。
func readerPermissions(r Roles) *goose.Migration {
	const up = `DO $permissions$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname='data_ro') THEN
        REVOKE ALL ON ingest_health, ingest_progress, ingest_bitmap, ingest_checkpoint,
            ingest_plan_gc, ingest_recovery_audit, ingest_retired_epoch FROM data_ro;
    END IF;
END $permissions$;
REVOKE ALL ON data_task FROM %[1]s;
GRANT SELECT (tenant_id, id, state, end_time, progress_time) ON data_task TO %[1]s;`
	// 回退业务版本也不恢复平台表和任务载荷的整表读取权。
	return goose.NewGoMigration(20261227160100, exec(fmt.Sprintf(up, r.Platform)), exec("SELECT 1"))
}
