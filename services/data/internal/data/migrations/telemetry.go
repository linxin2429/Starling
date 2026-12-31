package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"

	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
)

// telemetryTables 建立遥测日志的读者位置、未决与副本表。
func telemetryTables() *goose.Migration {
	return goose.NewGoMigration(20261231100001,
		exec(journal.ReaderUp+journal.OpenUp), exec(journal.OpenDown+journal.ReaderDown))
}

// telemetryPermissions 只授予写入账号按列读写。三张表跨租户且不启用 RLS，API、平台与只读账号都不能访问。
func telemetryPermissions(r Roles) *goose.Migration {
	const up = `REVOKE ALL ON telemetry_reader,telemetry_open,telemetry_member FROM PUBLIC,%[1]s,%[2]s,%[3]s;
DO $permissions$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname='data_ro') THEN
        REVOKE ALL ON telemetry_reader,telemetry_open,telemetry_member FROM data_ro;
    END IF;
END $permissions$;
GRANT SELECT (id,source_epoch,reader,log_partition,stream_since,start_seq,done_seq,holder,revision,renewed_at),
    INSERT (id,source_epoch,reader,log_partition,stream_since,start_seq,done_seq),
    UPDATE (done_seq,holder,revision,renewed_at,updated_at) ON telemetry_reader TO %[3]s;
GRANT SELECT (id,source_epoch,reader,log_partition,frame_seq,state,attempts,retry_seq,tenants,
    created_at,updated_at),
    INSERT (id,source_epoch,reader,log_partition,frame_seq,state,attempts,retry_seq,tenants),
    UPDATE (state,attempts,retry_seq,tenants,updated_at), DELETE ON telemetry_open TO %[3]s;
GRANT SELECT (id,reader,seen_at), INSERT (id,reader,seen_at), UPDATE (seen_at,updated_at), DELETE
    ON telemetry_member TO %[3]s;`
	const down = `REVOKE ALL ON telemetry_reader,telemetry_open,telemetry_member FROM %s;`
	return goose.NewGoMigration(20261231100002, exec(fmt.Sprintf(up, r.App, r.Platform, r.Writer)),
		exec(fmt.Sprintf(down, r.Writer)))
}
