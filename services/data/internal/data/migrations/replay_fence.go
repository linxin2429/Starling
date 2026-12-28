package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"
)

func replayPermissions(r Roles) *goose.Migration {
	const grants = `REVOKE ALL ON data_dlq_replay_fence FROM PUBLIC,%[1]s,%[2]s,%[3]s;
GRANT SELECT (source_epoch,stream,stream_created_at,base_seq,frozen_reason) ON ingest_progress TO %[1]s;
GRANT SELECT (source_epoch,source_partition,guard_seq,block_size,retired_through,intent,plan_created_at)
    ON ingest_plan_gc TO %[1]s;
GRANT SELECT (plan_created_at), INSERT (plan_created_at),UPDATE (plan_created_at) ON ingest_plan_gc TO %[3]s;
GRANT SELECT (id,tenant_id), INSERT (id,tenant_id,source_epoch,source_partition,source_seq,stream,target_seq),
    DELETE ON data_dlq_replay_fence TO %[1]s;
GRANT SELECT (id,tenant_id,source_epoch,source_partition,source_seq,stream,target_seq,created_at),
    DELETE ON data_dlq_replay_fence TO %[3]s;`
	const down = `REVOKE SELECT (source_epoch,stream,stream_created_at,base_seq,frozen_reason)
    ON ingest_progress FROM %[1]s;
REVOKE SELECT (source_epoch,source_partition,guard_seq,block_size,retired_through,intent,plan_created_at)
    ON ingest_plan_gc FROM %[1]s;`
	return goose.NewGoMigration(20261227120002, exec(fmt.Sprintf(grants, r.App, r.Platform, r.Writer)),
		exec(fmt.Sprintf(down, r.App)))
}
