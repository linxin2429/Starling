package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"
)

// 读取时按阶段核实原始上行、重试及事件目标，不能只看检查点状态。
func checkpointPermissions(r Roles) *goose.Migration {
	const grants = `GRANT SELECT (max_retry_seq,retry_seq,max_event_seq,events) ON ingest_checkpoint TO %s;
GRANT SELECT (contiguous_seq) ON ingest_progress TO %s;`
	const down = `REVOKE SELECT (max_retry_seq,retry_seq,max_event_seq,events) ON ingest_checkpoint FROM %s;
REVOKE SELECT (contiguous_seq) ON ingest_progress FROM %s;`
	return goose.NewGoMigration(20261227140002, exec(fmt.Sprintf(grants, r.App, r.App)),
		exec(fmt.Sprintf(down, r.App, r.App)))
}

func writerPermissions(r Roles) *goose.Migration {
	const grants = `GRANT SELECT (writer_digest), UPDATE (writer_digest) ON ingest_health TO %s;`
	const down = `REVOKE SELECT (writer_digest), UPDATE (writer_digest) ON ingest_health FROM %s;`
	return goose.NewGoMigration(20261227140004, exec(fmt.Sprintf(grants, r.Writer)), exec(fmt.Sprintf(down, r.Writer)))
}

func budgetPermissions(r Roles) *goose.Migration {
	const grants = `GRANT SELECT (maintenance_times), UPDATE (maintenance_times) ON ingest_health TO %s;`
	const down = `REVOKE SELECT (maintenance_times), UPDATE (maintenance_times) ON ingest_health FROM %s;`
	return goose.NewGoMigration(20261227140006, exec(fmt.Sprintf(grants, r.Writer)), exec(fmt.Sprintf(down, r.Writer)))
}
