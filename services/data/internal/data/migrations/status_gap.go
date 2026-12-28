package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"
)

func statusGapPermissions(r Roles) *goose.Migration {
	const grant = `GRANT SELECT (tail_seq) ON ingest_progress TO %[1]s;
 GRANT SELECT (status_gap_revision) ON status_prefix TO %[2]s;
 GRANT SELECT (device_id,status_loss_revision),INSERT (device_id),UPDATE (device_id,status_loss_revision)
 ON coverage_gap TO %[2]s;`
	const revoke = `REVOKE SELECT (tail_seq) ON ingest_progress FROM %[1]s;
 REVOKE SELECT (status_gap_revision) ON status_prefix FROM %[2]s;
 REVOKE SELECT (device_id,status_loss_revision),INSERT (device_id),UPDATE (device_id,status_loss_revision)
 ON coverage_gap FROM %[2]s;`
	return goose.NewGoMigration(20261227160002, exec(fmt.Sprintf(grant, r.App, r.Writer)),
		exec(fmt.Sprintf(revoke, r.App, r.Writer)))
}
