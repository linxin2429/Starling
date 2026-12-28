package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"
)

func recoveryPermissions(r Roles) *goose.Migration {
	const grants = `REVOKE ALL ON data_model_boundary,data_replay_witness,ingest_recovery_audit,
    ingest_retired_epoch,data_retired_prefix
    FROM PUBLIC,%[1]s,%[2]s,%[3]s;
GRANT SELECT (tenant_id,product_id,property_path,effective_at) ON data_model_boundary TO %[1]s;
GRANT SELECT (tenant_id,product_id,property_path,effective_at,model_version) ON data_model_boundary TO %[3]s;
GRANT INSERT (id,tenant_id,source_epoch,stream,original_seq,target_seq,isolated_seq,mid,source_partition,
    uplink_seq,require_plan,wire_digest,envelope_digest,created_at,updated_at) ON data_replay_witness TO %[1]s;
GRANT SELECT (source_epoch) ON ingest_retired_epoch TO %[3]s;`
	const down = `REVOKE ALL ON data_replay_witness FROM %s;
REVOKE SELECT (source_epoch) ON ingest_retired_epoch FROM %s;
REVOKE ALL ON data_model_boundary FROM %[1]s,%[2]s;`
	return goose.NewGoMigration(20261227150002, exec(fmt.Sprintf(grants, r.App, r.Platform, r.Writer)),
		exec(fmt.Sprintf(down, r.App, r.Writer)))
}
