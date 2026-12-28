package migrations

import (
	"fmt"

	"github.com/pressly/goose/v3"
)

func aggregatePermissions(r Roles) *goose.Migration {
	const stmt = `REVOKE ALL ON rule_aggregate_batch FROM PUBLIC,%s,%s,%s;
 GRANT SELECT,INSERT,UPDATE,DELETE ON rule_aggregate_batch TO %s;`
	return goose.NewGoMigration(20261227110002, exec(fmt.Sprintf(stmt, r.App, r.Platform, r.Writer, r.App)),
		exec(fmt.Sprintf("REVOKE ALL ON rule_aggregate_batch FROM %s", r.App)))
}

func rollupPermissions(r Roles) *goose.Migration {
	const tables = "data_request,data_export_spec,rollup_schedule,rollup_occurrence,rollup_policy," +
		"rollup_window,rollup_batch,rollup_roster_page,data_orphan_check,data_prefix_checkpoint"
	revoke := fmt.Sprintf("REVOKE ALL ON %s FROM PUBLIC,%s,%s,%s;", tables, r.App, r.Platform, r.Writer)
	const grants = `
 GRANT SELECT,INSERT,UPDATE,DELETE ON %[4]s TO %[1]s;
 GRANT SELECT(tenant_id,id,next_attempt_at) ON rollup_schedule TO %[2]s;
 CREATE POLICY rls_rollup_schedule_platform ON rollup_schedule FOR SELECT TO %[2]s
    USING (current_setting('app.bypass_rls', true)='on');
 GRANT SELECT(id) ON tenant_storage TO %[2]s;
 GRANT SELECT(id,tenant_id,product_id,granularity,window_start,paths,generation_id,state)
    ON rollup_window TO %[3]s;
 GRANT SELECT(id,tenant_id,window_id,product_id,generation_id,page_no,device_ids,object_digest,object_size,
    expected_rows,confirmed_rows,state,attempts,next_attempt_at,lease_version,lease_until,closed_at),
    UPDATE(state,attempts,confirmed_rows,next_attempt_at,lease_version,lease_until,updated_at,updated_by)
    ON rollup_batch TO %[3]s;
 GRANT SELECT(tenant_id,plan_day,platform_day,platform_findings,platform_table,platform_cursor,platform_started_at),
    UPDATE(platform_day,platform_findings,platform_table,platform_cursor,platform_started_at,updated_at,
 updated_by) ON data_orphan_check TO %[3]s;
 `
	return goose.NewGoMigration(20261227110004, exec(revoke+fmt.Sprintf(grants, r.App, r.Platform, r.Writer,
		tables)),
		exec(revoke+" DROP POLICY rls_rollup_schedule_platform ON rollup_schedule;"+
			fmt.Sprintf("REVOKE SELECT(id) ON tenant_storage FROM %s;", r.Platform)))
}
