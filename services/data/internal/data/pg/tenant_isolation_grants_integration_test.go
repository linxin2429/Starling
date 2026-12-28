//go:build integration

package pg_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

// 按迁移完成后的真实目录找出全部租户表，排除 P2 已有的三张表。
// 样本命中的子分区还会交由隔离助手直接验证，新增父表或普通表必须显式加入样本。
func checkDataTenantGrants(t *testing.T, d *testutil.DB, tables []string) {
	t.Helper()
	const inventory = `SELECT c.relname FROM pg_catalog.pg_class c
 JOIN pg_catalog.pg_attribute a ON c.oid=a.attrelid
 WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p') AND NOT c.relispartition
 AND a.attname='tenant_id' AND NOT a.attisdropped
 AND c.relname NOT IN ('data_tenant_usage','mq_outbox','data_task')`
	var actual []string
	require.NoError(t, d.Migrator.Conn(t.Context()).Raw(inventory).Scan(&actual).Error)
	require.ElementsMatch(t, tables, actual)
	logins := []string{d.Roles.App, d.Roles.Writer, d.Roles.Platform, d.Database.MigratorRole()}
	for i, pool := range []*db.DB{d.App, d.Writer, d.Platform, d.Migrator} {
		// 明确验证使用实际登录，且四个身份互不继承，即使某次迁移后恰好授予了相同列。
		const loginCheck = `SELECT current_user=session_user AND current_user=? AND rolcanlogin
 AND NOT rolsuper AND NOT rolbypassrls AND NOT EXISTS (
   SELECT 1 FROM pg_catalog.pg_roles r WHERE r.rolname IN ? AND r.rolname<>session_user
   AND pg_has_role(r.oid,'MEMBER'))
 FROM pg_catalog.pg_roles WHERE rolname=current_user`
		var authentic bool
		require.NoError(t, pool.Conn(t.Context()).Raw(loginCheck, logins[i], logins).Scan(&authentic).Error)
		require.True(t, authentic, logins[i])
	}
	checkDataTenantRole(t, d.App, d.Roles.App, tables, dataAPIGrants())
	checkDataTenantRole(t, d.Writer, d.Roles.Writer, tables, dataWriterGrants())
	checkDataTenantRole(t, d.Platform, d.Roles.Platform, tables, map[string]tenantGrant{
		"rollup_schedule": {Readable: scheduleColumns},
	})
}

// 星号表示整表授权，空字段表示该操作在任何列上都不允许。
type tenantGrant struct {
	Readable   string
	Insertable string
	Updatable  string
	Deletable  bool
}

// 单查有效权限，防止某列被意外撤权后，跨租户写入退化成单纯的权限不足。
func checkDataTenantRole(t *testing.T, pool *db.DB, login string, tables []string, want map[string]tenantGrant) {
	t.Helper()
	const permissions = `SELECT c.relname AS relation,
 CASE WHEN has_table_privilege(c.oid,'SELECT') THEN '*' ELSE
   coalesce(string_agg(a.attname,',') FILTER
    (WHERE has_column_privilege(c.oid,a.attnum,'SELECT')),'') END AS readable,
 CASE WHEN has_table_privilege(c.oid,'INSERT') THEN '*' ELSE
   coalesce(string_agg(a.attname,',') FILTER
    (WHERE has_column_privilege(c.oid,a.attnum,'INSERT')),'') END AS insertable,
 CASE WHEN has_table_privilege(c.oid,'UPDATE') THEN '*' ELSE
   coalesce(string_agg(a.attname,',') FILTER
    (WHERE has_column_privilege(c.oid,a.attnum,'UPDATE')),'') END AS updatable,
 has_table_privilege(c.oid,'DELETE') AS deletable,
 has_table_privilege(c.oid,'TRUNCATE, TRIGGER, MAINTAIN, DELETE WITH GRANT OPTION') OR
 bool_or(has_column_privilege(c.oid,a.attnum,
    'REFERENCES, SELECT WITH GRANT OPTION, INSERT WITH GRANT OPTION, UPDATE WITH GRANT OPTION')) AS extra
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON c.oid=a.attrelid
 WHERE c.relnamespace='public'::regnamespace AND c.relname IN ? AND a.attnum>0 AND NOT a.attisdropped
 GROUP BY c.oid,c.relname`
	var rows []struct {
		Relation   string
		Readable   string
		Insertable string
		Updatable  string
		Deletable  bool
		Extra      bool
	}
	require.NoError(t, pool.Conn(t.Context()).Raw(permissions, tables).Scan(&rows).Error)
	require.Len(t, rows, len(tables))
	for i := range rows {
		actual := &rows[i]
		expected := want[actual.Relation]
		table := login + "." + actual.Relation
		checkColumns := func(op, want, got string) {
			t.Helper()
			assert.ElementsMatch(t, strings.Split(want, ","), strings.Split(got, ","), table+" "+op)
		}
		checkColumns("SELECT", expected.Readable, actual.Readable)
		checkColumns("INSERT", expected.Insertable, actual.Insertable)
		checkColumns("UPDATE", expected.Updatable, actual.Updatable)
		assert.Equal(t, expected.Deletable, actual.Deletable, table+" DELETE")
		assert.False(t, actual.Extra, table)
	}
}

func dataAPIGrants() map[string]tenantGrant {
	crud := tenantGrant{Readable: "*", Insertable: "*", Updatable: "*", Deletable: true}
	keep := tenantGrant{Readable: "*", Insertable: "*", Updatable: "*"}
	return map[string]tenantGrant{
		"status_prefix":          keep,
		"data_coverage":          keep,
		"coverage_gap":           keep,
		"rule_aggregate_read":    crud,
		"rule_aggregate_batch":   crud,
		"data_request":           crud,
		"data_export_spec":       crud,
		"rollup_schedule":        crud,
		"rollup_occurrence":      crud,
		"rollup_policy":          crud,
		"rollup_window":          crud,
		"rollup_batch":           crud,
		"rollup_roster_page":     crud,
		"data_orphan_check":      crud,
		"data_prefix_checkpoint": crud,
		"data_dlq_replay_fence": {
			Readable: "id,tenant_id", Deletable: true,
			Insertable: "id,tenant_id,source_epoch,source_partition,source_seq,stream,target_seq",
		},
		"data_archive_guard":  {Readable: "*"},
		"data_model_boundary": {Readable: "tenant_id,product_id,property_path,effective_at"},
		"data_replay_witness": {
			Insertable: "id,tenant_id,source_epoch,stream,original_seq,target_seq,isolated_seq,mid,source_partition," +
				"uplink_seq,require_plan,wire_digest,envelope_digest,created_at,updated_at",
		},
		"data_retired_prefix": {},
	}
}

// 独立 writer 仅可访问调度、落库及巡检所需列，尤其不能改读截点、恢复存证或下载授权。
func dataWriterGrants() map[string]tenantGrant {
	const (
		prefix    = "cut_at,epoch,rank,effective_at,empty_prefix,source,coverage_revision,route_revision,status_revision"
		prefixRow = "id,tenant_id,device_id,product_id,source_epoch," + prefix
		evidence  = "source_from,model_from,loss_through,complete_from,revision,model_version,compatible_since," +
			"semantic_digest,value_type,unit,scale,frozen,checked_at,next_repair_seq"
		evidenceRow = "id,tenant_id,source,product_id,property_path,source_epoch," + evidence
		gap         = "sources,product_id,property_path,range_start,range_end,watermarks,cause,state,device_id"
		gapRow      = "id,tenant_id,incident_id," + gap
		repair      = "verified_at,recovery_id,repair_seq,repair_cursor,expanded_at,status_loss_revision"
		progress    = "state,attempts,confirmed_rows,next_attempt_at,lease_version,lease_until"
		inspection  = "platform_day,platform_findings,platform_table,platform_cursor,platform_started_at"
		updated     = ",updated_at,updated_by"
	)
	return map[string]tenantGrant{
		"status_prefix": {
			Readable: prefixRow + ",fold_cursor,status_gap_revision", Insertable: prefixRow,
			Updatable: prefix + ",fold_cursor" + updated,
		},
		"data_coverage": {Readable: evidenceRow, Insertable: evidenceRow, Updatable: evidence + updated},
		"coverage_gap": {
			Readable:   gapRow + "," + repair + ",created_at,updated_at",
			Insertable: gapRow, Updatable: gap + "," + repair + updated,
		},
		"rollup_window": {Readable: "id,tenant_id,product_id,granularity,window_start,paths,generation_id,state"},
		"rollup_batch": {
			Readable: "id,tenant_id,window_id,product_id,generation_id,page_no,device_ids,object_digest,object_size," +
				"expected_rows,closed_at," + progress,
			Updatable: progress + updated,
		},
		"data_orphan_check": {Readable: "tenant_id,plan_day," + inspection, Updatable: inspection + updated},
		"data_dlq_replay_fence": {
			Readable:  "id,tenant_id,source_epoch,source_partition,source_seq,stream,target_seq,created_at",
			Deletable: true,
		},
		"data_model_boundary": {Readable: "tenant_id,product_id,property_path,effective_at,model_version"},
	}
}
