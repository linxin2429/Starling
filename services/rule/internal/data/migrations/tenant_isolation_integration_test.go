//go:build integration

package migrations_test

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// TestRuleTenantIsolation 逐表验证运行账号的可见范围和真实 DML，不能靠连接池换连接隔离上下文。
// 固定 UTC 月中时刻，使用生产分区维护逻辑，并直接验证样本实际落入的叶分区。
func TestRuleTenantIsolation(t *testing.T) {
	now := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)
	clk := clock.NewFake(now)
	pools, north, south := ruleTenantPools(t, clk)
	tenant, action := idgen.NewString(), idgen.NewString()
	rows := ruleTenantRows(action)
	checkRuleTenantTables(t, pools, rows)
	checkRuleRoles(t, pools, north)
	seedRuleSinkRoute(t, pools.App, tenant, action, now)

	cfg := testutil.TenantIsolation{
		App: pools.App, Owner: pools.Migrate, Platform: pools.Platform, Additional: []*db.DB{north},
		Now: now, TenantID: tenant, Tables: rows, Defaults: testutil.TenantRow{"group_name": "'north'"},
		Existing: []string{"rule_sink_route", "rule_sink_dispatch"},
		PlatformColumns: map[string]string{
			"rule_catalog": "tenant_id",
			"rule_task":    "tenant_id,id,state,end_time,progress_time",
		},
	}
	testutil.CheckTenantIsolation(t, cfg)
	// 消费者进度只允许写入固定保留租户。仍使用应用角色，不能以平台会话替代。
	cfg.TenantID, cfg.Existing = audit.PlatformTenantID, nil
	cfg.Tables = map[string]testutil.TenantRow{"rule_source_progress": {}}
	testutil.CheckTenantIsolation(t, cfg)
	checkOtherSinkGroup(t, south, tenant)
	checkRuleSinkInbox(t, north, south, tenant, action)
}

func checkRuleTenantTables(t *testing.T, pools *testkit.DB, rows map[string]testutil.TenantRow) {
	t.Helper()
	// 基础设施 mq_outbox 的 tenant_id 可空，mq_inbox 使用 consumer、mid 标识，均独立于业务租户表。
	var actual []string
	require.NoError(t, pools.Migrate.Conn(t.Context()).Raw(`
 SELECT c.relname FROM pg_catalog.pg_class c
 WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p') AND NOT c.relispartition
 AND (starts_with(c.relname, 'rule_') OR c.relname='tenant_data_key')
 ORDER BY c.relname`).Scan(&actual).Error)
	expected := append(slices.Collect(maps.Keys(rows)), "rule_source_progress")
	require.ElementsMatch(t, expected, actual, "规则迁移新增表时须补齐逐表隔离样本")

	// 未来分区中还没有样本，必须同时核实已挂载、强制 RLS 和登录账号均无直连读写权限。
	var partitioned []string
	require.NoError(t, pools.Migrate.Conn(t.Context()).Raw(`
 SELECT p.relname FROM pg_catalog.pg_inherits i
 JOIN pg_catalog.pg_class p ON p.oid=i.inhparent
 JOIN pg_catalog.pg_class c ON c.oid=i.inhrelid
 WHERE p.relnamespace='public'::regnamespace AND p.relkind='p'
 GROUP BY p.relname HAVING count(*)>=4 AND bool_and(c.relrowsecurity AND c.relforcerowsecurity)`).
		Scan(&partitioned).Error)
	require.ElementsMatch(t, []string{
		"rule_execution_log", "rule_diagnostic_event", "rule_delivery_closure", "rule_delivery_attempt", "rule_sub_gap",
	}, partitioned)
}

// ruleTenantRows 仅提供固定约束所需的差异值。各表仍按原始迁移、列类型和 CHECK 插入。
func ruleTenantRows(action string) map[string]testutil.TenantRow {
	const digest = "repeat('ab',32)"
	return map[string]testutil.TenantRow{
		"rule_task":       {"kind": "'rule_publish'", "state": "'queued'"},
		"tenant_data_key": {},

		"rule_catalog":          {},
		"rule_replica":          {},
		"rule_definition":       {"kind": "'SCENE'"},
		"rule_script":           {"source_sha256": digest},
		"rule_binding":          {},
		"rule_version":          {},
		"rule_binding_revision": {},
		"rule_override":         {},
		"rule_grant":            {},
		"rule_reference":        {},
		"rule_release":          {"operation": "'ENABLE'", "state": "'PREPARING'"},
		"rule_release_item":     {},
		"rule_scope":            {"scope_kind": "'DEVICE'"},
		"rule_stage":            {},
		"rule_signal_head":      {},
		"rule_signal_fence":     {},
		"rule_request":          {},
		"rule_webhook_input":    {},
		"rule_diagnostic":       {},
		"rule_diagnostic_event": {},

		"rule_input":            {},
		"rule_state_head":       {},
		"rule_state":            {},
		"rule_device_gap":       {},
		"rule_guard":            {},
		"rule_path":             {},
		"rule_execution":        {},
		"rule_branch":           {},
		"rule_action":           {},
		"rule_action_scope":     {},
		"rule_execution_log":    {},
		"rule_wait":             {"action_id": "$id"},
		"rule_timer_intent":     {},
		"rule_cron":             {},
		"rule_cron_spec":        {},
		"rule_cron_hint":        {},
		"rule_occurrence":       {},
		"rule_aggregate_read":   {},
		"rule_aggregate_batch":  {},
		"rule_aggregate_result": {"window_end": "$now + interval '1 minute'"},
		"rule_quota":            {},
		"rule_inspection":       {},

		"rule_command_fact":     {},
		"rule_command_terminal": {},
		"rule_feedback":         {},
		"rule_signal_cursor":    {},
		"rule_alarm_signal":     {},
		"rule_alarm_progress":   {},
		"rule_alarm_change":     {},
		"rule_notification":     {},
		"rule_archive_pending":  {"wire_digest": digest, "status": "'MATCH'"},
		"rule_archive_gap":      {"wire_digest": digest},
		"rule_replay":           {"wire_digest": digest, "original_mid": "'" + action + "'::uuid"},

		"rule_sink_route":       {},
		"rule_sink":             {},
		"rule_sink_version":     {},
		"rule_sink_credential":  {},
		"rule_sink_request":     {},
		"rule_sink_test":        {},
		"rule_sink_budget":      {},
		"rule_sink_runtime":     {},
		"rule_sink_dispatch":    {"action_id": "'" + action + "'::uuid"},
		"rule_delivery":         {},
		"rule_delivery_attempt": {},
		"rule_delivery_closure": {},

		"rule_subscription":       {"retention_us": "3600000000"},
		"rule_sub_head":           {},
		"rule_subscription_group": {"start_mode": "'EARLIEST'", "lease_us": "30000000"},
		"rule_group_member":       {},
		"rule_group_cursor":       {},
		"rule_sub_budget":         {},
		"rule_sub_lease":          {},
		"rule_sub_gap":            {"cause": "'AGE'", "last_committed": "0"},
		"rule_sub_ticket":         {"expire_at": "$now + interval '30 seconds'"},
		"rule_sub_request":        {},
		"rule_sub_slot":           {"kind": "'pull'"},
		"rule_sub_dispatch":       {"state": "'WAITING'"},
		"rule_sub_entry":          {"state": "'INDEXING'"},
	}
}
