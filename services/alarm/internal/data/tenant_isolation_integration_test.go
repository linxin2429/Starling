//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

// TestTenantIsolation 覆盖 SQL 迁移的业务表和 Go 迁移的导出任务、租户数据密钥。
func TestTenantIsolation(t *testing.T) {
	pg, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })

	now := time.Date(2026, time.December, 20, 12, 0, 0, 0, time.UTC)
	pools := testutil.NewDB(t, pg, clock.NewFake(now))
	rows := alarmTenantRows()
	t.Run("logins", func(t *testing.T) {
		checkAlarmLogins(t, pools)
	})
	t.Run("app_grants", func(t *testing.T) {
		checkAlarmAppGrants(t, pools, rows, now)
	})
	pkgtest.CheckTenantIsolation(t, pkgtest.TenantIsolation{
		App: pools.App, Platform: pools.Platform, Now: now, Tables: rows,
		PlatformColumns: map[string]string{
			"alarm_work":          "tenant_id,kind,due_at,lease_until,created_at",
			"alarm_usage":         "tenant_id",
			"alarm_template":      "tenant_id",
			"alarm_on_call_group": "tenant_id",
			"alarm_request":       "tenant_id",
			"alarm_task":          "tenant_id,id,state,end_time,progress_time",
		},
	})
	// 当月由上面的 alarm_record 覆盖。跨年预建的三个月也分别从父表路由，再直连子表核验。
	for month := 1; month <= 3; month++ {
		at := now.AddDate(0, month, 0)
		t.Run(db.PartitionName("alarm_record", at), func(t *testing.T) {
			pkgtest.CheckTenantIsolation(t, pkgtest.TenantIsolation{
				App: pools.App, Platform: pools.Platform, Now: at,
				Tables: map[string]pkgtest.TenantRow{"alarm_record": rows["alarm_record"]},
			})
		})
	}
	t.Run("partition_maintenance", func(t *testing.T) {
		checkAlarmPartitionPolicy(t, pools, now)
	})
}

func alarmTenantRows() map[string]pkgtest.TenantRow {
	return map[string]pkgtest.TenantRow{
		"alarm_template":          {"display_name": "'温度模板'", "status": "'ACTIVE'"},
		"alarm_template_revision": {"previous_revision": "0", "status": "'ACTIVE'"},
		"alarm_policy":            {"display_name": "'高温告警'", "status": "'ACTIVE'"},
		"alarm_policy_revision":   {"previous_revision": "0", "status": "'ACTIVE'"},
		"alarm_on_call_group":     {"display_name": "'值班组'", "status": "'ACTIVE'"},
		"alarm_schedule":          {"previous_revision": "0", "status": "'ACTIVE'"},
		"alarm_silence": {
			"display_name": "'维护窗口'", "status": "'ACTIVE'", "start_at": "$now", "end_at": "$now + interval '1 hour'",
		},
		"alarm_override":        {},
		"alarm_definition_part": {"part_no": "0"},
		"alarm_silence_target":  {},
		"alarm_inhibition":      {},
		"alarm_key":             {"object_key": "'platform'"},
		"alarm_cursor":          {},
		"alarm_signal_fence":    {"next_revision": "2"},
		"alarm_signal":          {"outcome": "1"},
		"alarm_instance": {
			"platform": "true", "state": "1", "level": "2", "clear_mode": "'AUTO'", "opening_disposition": "'ALLOWED'",
		},
		"alarm_occurrence": {},
		"alarm_record": {
			"platform": "true", "change": "'RAISED'", "note_cipher": "decode(repeat('ab',32),'hex')", "key_version": "1",
		},
		"alarm_change_counter":  {},
		"alarm_instance_change": {},
		"alarm_candidate":       {"disposition": "'ALLOWED'"},
		"alarm_bucket":          {"window_start": "$now", "due_at": "$now + interval '1 minute'"},
		"alarm_timer":           {"kind": "'escalation'", "state": "'REGISTERED'", "fire_at": "$now + interval '1 minute'"},
		"alarm_notification":    {"expires_at": "$now + interval '1 hour'"},
		"alarm_request":         {"method": "'CreateAlarmPolicy'", "expires_at": "$now + interval '1 day'"},
		"alarm_usage":           {"kind": "'policy'"},
		"alarm_work":            {"kind": "'dispatch'", "due_at": "$now", "lease_until": "$now + interval '1 minute'"},
		"alarm_inspection":      {"run_day": "20261220", "reason": "'PENDING'"},
		"alarm_replay":          {"state": "'PENDING'", "next_attempt_at": "$now"},
		"alarm_export_spec":     {},
		"alarm_export_row":      {"record_id": "$id", "record_created_at": "$now"},
		"alarm_task":            {"kind": "'export'", "state": "'queued'"},
		"tenant_data_key":       {},
	}
}

// 三个账号均需独立登录，应用和平台账号不能维护表或向其他账号转授权。
func checkAlarmLogins(t *testing.T, pools *testutil.DB) {
	t.Helper()
	logins := []string{pools.Roles.App, pools.Roles.Platform, pools.Database.MigratorRole()}
	for i, pool := range []*db.DB{pools.App, pools.Platform, pools.Migrator} {
		conn := pool.Conn(t.Context())
		var ok bool
		err := conn.Raw(`SELECT current_user = session_user AND current_user = ? AND rolcanlogin
			AND NOT rolsuper AND NOT rolbypassrls AND NOT EXISTS (
				SELECT 1 FROM pg_roles r WHERE r.rolname IN ? AND r.rolname <> current_user
				AND pg_has_role(r.oid,'MEMBER'))
			FROM pg_roles WHERE rolname = current_user`, logins[i], logins).Row().Scan(&ok)
		require.NoError(t, err)
		require.True(t, ok, logins[i])
		if pool == pools.Migrator {
			continue
		}
		var extra []string
		require.NoError(t, conn.Raw(`SELECT relname FROM pg_class
			WHERE relnamespace='public'::regnamespace AND relkind IN ('r','p') AND (
				has_table_privilege(oid,'TRUNCATE, TRIGGER, MAINTAIN, DELETE WITH GRANT OPTION')
				OR has_any_column_privilege(oid,'REFERENCES, SELECT WITH GRANT OPTION,
					INSERT WITH GRANT OPTION, UPDATE WITH GRANT OPTION'))`).Scan(&extra).Error)
		require.Empty(t, extra, logins[i])
	}
}

// 固定应用最小权限，防止权限回归后按实授权限挑选的隔离用例漏检。月分区必须和父表一样只追加。
func checkAlarmAppGrants(t *testing.T, pools *testutil.DB, rows map[string]pkgtest.TenantRow, now time.Time) {
	t.Helper()
	type grant struct {
		TableName   string
		IsPartition bool
		CanSelect   bool
		CanInsert   bool
		CanUpdate   bool
		AnyUpdate   bool
		CanDelete   bool
	}
	var got []grant
	err := pools.App.InTx(db.WithTenant(t.Context(), idgen.NewString()), func(ctx context.Context) error {
		return pools.App.Conn(ctx).Raw(`SELECT c.relname AS table_name, c.relispartition AS is_partition,
			has_table_privilege(c.oid, 'SELECT') AS can_select, has_table_privilege(c.oid, 'INSERT') AS can_insert,
			has_table_privilege(c.oid, 'UPDATE') AS can_update, has_any_column_privilege(c.oid, 'UPDATE') AS any_update,
			has_table_privilege(c.oid, 'DELETE') AS can_delete
			FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid
			WHERE n.nspname = 'public' AND c.relkind IN ('r','p')
			AND c.relname NOT IN ('goose_db_version','mq_outbox','mq_inbox')`).Scan(&got).Error
	}, db.ReadOnly())
	require.NoError(t, err)
	want := make([]grant, 0, len(rows)+4)
	for name := range rows {
		g := grant{TableName: name, CanSelect: true, CanInsert: true, CanUpdate: true, AnyUpdate: true, CanDelete: true}
		switch name {
		case "alarm_record":
			g.CanUpdate, g.AnyUpdate, g.CanDelete = false, false, false
		case "alarm_template", "alarm_policy", "alarm_on_call_group", "alarm_silence":
			g.CanDelete = false
		}
		want = append(want, g)
	}
	for month := range 4 {
		name := db.PartitionName("alarm_record", now.AddDate(0, month, 0))
		want = append(want, grant{TableName: name, IsPartition: true, CanSelect: true, CanInsert: true})
	}
	require.ElementsMatch(t, want, got)
}

// 分区清理前仅迁移账号可跨租户检查冻结导出明细，且必须显式开启事务级检查开关。
func checkAlarmPartitionPolicy(t *testing.T, pools *testutil.DB, now time.Time) {
	t.Helper()
	tenantA, tenantB, id := idgen.NewString(), idgen.NewString(), idgen.NewString()
	err := pools.App.InTx(db.WithTenant(t.Context(), tenantA), func(ctx context.Context) error {
		return pools.App.Conn(ctx).Exec(`INSERT INTO alarm_export_row
			(id,tenant_id,task_id,part_no,row_no,record_id,record_created_at,body,digest,created_at,updated_at,created_by,updated_by)
			VALUES (?,?,?,1,1,?,?,?,?,?,?,'system:test','system:test')`,
			id, tenantA, idgen.NewString(), idgen.NewString(), now, []byte("row"), make([]byte, 32), now, now).Error
	})
	require.NoError(t, err)
	check := func(pool *db.DB, tenant string, enabled bool, want int) {
		t.Helper()
		var got int
		err := pool.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
			if enabled {
				if err := pool.Conn(ctx).Exec("SELECT set_config('app.partition_check','on',true)").Error; err != nil {
					return err
				}
			}
			return pool.Conn(ctx).Raw("SELECT count(id) FROM alarm_export_row WHERE id = ?", id).Row().Scan(&got)
		}, db.ReadOnly())
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	check(pools.App, tenantA, false, 1)
	check(pools.App, tenantB, true, 0)
	check(pools.Migrator, audit.PlatformTenantID, true, 1)
	check(pools.Migrator, audit.PlatformTenantID, false, 0)
}
