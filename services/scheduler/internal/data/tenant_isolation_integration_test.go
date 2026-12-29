//go:build integration

package data

import (
	"context"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// TestTenantIsolation 对周期计划和一次性回执表分别验证真实登录角色与行级隔离。
func TestTenantIsolation(t *testing.T) {
	d := newCronFixture(t)
	now := d.clk.Now().UTC().Truncate(time.Minute)
	const trace = "'00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'"
	suite := testutil.TenantIsolation{
		App: d.app, Platform: d.platform, Now: now,
		Defaults: testutil.TenantRow{
			"owner": "'rule'", "created_at": "$now", "updated_at": "$now",
			"tzdb_version": "'UTC'", "scheduled_at": "$now - interval '1 minute'",
		},
		Tables: map[string]testutil.TenantRow{
			"timer_receipt": {
				"intent_id": "$id", "outcome": "'created'", "current_version": "1",
				"fire_id": "$id", "expires_at": "$now + interval '25 hours'",
			},
			"cron_schedule": {
				"origin": "'business'", "timer_key": "($id)::text", "state": "'active'",
				"start_at": "$now - interval '1 minute'", "expression": "'* * * * *'",
				"time_zone": "'UTC'", "misfire_policy": "'latest'", "payload": "decode('abcd','hex')", "trace_parent": trace,
			},
			"cron_cursor": {
				"last_seq": "2", "settled_seq": "1", "pending_seq": "2", "pending_revision": "1",
				"pending_id": "$id", "pending_tzdb_version": "'UTC'", "pending_offset_seconds": "0",
				"pending_fire_at": "$now", "pending_scheduled_at": "$now - interval '1 minute'",
				"pending_decided_at": "$now", "pending_payload": "decode('abcd','hex')", "pending_trace_parent": trace,
				"retry_at": "$now", "wake_at": "$now", "next_at": "$now + interval '1 minute'",
			},
			"cron_occurrence": {
				"kind": "'published'", "fire_at": "$now", "published_at": "$now", "utc_offset_seconds": "0",
			},
			"cron_capacity": {},
			"cron_request": {
				"method": "'UpsertCron'", "request_id": "gen_random_uuid()", "expires_at": "$now + interval '1 day'",
			},
		},
		PlatformColumns: map[string]string{
			"timer_receipt":   "id,tenant_id,shard,expires_at",
			"cron_schedule":   "id,tenant_id,shard,blocked_at",
			"cron_cursor":     "id,tenant_id,schedule_id,shard,wake_at,next_at,pending_decided_at",
			"cron_occurrence": "id,tenant_id,schedule_id,shard,created_at",
			"cron_capacity":   "id,tenant_id",
			"cron_request":    "id,tenant_id,shard,expires_at",
		},
	}
	// 巡检进度只允许固定平台租户，由普通应用登录在该租户内写。平台扫描登录无权读写。
	progress := testutil.TenantIsolation{
		App: d.app, Platform: d.platform, Now: now, TenantID: audit.PlatformTenantID,
		Tables: map[string]testutil.TenantRow{"cron_inspection_progress": {}},
	}
	want := slices.AppendSeq(slices.Collect(maps.Keys(suite.Tables)), maps.Keys(progress.Tables))
	checkCronIsolationGrants(t, d, want)
	testutil.CheckTenantIsolation(t, suite)
	testutil.CheckTenantIsolation(t, progress)
	// 父表样本已验证命中的本月子分区。另向每个预建月直接写合法样本，逐一验证独立策略与权限。
	for i := 1; i <= db.DefaultPremakeMonths; i++ {
		month := now.AddDate(0, i, 0)
		name := "cron_occurrence_p" + month.Format("200601")
		testutil.CheckTenantIsolation(t, testutil.TenantIsolation{
			App: d.app, Platform: d.platform, Now: month, Defaults: suite.Defaults,
			Tables: map[string]testutil.TenantRow{name: suite.Tables["cron_occurrence"]},
		})
	}

	tenant := idgen.NewString()
	err := d.app.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
		return d.app.Conn(ctx).Exec(`INSERT INTO cron_inspection_progress
			(id,tenant_id,shard,lease_revision,checked_until,orphan_count,created_by,updated_by)
			VALUES (?,?,1,1,?,0,'system:test','system:test')`, idgen.New(), tenant, now).Error
	})
	require.Equal(t, db.SQLStateCheckViolation, db.SQLState(err), "普通租户即使写入自己的行也不能登记平台巡检")
}

// 独立从目录枚举除 P2 定时器与收发件箱以外的租户表，漏写夹具或新增分区权限漂移均须失败。
func checkCronIsolationGrants(t *testing.T, d *cronFixture, want []string) {
	t.Helper()
	var grants []struct {
		Name                              string
		Child, ReadInsert, AllUpdate      bool
		AnyUpdate, Deletable, Truncatable bool
	}
	err := d.app.InTx(db.WithTenant(t.Context(), idgen.NewString()), func(ctx context.Context) error {
		return d.app.Conn(ctx).Raw(`SELECT c.relname AS name, c.relispartition AS child,
			has_table_privilege(c.oid,'SELECT') AND has_table_privilege(c.oid,'INSERT') AS read_insert,
			has_table_privilege(c.oid,'UPDATE') AS all_update,
			has_any_column_privilege(c.oid,'UPDATE') AS any_update,
			has_table_privilege(c.oid,'DELETE') AS deletable,
			has_table_privilege(c.oid,'TRUNCATE') AS truncatable
			FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
			WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p')
			  AND a.attname='tenant_id' AND NOT a.attisdropped
			  AND c.relname NOT IN ('timer','mq_inbox','mq_outbox')`).Scan(&grants).Error
	})
	require.NoError(t, err)
	got := make([]string, 0, len(grants))
	for _, g := range grants {
		got = append(got, g.Name)
		require.Equal(t, strings.HasPrefix(g.Name, "cron_occurrence_p"), g.Child, g.Name)
		require.True(t, g.ReadInsert, g.Name)
		require.Equal(t, g.Name != "cron_occurrence" && !g.Child && g.Name != "timer_receipt", g.AllUpdate, g.Name)
		require.Equal(t, g.AllUpdate || g.Name == "timer_receipt", g.AnyUpdate, g.Name)
		require.Equal(t, g.Name == "cron_request" || g.Name == "timer_receipt", g.Deletable, g.Name)
		require.False(t, g.Truncatable, g.Name)
	}
	for i := range db.DefaultPremakeMonths + 1 {
		want = append(want, "cron_occurrence_p"+d.clk.Now().UTC().AddDate(0, i, 0).Format("200601"))
	}
	require.ElementsMatch(t, want, got)
}
