//go:build integration

package server

import (
	"context"
	"io"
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
	"github.com/linxin2429/Starling/services/notify/conf"
)

// TestTenantIsolation 使用通知的生产迁移入口和独立应用、平台登录，检查租户表及挂载分区。
func TestTenantIsolation(t *testing.T) {
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	cfg := conf.DefaultConfig()
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Migrate.DSN, cfg.Migrate.Password = d.MigratorDSN, d.Password
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUp}, io.Discard))

	open := func(c db.Config, dsn string) *db.DB {
		t.Helper()
		c.DSN, c.Password, c.MaxConns = dsn, d.Password, 1
		pool, err := db.Open(ctx, c)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return pool
	}
	app := open(cfg.DB, d.AppDSN)
	platform := open(cfg.DBPlatform, d.PlatformDSN)
	now := clock.Real().Now().UTC().Truncate(time.Minute)
	const candidate = "tenant_id,id,shard,due_at,turn"
	ordinary := testutil.TenantIsolation{
		App: app, Platform: platform, Now: now,
		Tables:          notifyTenantRows(),
		PlatformColumns: map[string]string{"notify_due": candidate, "notify_dispatch_due": candidate},
	}
	// 隐私种子与巡检进度由应用登录在平台租户内维护，候选扫描登录不能读取两者。
	control := testutil.TenantIsolation{
		App: app, Platform: platform, Now: now, TenantID: audit.PlatformTenantID,
		Tables: map[string]testutil.TenantRow{
			"notify_privacy": {},
			"notify_check":   {"planned_date": "($now)::date"},
		},
	}
	t.Run("目录与实授权限", func(t *testing.T) {
		names := append(slices.Collect(maps.Keys(ordinary.Tables)), slices.Collect(maps.Keys(control.Tables))...)
		checkNotifyTableGrants(t, app, d.PlatformRole(), names, now)
	})
	testutil.CheckTenantIsolation(t, ordinary)
	testutil.CheckTenantIsolation(t, control)
	t.Run("平台扫描只在当前事务内生效", func(t *testing.T) {
		checkNotifyCandidateAccess(t, app, platform, now)
	})
	t.Run("普通租户不能创建平台种子", func(t *testing.T) {
		tenant := idgen.NewString()
		err := app.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
			return app.Conn(ctx).Exec(`INSERT INTO notify_privacy
				(id,tenant_id,revision,seed_cipher,verifier,key_version,created_at,updated_at,created_by,updated_by)
				VALUES (?,?,1,decode('ab','hex'),decode(repeat('ab',32),'hex'),1,?,?,'system:test','system:test')`,
				idgen.New(), tenant, now, now).Error
		})
		require.Equal(t, db.SQLStateCheckViolation, db.SQLState(err))
	})
}

// 两类候选的 turn 分别是计数器和时间。分别读取真实授权列，确认同一平台登录复用连接时没有遗留旁路。
func checkNotifyCandidateAccess(t *testing.T, app, platform *db.DB, now time.Time) {
	t.Helper()
	a, b := idgen.NewString(), idgen.NewString()
	err := app.InTx(db.WithTenant(t.Context(), a), func(ctx context.Context) error {
		return app.Conn(ctx).Exec(`WITH due AS (
			INSERT INTO notify_due (id,tenant_id,shard,due_at,turn,created_at,updated_at,created_by,updated_by)
			VALUES (?,?,1,?,1,?,?,'system:test','system:test')
			RETURNING tenant_id,shard,due_at,created_at,updated_at,created_by,updated_by
		)
		INSERT INTO notify_dispatch_due (id,tenant_id,shard,due_at,turn,created_at,updated_at,created_by,updated_by)
		SELECT ?,tenant_id,shard,due_at,due_at,created_at,updated_at,created_by,updated_by FROM due`,
			idgen.New(), a, now, now, now, idgen.New()).Error
	})
	require.NoError(t, err)

	const query = `SELECT pg_backend_pid(),
		(SELECT count(id) FROM notify_due WHERE tenant_id=? AND shard=1 AND due_at=? AND turn=1),
		(SELECT count(id) FROM notify_dispatch_due WHERE tenant_id=? AND shard=1 AND due_at=? AND turn=?)`
	var first int
	scan := func(ctx context.Context, want int) {
		t.Helper()
		var pid, due, dispatch int
		err := platform.InTx(ctx, func(ctx context.Context) error {
			return platform.Conn(ctx).Raw(query, a, now, a, now, now).Row().Scan(&pid, &due, &dispatch)
		}, db.ReadOnly())
		require.NoError(t, err)
		if first == 0 {
			first = pid
		}
		require.Equal(t, first, pid)
		require.Equal(t, want, due)
		require.Equal(t, want, dispatch)
	}
	scan(db.WithTenant(t.Context(), b), 0)
	scan(db.AsPlatform(t.Context()), 1)
	scan(db.WithTenant(t.Context(), b), 0)
}

// 数据满足原始约束，避免用非法夹具的约束错误代替 RLS 拒绝。
func notifyTenantRows() map[string]testutil.TenantRow {
	const (
		cipher = "decode(repeat('ab',32),'hex')"
		later  = "$now + interval '1 hour'"
		permit = "$now + interval '500 milliseconds'"
	)
	return map[string]testutil.TenantRow{
		"tenant_data_key":   {},
		"notify_control":    {},
		"notify_resource":   {"kind": "'channel'"},
		"notify_revision":   {"state": "'draft'", "definition_cipher": cipher},
		"channel_secret":    {},
		"notify_binding":    {"merge_seconds": "5"},
		"notify_selector":   {"kind": "'USER'"},
		"notify_grant":      {},
		"notify_preference": {"revision": "2"},
		"notify_verification": {
			"user_id": "$id", "address_kind": "'EMAIL'", "challenge_hmac": cipher, "expires_at": later,
		},
		"notify_denial":        {"address_cipher": cipher},
		"notify_denial_source": {},
		"channel_test":         {},
		"announcement":         {"end_at": later},
		"announcement_target":  {},
		"announcement_read":    {},
		"notify_request":       {"request_id": "gen_random_uuid()", "expires_at": later},

		"notification_intake":   {"state": "'pending'", "payload_cipher": cipher, "expires_at": later},
		"notification_identity": {},
		"notification": {
			"state": "'pending'", "expires_at": later, "accepted_count": "0", "delivered_count": "0",
			"failed_count": "0", "suppressed_count": "0", "unknown_count": "0", "retryable_count": "0",
			"ever_accepted_count": "0", "receipt_pending": "0",
		},
		"notify_target_key":     {},
		"notification_delivery": {"state": "'pending'"},
		"notify_batch":          {},
		"inbox_identity":        {},
		"inbox_message":         {"content_cipher": cipher},
		"notify_inbox_budget":   {},
		"notify_due":            {"due_at": "$now"},
		"notify_work":           {"kind": "'activate'", "blocked_by": "'IAM'", "probe_at": later},
		"notify_issue":          {},
		"notify_intake_repair":  {"request_id": "gen_random_uuid()", "external_denied": "true"},

		"notify_dispatch": {
			"protocol": "'SMTP'", "purpose": "'BUSINESS'", "state": "''", "expires_at": later,
			"sli_due_at": later, "body_cipher": cipher, "key_version": "1",
			"attempt_count": "0", "manual_count": "0", "query_count": "0",
		},
		"notify_dispatch_work": {"operation": "'SEND'", "state": "'PENDING'", "due_at": "$now", "deadline": later},
		"notify_dispatch_due":  {"due_at": "$now"},
		"notify_attempt_key":   {"operation": "'SEND'", "start_before": permit, "arm_request_id": "gen_random_uuid()"},
		"notify_attempt":       {"operation": "'SEND'", "state": "'SENDING'", "start_before": permit},
		"notify_receipt_key":   {},
		"notify_receipt":       {},
		"notify_budget":        {"window_end": later},
		"notify_slot":          {"dimension": "'SEND'", "expires_at": later},
		"notify_circuit":       {},
	}
}

// 从存在 tenant_id 的表出发，防止遗漏未启用 RLS 的新表。mq_outbox 按 PG-21 是基础设施表。
// 应用仅能经父表访问流水，所有已挂载的月份均应收回子表默认授权。
func checkNotifyTableGrants(t *testing.T, app *db.DB, platform string, names []string, now time.Time) {
	t.Helper()
	var grants []struct {
		Name, Parent                                           string
		Enforced, ReadInsert, Editable, Deletable, Truncatable bool
		AppDirect, PlatformDirect                              bool
	}
	err := app.InTx(db.WithTenant(t.Context(), idgen.NewString()), func(ctx context.Context) error {
		return app.Conn(ctx).Raw(`SELECT c.relname AS name, coalesce(p.relname,'') AS parent,
			c.relrowsecurity AND c.relforcerowsecurity AS enforced,
			has_table_privilege(c.oid,'SELECT') AND has_table_privilege(c.oid,'INSERT') AS read_insert,
			has_any_column_privilege(c.oid,'UPDATE') AS editable,
			has_table_privilege(c.oid,'DELETE') AS deletable,
			has_table_privilege(c.oid,'TRUNCATE') AS truncatable,
			has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
				OR has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER') AS app_direct,
			has_any_column_privilege(?,c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
				OR has_table_privilege(?,c.oid,'DELETE,TRUNCATE,TRIGGER') AS platform_direct
			FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
			LEFT JOIN pg_inherits i ON i.inhrelid=c.oid LEFT JOIN pg_class p ON p.oid=i.inhparent
			WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p')
			  AND a.attname='tenant_id' AND NOT a.attisdropped AND c.relname<>'mq_outbox'`,
			platform, platform).Scan(&grants).Error
	}, db.ReadOnly())
	require.NoError(t, err)

	partitioned := []string{"notification", "notification_delivery", "inbox_message", "notify_attempt", "notify_receipt"}
	parents := make([]string, 0, len(names))
	children := make(map[string][]string)
	for _, g := range grants {
		require.True(t, g.Enforced, g.Name)
		if g.Parent != "" {
			require.False(t, g.AppDirect, g.Name)
			require.False(t, g.PlatformDirect, g.Name)
			children[g.Parent] = append(children[g.Parent], g.Name)
			continue
		}
		parents = append(parents, g.Name)
		appendOnly := g.Name == "notify_receipt" || g.Name == "notify_intake_repair"
		require.True(t, g.ReadInsert, g.Name)
		require.Equal(t, !appendOnly, g.Editable, g.Name)
		require.Equal(t, !appendOnly && g.Name != "notify_privacy" && !slices.Contains(partitioned, g.Name),
			g.Deletable, g.Name)
		require.False(t, g.Truncatable, g.Name)
	}
	require.ElementsMatch(t, names, parents)
	require.ElementsMatch(t, partitioned, slices.Collect(maps.Keys(children)))
	for _, name := range partitioned {
		require.Len(t, children[name], db.DefaultPremakeMonths+1, name)
		require.Contains(t, children[name], db.PartitionName(name, now))
	}
}
