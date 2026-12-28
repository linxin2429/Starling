//go:build integration

package migrations_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// 出站组策略依据 session_user，两个组必须各用独立的真实登录账号，不能用 SET ROLE 模拟。
func ruleTenantPools(t *testing.T, clk clock.Clock) (*testkit.DB, *db.DB, *db.DB) {
	t.Helper()
	ctx := t.Context()
	pg, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	defer func() { require.NoError(t, admin.Close(ctx)) }()
	_, err = admin.Exec(ctx, "CREATE ROLE rule_sink_app NOLOGIN NOBYPASSRLS")
	require.NoError(t, err)
	open := func(role string) *db.DB {
		// 只有本容器生成的随机口令，值为十六进制字符串。
		_, err := admin.Exec(ctx, "CREATE ROLE "+pgx.Identifier{role}.Sanitize()+
			" LOGIN NOBYPASSRLS IN ROLE rule_sink_app PASSWORD '"+d.Password+"'")
		require.NoError(t, err)
		cfg := db.DefaultConfig("rule-sink")
		cfg.DSN, cfg.Password = strings.Replace(d.AppDSN, d.AppRole(), role, 1), d.Password
		pool, err := db.Open(ctx, cfg, db.WithClock(clk))
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		var login string
		require.NoError(t, pool.Conn(ctx).Raw("SELECT session_user").Row().Scan(&login))
		require.Equal(t, role, login)
		return pool
	}
	north, south := open("rule_sink_north"), open("rule_sink_south")
	return testkit.NewDB(t, d, "rule_sink_app", clk), north, south
}

// 出站工作表的受限策略依赖同组路由，补偿摘要还依赖原动作指针。提前经 eval 账号写入，
// 保证单独运行任何一个表的子测试时，同租户正例都不依赖其他子测试的执行顺序。
func seedRuleSinkRoute(t *testing.T, app *db.DB, tenant, action string, now time.Time) {
	t.Helper()
	err := app.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
		tx := app.Conn(ctx)
		if err := tx.Exec(`INSERT INTO rule_sink_route
 (id,tenant_id,group_name,route_revision,slots,used_slots,probe_bucket,probe_count,
  created_at,updated_at,created_by,updated_by)
 VALUES (?,?,'north',1,1,1,?,0,?,?,'system:test','system:test')`,
			idgen.NewString(), tenant, now, now, now).Error; err != nil {
			return err
		}
		return tx.Exec(`INSERT INTO rule_sink_dispatch
 (id,tenant_id,group_name,route_revision,policy_revision,target_id,target_revision,send_epoch,action_id,
  trace_parent,grant_id,sequence_no,write_ns,is_queryable,is_deduplicated,signature_version,
  wire,wire_digest,key_version,payload_digest,payload_size,reserved_bytes,event_time,deadline,state,
  reason,publish_seq,stream_created_ns,replay_count,has_uncertain,lease_generation,next_attempt_at,
  transport_revision,applied_revision,created_at,updated_at,created_by,updated_by)
 VALUES (?,?,'north',1,1,?,1,1,?,'',?,1,?,false,false,1,'x',sha256('x'::bytea),1,sha256('x'::bytea),
  1,1,?,?,'WAITING','',1,?,1,false,1,?,1,1,?,?,'system:test','system:test')`,
			idgen.NewString(), tenant, idgen.NewString(), action, idgen.NewString(),
			now.UnixNano(), now, now.Add(time.Hour), now.UnixNano(), now, now, now).Error
	})
	require.NoError(t, err)
}

// 检查同一真实租户换成另一登录组后无法读写已登记组的工作表。
func checkOtherSinkGroup(t *testing.T, south *db.DB, tenant string) {
	t.Helper()
	ctx := db.WithTenant(t.Context(), tenant)
	for table := range ruleSinkPrivileges() {
		err := south.InTx(ctx, func(ctx context.Context) error {
			var visible int64
			err := south.Conn(ctx).Raw("SELECT count(*) FROM " + pgx.Identifier{table}.Sanitize()).Row().Scan(&visible)
			require.Zero(t, visible, "另一组可见 %s", table)
			return err
		})
		require.NoError(t, err, table)
	}
	err := south.InTx(ctx, func(ctx context.Context) error {
		q := south.Conn(ctx).Exec("UPDATE rule_delivery SET state='SENDING'")
		require.Zero(t, q.RowsAffected)
		return q.Error
	})
	require.NoError(t, err)
}

// 共享 inbox 无 tenant_id。出站身份只能使用本租户、本组真实派发意图对应的消费标记。
func checkRuleSinkInbox(t *testing.T, north, south *db.DB, tenant, action string) {
	t.Helper()
	const insert = "INSERT INTO mq_inbox (consumer,mid) VALUES ('rule-sink-north',?)"
	write := func(pool *db.DB, id, mid string) error {
		return pool.InTx(db.WithTenant(t.Context(), id), func(ctx context.Context) error {
			return pool.Conn(ctx).Exec(insert, mid).Error
		})
	}
	other := idgen.NewString()
	require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(write(north, other, action)))
	require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(write(south, tenant, action)))
	require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(write(north, tenant, idgen.NewString())))
	require.NoError(t, write(north, tenant, action))
	for _, tc := range []struct {
		pool *db.DB
		id   string
		want int
	}{{north, tenant, 1}, {north, other, 0}, {south, tenant, 0}, {north, tenant, 1}} {
		var visible int
		err := tc.pool.InTx(db.WithTenant(t.Context(), tc.id), func(ctx context.Context) error {
			return tc.pool.Conn(ctx).Raw("SELECT count(mid) FROM mq_inbox").Row().Scan(&visible)
		})
		require.NoError(t, err)
		require.Equal(t, tc.want, visible)
	}
	err := north.Conn(t.Context()).Exec("SELECT mid FROM mq_inbox").Error
	require.Contains(t, []string{"22P02", "42704"}, db.SQLState(err))
}

// 预期列由出站角色的工作职责单独列出，避免验收值和生产迁移共用同一份授权定义。
type ruleColumnGrant struct{ read, insert, update string }

func ruleSinkPrivileges() map[string]ruleColumnGrant {
	return map[string]ruleColumnGrant{
		"rule_sink_route": {read: "tenant_id group_name route_revision"},
		"rule_sink_dispatch": {
			read: `id tenant_id group_name route_revision policy_revision target_id target_revision send_epoch
 action_id sequence_no wire_digest event_time deadline state publish_seq published_at handoff_at
 is_queryable is_deduplicated released_at replay_count transport_revision created_at`,
		},
		"rule_sink_budget": {read: "*", update: "available_at updated_at updated_by"},
		"rule_sink_runtime": {
			read: "*", update: "circuit failures trips probe_at probe_until probe_id recovered_at polled_at updated_at updated_by",
		},
		"rule_sink_test": {
			read: `id tenant_id group_name target_id target_revision policy_revision route_revision state
 deadline lease_generation lease_until attempt_id request_id authorized_at permit_until started_at created_at updated_at`,
			update: `state lease_generation lease_until attempt_id request_id started_at phases reason updated_at updated_by`,
		},
		"rule_delivery": {
			read: "*", insert: "*",
			update: `state reason result_revision write_count query_count delay_count has_unresolved first_write_at
 last_write_at next_attempt_at retry_not_before lease_generation lease_until attempt_id request_id attempt_at purpose
 work_deadline updated_at updated_by`,
		},
		"rule_delivery_attempt": {
			read: "*",
			insert: `id tenant_id group_name target_id action_id delivery_id lease_generation purpose request_id
 outcome reason created_at updated_at created_by updated_by`,
			update: `late_at late_outcome late_digest started_at finished_at outcome reason evidence_digest updated_at updated_by`,
		},
		"rule_replay": {read: "tenant_id original_mid replay_no wire_digest policy_revision status subject"},
	}
}

func checkRuleRoles(t *testing.T, pools *testkit.DB, north *db.DB) {
	t.Helper()
	sink := ruleSinkPrivileges()
	sink["mq_inbox"] = ruleColumnGrant{read: "consumer mid", insert: "consumer mid"}
	for _, pool := range []*db.DB{pools.App, pools.Platform, north} {
		var columns []struct {
			Relation, ColumnName                                         string
			Child, CanRead, CanInsert, CanUpdate, CanDelete, CanTruncate bool
		}
		err := pool.Conn(t.Context()).Raw(`
 SELECT c.relname AS relation,a.attname AS column_name,c.relispartition AS child,
 has_column_privilege(c.oid,a.attnum,'SELECT') AS can_read,
 has_column_privilege(c.oid,a.attnum,'INSERT') AS can_insert,
 has_column_privilege(c.oid,a.attnum,'UPDATE') AS can_update,
 has_table_privilege(c.oid,'DELETE') AS can_delete,has_table_privilege(c.oid,'TRUNCATE') AS can_truncate
 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON a.attrelid=c.oid
 WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p')
 AND (starts_with(c.relname,'rule_') OR c.relname IN ('tenant_data_key','mq_inbox','mq_outbox'))
 AND a.attnum>0 AND NOT a.attisdropped ORDER BY c.relname,a.attnum`).Scan(&columns).Error
		require.NoError(t, err)
		require.NotEmpty(t, columns)
		for _, c := range columns {
			want := sink[c.Relation]
			canDelete := false
			if pool == pools.App && !c.Child {
				want = ruleColumnGrant{"*", "*", "*"}
				canDelete = c.Relation != "rule_definition" && c.Relation != "rule_binding"
			}
			if pool == pools.Platform {
				// 平台在业务父表的实授列由共享助手单独校验。此处补查全部子分区和共享基础设施表。
				if !c.Child && !strings.HasPrefix(c.Relation, "mq_") {
					continue
				}
				want = ruleColumnGrant{}
			}
			allowed := func(list string) bool {
				return list == "*" || slices.Contains(strings.Fields(list), c.ColumnName)
			}
			expect := [5]bool{allowed(want.read), allowed(want.insert), allowed(want.update), canDelete, false}
			actual := [5]bool{c.CanRead, c.CanInsert, c.CanUpdate, c.CanDelete, c.CanTruncate}
			require.Equal(t, expect, actual, "应用角色=%t 平台角色=%t %s.%s 的读、增、改、删、清空权限",
				pool == pools.App, pool == pools.Platform, c.Relation, c.ColumnName)
		}
	}
}
