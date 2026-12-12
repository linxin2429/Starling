//go:build integration

package data_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

// 本文件在「单租户 100 万设备」数据集上输出第 8.6 节典型查询的 EXPLAIN (ANALYZE, BUFFERS)（PG-37），并比较 Q8 的两种 GIN
// 形式。数据集较大（另有 500 个租户各 2000 台设备，使单列 GIN 的结果跨租户），默认跳过，IOT_DEVICE_EXPLAIN=1 时运行；
// 输出记入改动记录 0064。

const (
	explainDevices      = 1000000
	explainOtherTenants = 500
	explainPerTenant    = 2000
)

var (
	explainTenant = uuid.MustParse("10000000-0000-7000-8000-000000000001")
	explainSmall  = uuid.MustParse("20000000-0000-7000-8000-000000000007")
)

// explainSeed 以超级用户写入数据集：大租户 100 万设备（20 个产品、500 个部门、一半带标签、10% 在线、20% 离线、30% 激活、
// 2% 禁用、一个 1 万成员的静态分组与两个 50 台的小静态分组、1000 台属于同一创建者），以及 500 个小租户各 2000 台设备（标签分布相同）。
func explainSeed(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	ctx := t.Context()
	stmts := []string{
		`INSERT INTO device (id, tenant_id, product_id, product_key, name, display_name, enabled, activate_time, tags,
org_id, secret_cipher, key_version, created_at, updated_at, created_by, updated_by)
SELECT ('30000000-0000-7000-8000-' || lpad(g::text, 12, '0'))::uuid, $1,
  ('40000000-0000-7000-8000-' || lpad((g % 20)::text, 12, '0'))::uuid, 'pk' || lpad((g % 20)::text, 9, '0'),
  'dev-' || lpad(g::text, 7, '0'), 'name-' || g, g % 50 <> 0,
  CASE WHEN g % 10 < 3 THEN timestamptz '2026-01-01' + g * interval '1 second' END,
  CASE WHEN g % 2 = 0 THEN jsonb_build_object('region', (ARRAY['sh','bj','gz','sz','hz','wh','cd','xa','nj','cq'])[g % 10 + 1],
    'line', 'l' || (g % 7)) ELSE '{}' END,
  ('50000000-0000-7000-8000-' || lpad((g % 500)::text, 12, '0'))::uuid, '\x00', 1,
  timestamptz '2025-01-01' + g * interval '10 second', now(), 'user:u' || (g % 1000), 's'
FROM generate_series(1, $2::int) g`,
		`UPDATE device SET tags = tags || '{"rare": "x"}' WHERE tenant_id = $1 AND
name IN (SELECT 'dev-' || lpad(g::text, 7, '0') FROM generate_series(5000, $2::int, 5000) g)`,
		`INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch, change_time, created_by, updated_by)
SELECT gen_random_uuid(), $1, ('30000000-0000-7000-8000-' || lpad(g::text, 12, '0'))::uuid,
  CASE WHEN g % 10 = 0 THEN 'online' ELSE 'offline' END, 1, now(), 's', 's'
FROM generate_series(1, $2::int) g WHERE g % 10 < 3`,
		`INSERT INTO device_product_state (id, tenant_id, product_id, product_key, created_by, updated_by)
SELECT gen_random_uuid(), $1, ('40000000-0000-7000-8000-' || lpad(p::text, 12, '0'))::uuid, 'pk' || lpad(p::text, 9, '0'),
  's', 's' FROM generate_series(0, 19) p WHERE $2::int > 0`,
		`INSERT INTO device_group (id, tenant_id, display_name, type, member_count, created_by, updated_by)
VALUES ('60000000-0000-7000-8000-000000000001', $1, 'big', 'static', $2::int / 100, 's', 's')`,
		`INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
SELECT gen_random_uuid(), $1, '60000000-0000-7000-8000-000000000001',
  ('30000000-0000-7000-8000-' || lpad(g::text, 12, '0'))::uuid, 's', 's'
FROM generate_series(1, $2::int) g WHERE g % 100 = 0`,
		// 两个 50 台的小静态分组：成员均匀分布在整个租户 / 全是最早创建的设备（按时间倒序扫描时最后才遇到）
		`INSERT INTO device_group (id, tenant_id, display_name, type, member_count, created_by, updated_by)
SELECT ('60000000-0000-7000-8000-00000000000' || k)::uuid, $1, 'small-' || k, 'static', 50, 's', 's'
FROM generate_series(2, 3) k WHERE $2::int > 0`,
		`INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
SELECT gen_random_uuid(), $1, '60000000-0000-7000-8000-000000000002',
  ('30000000-0000-7000-8000-' || lpad(g::text, 12, '0'))::uuid, 's', 's'
FROM generate_series(1, $2::int) g WHERE g % ($2::int / 50) = 7`,
		`INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
SELECT gen_random_uuid(), $1, '60000000-0000-7000-8000-000000000003',
  ('30000000-0000-7000-8000-' || lpad(g::text, 12, '0'))::uuid, 's', 's'
FROM generate_series(1, 50) g WHERE $2::int > 0`,
	}
	for _, s := range stmts {
		_, err := admin.Exec(ctx, s, explainTenant, explainDevices)
		require.NoError(t, err, s)
	}
	_, err := admin.Exec(ctx, `INSERT INTO device (id, tenant_id, product_id, product_key, name, tags, org_id,
secret_cipher, key_version, created_at, updated_at, created_by, updated_by)
SELECT gen_random_uuid(), ('20000000-0000-7000-8000-' || lpad((g / $2::int)::text, 12, '0'))::uuid,
  ('70000000-0000-7000-8000-' || lpad((g / $2::int)::text, 12, '0'))::uuid, 'pkSmall0001', 'small-' || g,
  CASE WHEN g % 2 = 0 THEN jsonb_build_object('region', (ARRAY['sh','bj','gz','sz','hz','wh','cd','xa','nj','cq'])[g % 10 + 1])
    ELSE '{}' END,
  NULL, '\x00', 1, timestamptz '2025-06-01' + g * interval '1 second', now(), 's', 's'
FROM generate_series(0, $1::int * $2::int - 1) g`, explainOtherTenants, explainPerTenant)
	require.NoError(t, err)
	_, err = admin.Exec(ctx, `VACUUM ANALYZE device`)
	require.NoError(t, err)
	_, err = admin.Exec(ctx, `VACUUM ANALYZE device_connectivity`)
	require.NoError(t, err)
	_, err = admin.Exec(ctx, `ANALYZE device_group_member`)
	require.NoError(t, err)
}

// explainCase 是一条要记录计划的查询。
type explainCase struct {
	name   string
	tenant uuid.UUID
	filter string
	scope  func(tenant uuid.UUID) authz.ScopeFilter
	after  *biz.DeviceCursor
	count  bool
}

// groupFilter 返回数据集中第 k 个静态分组的条件（1 为 1 万台，2、3 为 50 台）。
func groupFilter(k int) string {
	return fmt.Sprintf(`group="deviceGroups/60000000-0000-7000-8000-%012d"`, k)
}

func allScope(tenant uuid.UUID) authz.ScopeFilter {
	return authz.ScopeFilter{TenantID: tenant.String(), Unrestricted: true}
}

func TestDeviceQueryExplain(t *testing.T) {
	if os.Getenv("IOT_DEVICE_EXPLAIN") != "1" {
		t.Skip("设置 IOT_DEVICE_EXPLAIN=1 运行（约数分钟，输出记入改动记录）")
	}
	e := newDeviceEnv(t)
	start := time.Now()
	explainSeed(t, e.admin)
	t.Logf("数据集写入与 ANALYZE 耗时 %s", time.Since(start).Round(time.Second))

	orgScope := func(tenant uuid.UUID) authz.ScopeFilter {
		orgs := make([]string, 0, 50)
		for i := range 50 {
			orgs = append(orgs, fmt.Sprintf("50000000-0000-7000-8000-%012d", i*10))
		}
		return authz.ScopeFilter{TenantID: tenant.String(), OrgIDs: orgs}
	}
	selfScope := func(tenant uuid.UUID) authz.ScopeFilter {
		return authz.ScopeFilter{TenantID: tenant.String(), CreatorID: "user:u7"}
	}
	nth := &biz.DeviceCursor{
		CreatedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).Add(500000 * 10 * time.Second),
		ID:        uuid.MustParse("30000000-0000-7000-8000-000000500000"),
	}
	cases := []explainCase{
		{name: "列表无过滤首页", tenant: explainTenant},
		{name: "列表无过滤第 N 页（键集）", tenant: explainTenant, after: nth},
		{
			name: "product_key + device_name", tenant: explainTenant,
			filter: `product_key="pk000000003" AND device_name="dev-0000003"`,
		},
		{name: "device_name 精确", tenant: explainTenant, filter: `device_name="dev-0000003"`},
		{name: "device_name 前缀", tenant: explainTenant, filter: `device_name="dev-00012*"`},
		{name: "tags.region=sh", tenant: explainTenant, filter: `tags.region="sh"`},
		{name: "tags.region:*", tenant: explainTenant, filter: `tags.region:*`},
		{name: "小租户 tags.region=sh", tenant: explainSmall, filter: `tags.region="sh"`},
		{name: "state=STATE_ONLINE", tenant: explainTenant, filter: `state=STATE_ONLINE`},
		{name: "state=STATE_OFFLINE", tenant: explainTenant, filter: `state=STATE_OFFLINE`},
		{name: "group 静态分组（1 万台）", tenant: explainTenant, filter: groupFilter(1)},
		{name: "group 小静态分组（50 台，均匀分布）", tenant: explainTenant, filter: groupFilter(2)},
		{name: "group 小静态分组（50 台，最早创建）", tenant: explainTenant, filter: groupFilter(3)},
		{name: "数据范围 ORG_AND_BELOW（50 个部门）", tenant: explainTenant, scope: orgScope},
		{name: "数据范围 SELF", tenant: explainTenant, scope: selfScope},
		{name: "state=STATE_INACTIVE", tenant: explainTenant, filter: `state=STATE_INACTIVE`},
		{name: "state=STATE_DISABLED", tenant: explainTenant, filter: `state=STATE_DISABLED`},
		{name: "计数 total_size 无过滤", tenant: explainTenant, count: true},
		{name: "计数 total_size state=STATE_ONLINE", tenant: explainTenant, filter: `state=STATE_ONLINE`, count: true},
		{name: "计数 total_size tags.region=sh", tenant: explainTenant, filter: `tags.region="sh"`, count: true},
		{name: "计数 total_size 静态分组（1 万台）", tenant: explainTenant, filter: groupFilter(1), count: true},
		{name: "计数 total_size 小静态分组（50 台，均匀分布）", tenant: explainTenant, filter: groupFilter(2), count: true},
	}
	run := func(c explainCase) string {
		parsed, err := biz.ParseDeviceFilter(c.filter)
		require.NoError(t, err)
		var filter *biz.DeviceFilter
		require.NoError(t, e.tx.InReadOnly(t.Context(), c.tenant, func(ctx context.Context) error {
			filter, err = biz.ResolveDeviceFilter(ctx, e.refs, c.tenant, parsed)
			return err
		}))
		scope := allScope(c.tenant)
		if c.scope != nil {
			scope = c.scope(c.tenant)
		}
		var plan string
		if c.count {
			plan, err = data.ExplainDeviceCount(t.Context(), e.db.App, c.tenant, filter, scope, biz.MaxCountedDevices)
		} else {
			plan, err = data.ExplainDeviceList(t.Context(), e.db.App, c.tenant, biz.DeviceQuery{
				Filter: filter, Scope: scope, After: c.after, Limit: 21,
			})
		}
		require.NoError(t, err, c.name)
		return plan
	}
	for _, c := range cases {
		t.Logf("==== %s ====\n%s", c.name, run(c))
	}
	plan, err := data.ExplainSQL(t.Context(), e.db.App, explainTenant,
		`SELECT count(*) FROM device WHERE tenant_id = ? AND product_id = ? AND deleted_at IS NULL`,
		explainTenant, uuid.MustParse("40000000-0000-7000-8000-000000000003"))
	require.NoError(t, err)
	t.Logf("==== CountProductDevices ====\n%s", plan)

	// Q8：jsonb 的 @> 与 ? 不是 LEAKPROOF，应用账号在 FORCE RLS 下不能把它们用作索引条件（上面 tags 的计划为租户内过滤）。
	// 以下先在本测试库把两个函数标为 LEAKPROOF（只用于比较，需要超级用户），比较单列 GIN 与多列 GIN (tenant_id, tags)
	// （btree_gin 为 trusted 扩展，迁移账号即可创建）。
	tagCases := []explainCase{
		{name: "tags.rare=x（大租户 200 台）", tenant: explainTenant, filter: `tags.rare="x"`},
		{name: "tags.rare:*（大租户 200 台）", tenant: explainTenant, filter: `tags.rare:*`},
		{name: "tags.region=sh（大租户约 5 万台）", tenant: explainTenant, filter: `tags.region="sh"`},
		{name: "小租户 tags.region=sh", tenant: explainSmall, filter: `tags.region="sh"`},
		{name: "计数 tags.rare=x", tenant: explainTenant, filter: `tags.rare="x"`, count: true},
	}
	logCases := func(prefix string) {
		for _, c := range tagCases {
			c.name = prefix + c.name
			t.Logf("==== %s ====\n%s", c.name, run(c))
		}
	}
	logCases("RLS（非 LEAKPROOF）：")
	for _, s := range []string{
		`ALTER FUNCTION jsonb_contains(jsonb, jsonb) LEAKPROOF`, `ALTER FUNCTION jsonb_exists(jsonb, text) LEAKPROOF`,
	} {
		_, err := e.admin.Exec(t.Context(), s)
		require.NoError(t, err, s)
	}
	logCases("LEAKPROOF + 单列 GIN：")
	mcfg, err := pgx.ParseConfig(e.db.Database.MigratorDSN)
	require.NoError(t, err)
	mcfg.Password = e.db.Database.Password
	migrator, err := pgx.ConnectConfig(t.Context(), mcfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = migrator.Close(context.Background()) })
	for _, s := range []string{
		`CREATE EXTENSION IF NOT EXISTS btree_gin`,
		`CREATE INDEX idx_device_tenant_id_tags ON device USING gin (tenant_id, tags) WHERE deleted_at IS NULL`,
		`DROP INDEX idx_device_tags`,
		`ANALYZE device`,
	} {
		_, err := migrator.Exec(t.Context(), s)
		require.NoError(t, err, s)
	}
	logCases("LEAKPROOF + 多列 GIN：")
}
