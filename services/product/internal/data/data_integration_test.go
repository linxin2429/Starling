//go:build integration

package data_test

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/data"
	"github.com/linxin2429/Starling/services/product/internal/data/migrations"
	"github.com/linxin2429/Starling/services/product/internal/testutil"
)

var pg *pkgtestutil.Postgres

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	var err error
	pg, err = pkgtestutil.StartPostgres(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	_ = pg.Terminate()
	os.Exit(code)
}

var testNow = time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)

// sha 是合法的 SHA-256 十六进制占位值。
const sha = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// tenantTables 是全部租户表及其最小插入语句（命名参数：@id 为行 ID，@tenant 为租户 ID，@compact 为行 ID 的 32 位紧凑形式）。
var tenantTables = map[string]string{
	"product": `INSERT INTO product (id, tenant_id, product_key, display_name, node_type, data_format, access_config,
runtime_config, secret_cipher, key_version, created_by, updated_by)
VALUES (@id, @tenant, substr(@compact, 1, 11), 'p', 'direct', 'alink_json', '{}', '{}', '\x00', 1, 's', 's')`,
	"product_tsl_draft": `INSERT INTO product_tsl_draft (id, tenant_id, product_id, content, content_sha256, created_by,
updated_by) VALUES (@id, @tenant, @id, '{}', '` + sha + `', 's', 's')`,
	"product_tsl_version": `INSERT INTO product_tsl_version (id, tenant_id, product_id, version, content, content_sha256,
row_bytes, column_count, charged_bytes, created_by, updated_by)
VALUES (@id, @tenant, @id, 1, '{}', '` + sha + `', 8, 4, 2, 's', 's')`,
	"product_tsl_ledger": `INSERT INTO product_tsl_ledger (id, tenant_id, product_id, ledger, row_bytes, column_count,
created_by, updated_by) VALUES (@id, @tenant, @id, '{"format":1}', 8, 4, 's', 's')`,
	"product_topic_class": `INSERT INTO product_topic_class (id, tenant_id, product_id, path, access, created_by,
updated_by) VALUES (@id, @tenant, @id, 't' || substr(@compact, 1, 8), 'pub', 's', 's')`,
	"product_script_draft": `INSERT INTO product_script_draft (id, tenant_id, product_id, source, source_sha256,
revision, created_by, updated_by) VALUES (@id, @tenant, @id, '', '` + sha + `', 2, 's', 's')`,
	"product_script_version": `INSERT INTO product_script_version (id, tenant_id, product_id, version, source,
source_sha256, has_raw_to_protocol, has_protocol_to_raw, has_transform_payload, created_by, updated_by)
VALUES (@id, @tenant, @id, 1, 's', '` + sha + `', true, false, false, 's', 's')`,
	"product_tenant_usage": `INSERT INTO product_tenant_usage (id, tenant_id, created_by, updated_by)
VALUES (@id, @tenant, 's', 's')`,
	"tenant_data_key": `INSERT INTO tenant_data_key (id, tenant_id, version, wrapped, kek_version, created_by, updated_by)
VALUES (@id, @tenant, 1, '\x00', 1, 's', 's')`,
}

// insertRow 在当前事务中按 tenantTables 写入一行。
func insertRow(ctx context.Context, d *testutil.DB, table string, id, tenant uuid.UUID) error {
	err := d.App.Conn(ctx).Exec(tenantTables[table], sql.Named("id", id), sql.Named("tenant", tenant),
		sql.Named("compact", idgen.Compact(id))).Error
	return db.MapError(err)
}

// adminConn 返回测试库的超级用户连接（读取系统目录）。
func adminConn(t *testing.T, d *testutil.DB) *pgx.Conn {
	t.Helper()
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, d.Database.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	return admin
}

func queryStrings(t *testing.T, conn *pgx.Conn, q string, args ...any) []string {
	t.Helper()
	rows, err := conn.Query(t.Context(), q, args...)
	require.NoError(t, err)
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return out
}

func TestSchemaCommentsAndRLS(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	admin := adminConn(t, d)

	missing := queryStrings(t, admin, `
SELECT c.relname || COALESCE('.' || a.attname, '')
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname <> 'goose_db_version'
  AND (obj_description(c.oid, 'pg_class') IS NULL OR (a.attname IS NOT NULL AND col_description(c.oid, a.attnum) IS NULL))`)
	assert.Empty(t, missing, "PG-19：全部表与列都有 COMMENT")

	// 表清单与第 8.2 节一致；租户表（含 tenant_data_key）ENABLE + FORCE RLS；品类与基础设施表不启用；路由表启用（只约束写入）。
	rows, err := admin.Query(t.Context(), `
SELECT c.relname, c.relrowsecurity AND c.relforcerowsecurity,
       EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attname = 'tenant_id' AND NOT a.attisdropped)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND c.relname <> 'goose_db_version'`)
	require.NoError(t, err)
	var tables []string
	for rows.Next() {
		var name string
		var rls, hasTenant bool
		require.NoError(t, rows.Scan(&name, &rls, &hasTenant))
		tables = append(tables, name)
		switch name {
		case "product_category", "mq_outbox", "mq_inbox":
			assert.False(t, rls, name)
		case "product_key_route":
			assert.False(t, hasTenant, "路由表没有 tenant_id 列")
			assert.True(t, rls, "路由表启用写入策略")
		default:
			assert.True(t, hasTenant, "%s 缺少 tenant_id", name)
			assert.True(t, rls, "%s 未启用 RLS", name)
		}
	}
	require.NoError(t, rows.Err())
	want := make([]string, 0, 4+len(tenantTables))
	want = append(want, "product_category", "product_key_route", "mq_outbox", "mq_inbox")
	for table := range tenantTables {
		want = append(want, table)
	}
	assert.ElementsMatch(t, want, tables)

	// 每张租户表恰好一条租户策略；路由表为读取、插入、更新三条策略，没有删除策略
	policies := queryStrings(t, admin, `SELECT tablename || ':' || policyname || ':' || cmd FROM pg_policies
WHERE schemaname = 'public' ORDER BY 1`)
	assert.Subset(t, policies, []string{
		"product:rls_product_tenant:ALL", "product_tsl_draft:rls_product_tsl_draft_tenant:ALL",
		"product_tsl_version:rls_product_tsl_version_tenant:ALL", "product_tsl_ledger:rls_product_tsl_ledger_tenant:ALL",
		"product_topic_class:rls_product_topic_class_tenant:ALL",
		"product_script_draft:rls_product_script_draft_tenant:ALL",
		"product_script_version:rls_product_script_version_tenant:ALL",
		"product_tenant_usage:rls_product_tenant_usage_tenant:ALL",
		"tenant_data_key:rls_tenant_data_key_tenant:ALL", "tenant_data_key:rls_tenant_data_key_platform:ALL",
		"product_key_route:rls_product_key_route_read:SELECT",
		"product_key_route:rls_product_key_route_insert:INSERT",
		"product_key_route:rls_product_key_route_update:UPDATE",
	})
	assert.Len(t, policies, 13)
}

func TestSeedCategories(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	type row struct {
		Code, ParentCode string
		HasModel         bool
	}
	var got []row
	require.NoError(t, d.App.Conn(t.Context()).Raw(`SELECT c.code, COALESCE(p.code, '') AS parent_code,
c.thing_model IS NOT NULL AS has_model FROM product_category c LEFT JOIN product_category p ON p.id = c.parent_id
WHERE c.deleted_at IS NULL ORDER BY c.code`).Scan(&got).Error)
	assert.Equal(t, []row{
		{"edge_gateway", "gateway", false},
		{"energy", "", false},
		{"environment", "", false},
		{"gateway", "", false},
		{"industrial", "", false},
		{"smart_home", "", false},
		{"smart_meter", "energy", true},
		{"smart_plug", "smart_home", true},
		{"temp_humidity_sensor", "environment", true},
		{"water_pump", "industrial", true},
	}, got, "第 8.2 节的内置品类树；T3 的种子迁移为四个二级品类写入标准模板")

	// 品类编码含已删除行全局唯一；平台级表不受 RLS 约束，应用账号可直接读写
	err := d.App.Conn(t.Context()).Exec(`INSERT INTO product_category (id, code, display_name, created_by, updated_by)
VALUES (?, 'energy', 'x', 's', 's')`, idgen.New()).Error
	assert.Equal(t, errorx.CodeAlreadyExists, errorx.CodeOf(db.MapError(err)))
	err = d.App.Conn(t.Context()).Exec(`INSERT INTO product_category (id, code, display_name, thing_model, created_by,
updated_by) VALUES (?, 'with_model', 'x', '{}', 's', 's')`, idgen.New()).Error
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(db.MapError(err)), "模板与摘要须同时提供")

	// 品类只软删除：应用账号不能物理删除或清空（否则编码会被释放复用）
	for _, tt := range []struct {
		name string
		stmt string
	}{
		{"delete", "DELETE FROM product_category WHERE code = 'smart_plug'"},
		{"truncate", "TRUNCATE product_category"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := d.App.Conn(t.Context()).Exec(tt.stmt).Error
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(db.MapError(err)))
		})
	}
	res := d.App.Conn(t.Context()).Exec("UPDATE product_category SET deleted_at = now() WHERE code = 'smart_plug'")
	require.NoError(t, res.Error)
	assert.Equal(t, int64(1), res.RowsAffected, "软删除可以执行")
}

func TestRLSIsolation(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	a, b := idgen.New(), idgen.New()
	ctx := t.Context()
	for table := range tenantTables {
		t.Run(table, func(t *testing.T) {
			id := idgen.New()
			require.NoError(t, d.App.InTx(db.WithTenant(ctx, a.String()), func(ctx context.Context) error {
				return insertRow(ctx, d, table, id, a)
			}))
			count := func(tenant uuid.UUID, where string) int {
				var n int
				require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
					return d.App.Conn(ctx).Raw("SELECT count(*) FROM "+table+where, a).Row().Scan(&n)
				}))
				return n
			}
			assert.Equal(t, 1, count(a, " WHERE tenant_id = ?"))
			assert.Zero(t, count(b, " WHERE tenant_id = ?"), "跨租户不可见")
			var n int
			require.NoError(t, d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
				return d.App.Conn(ctx).Raw("SELECT count(*) FROM " + table).Row().Scan(&n)
			}))
			assert.Zero(t, n, "省略租户条件仍隔离（TEST-49）")
			err := d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
				return insertRow(ctx, d, table, idgen.New(), a)
			})
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "不能写入其他租户的行")
			err = d.App.Conn(ctx).Exec("SELECT count(*) FROM " + table).Error
			require.Error(t, err, "未设置租户时语句报错（fail closed）")
		})
	}
}

// insertRoute 在租户 txTenant 的事务中写入 owner 的路由行，返回是否写入（ON CONFLICT DO NOTHING RETURNING id）。
func insertRoute(ctx context.Context, d *testutil.DB, txTenant, owner uuid.UUID, key string, productID uuid.UUID,
) (bool, error) {
	var inserted bool
	err := d.App.InTx(db.WithTenant(ctx, txTenant.String()), func(ctx context.Context) error {
		var ids []uuid.UUID
		err := d.App.Conn(ctx).Raw(`INSERT INTO product_key_route (id, product_key, owner_tenant_id, product_id,
created_by, updated_by) VALUES (?, ?, ?, ?, 's', 's') ON CONFLICT (product_key) DO NOTHING RETURNING id`,
			idgen.New(), key, owner, productID).Scan(&ids).Error
		inserted = len(ids) == 1
		return db.MapError(err)
	})
	return inserted, err
}

func TestRouteTableWritePolicyAndGrants(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	a, b := idgen.New(), idgen.New()
	ctx := t.Context()
	pid := idgen.New()

	ok, err := insertRoute(ctx, d, a, a, "a1B2c3D4e5F", pid)
	require.NoError(t, err)
	assert.True(t, ok)

	// 他租户不能插入属于 A 的路由行
	_, err = insertRoute(ctx, d, b, a, "b1B2c3D4e5F", idgen.New())
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "写入策略要求 owner 等于事务租户")

	// 键已被占用（即使属于其他租户）：没有返回行、事务不中止，可在同一事务内换键重插
	err = d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
		var ids []uuid.UUID
		insert := `INSERT INTO product_key_route (id, product_key, owner_tenant_id, product_id, created_by, updated_by)
VALUES (?, ?, ?, ?, 's', 's') ON CONFLICT (product_key) DO NOTHING RETURNING id`
		if err := d.App.Conn(ctx).Raw(insert, idgen.New(), "a1B2c3D4e5F", b, idgen.New()).Scan(&ids).Error; err != nil {
			return err
		}
		assert.Empty(t, ids, "冲突时没有返回行")
		if err := d.App.Conn(ctx).Raw(insert, idgen.New(), "c1B2c3D4e5F", b, idgen.New()).Scan(&ids).Error; err != nil {
			return err
		}
		assert.Len(t, ids, 1, "同一事务内换键成功")
		return nil
	})
	require.NoError(t, err)

	// 读取不受租户限制：没有租户的事务（InternalService 按 productKey 定位租户）可以读到
	var owner uuid.UUID
	require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
		return d.App.Conn(ctx).Raw("SELECT owner_tenant_id FROM product_key_route WHERE product_key = ?",
			"a1B2c3D4e5F").Row().Scan(&owner)
	}, db.TenantOptional(), db.ReadOnly()))
	assert.Equal(t, a, owner)

	update := func(tenant uuid.UUID, stmt string, args ...any) (int64, error) {
		var affected int64
		err := d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
			res := d.App.Conn(ctx).Exec(stmt, args...)
			affected = res.RowsAffected
			return db.MapError(res.Error)
		})
		return affected, err
	}
	// 他租户的更新看不到该行（0 行）
	n, err := update(b, "UPDATE product_key_route SET deleted_at = now() WHERE product_id = ?", pid)
	require.NoError(t, err)
	assert.Zero(t, n, "他租户不能更新")
	// 更新后必须带墓碑：不写墓碑的更新被写入策略拒绝
	_, err = update(a, "UPDATE product_key_route SET updated_by = 'x' WHERE product_id = ?", pid)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "唯一允许的更新是写墓碑")

	// 列级 GRANT：不能修改键、所属租户与产品 ID，不能删除、不能清空
	denied := []struct {
		name string
		stmt string
		args []any
	}{
		{"update_key", "UPDATE product_key_route SET product_key = 'zzzzzzzzzzz' WHERE product_id = ?", []any{pid}},
		{
			"update_owner", "UPDATE product_key_route SET owner_tenant_id = gen_random_uuid() WHERE product_id = ?",
			[]any{pid},
		},
		{
			"update_product_id", "UPDATE product_key_route SET product_id = gen_random_uuid() WHERE product_id = ?",
			[]any{pid},
		},
		{"delete", "DELETE FROM product_key_route WHERE product_id = ?", []any{pid}},
		{"truncate", "TRUNCATE product_key_route", nil},
	}
	for _, tt := range denied {
		t.Run(tt.name, func(t *testing.T) {
			_, err := update(a, tt.stmt, tt.args...)
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		})
	}

	// 所属租户可以写墓碑
	n, err = update(a, "UPDATE product_key_route SET deleted_at = now(), updated_at = now(), updated_by = 'x' "+
		"WHERE product_id = ?", pid)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n, "所属租户写墓碑")
	tombstone := func() (deletedAt time.Time) {
		require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
			return d.App.Conn(ctx).Raw("SELECT deleted_at FROM product_key_route WHERE product_id = ?", pid).
				Row().Scan(&deletedAt)
		}, db.TenantOptional(), db.ReadOnly()))
		return deletedAt
	}
	written := tombstone()

	// 墓碑不可撤销、不可改写：已有墓碑的行对更新不可见（0 行）
	for _, tt := range []struct {
		name string
		stmt string
	}{
		{"clear_tombstone", "UPDATE product_key_route SET deleted_at = NULL WHERE product_id = ?"},
		{"rewrite_tombstone", "UPDATE product_key_route SET deleted_at = now() + interval '1 day' WHERE product_id = ?"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			n, err := update(a, tt.stmt, pid)
			require.NoError(t, err)
			assert.Zero(t, n)
			assert.True(t, written.Equal(tombstone()), "墓碑保持不变")
		})
	}

	// 同一产品 ID 不能有两条路由
	_, err = insertRoute(ctx, d, a, a, "d1B2c3D4e5F", pid)
	assert.Equal(t, errorx.CodeAlreadyExists, errorx.CodeOf(err))
}

func TestProductConstraints(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	a, b := idgen.New(), idgen.New()
	ctx := t.Context()
	id := idgen.New()
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, a.String()), func(ctx context.Context) error {
		return insertRow(ctx, d, "product", id, a)
	}))
	key := idgen.Compact(id)[:11]
	exec := func(tenant uuid.UUID, stmt string, args ...any) error {
		return d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
			return db.MapError(d.App.Conn(ctx).Exec(stmt, args...).Error)
		})
	}
	// productKey 全局唯一（唯一约束不受 RLS 影响）
	err := exec(b, `INSERT INTO product (id, tenant_id, product_key, display_name, node_type, data_format,
access_config, runtime_config, secret_cipher, key_version, created_by, updated_by)
VALUES (?, ?, ?, 'p', 'direct', 'alink_json', '{}', '{}', '\x00', 1, 's', 's')`, idgen.New(), b, key)
	e := errorx.From(err)
	assert.Equal(t, errorx.CodeAlreadyExists, e.Code())
	assert.Equal(t, "uk_product_product_key", e.Metadata()[db.MetaConstraint])

	for _, tt := range []struct {
		name string
		stmt string
	}{
		// 发布要求已有物模型版本
		{"publish_without_version", "UPDATE product SET state = 'published', publish_time = now() WHERE id = ?"},
		// 发布时间与状态一致
		{"publish_time_without_state", "UPDATE product SET publish_time = now() WHERE id = ?"},
		{"invalid_node_type", "UPDATE product SET node_type = 'x' WHERE id = ?"},
		{"config_not_object", "UPDATE product SET access_config = '[]' WHERE id = ?"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(exec(a, tt.stmt, id)))
		})
	}
	require.NoError(t, exec(a, "UPDATE product SET state = 'published', publish_time = now(), "+
		"thing_model_version = 1 WHERE id = ?", id))

	// 用量计数非负
	require.NoError(t, exec(a, `INSERT INTO product_tenant_usage (id, tenant_id, created_by, updated_by)
VALUES (?, ?, 's', 's') ON CONFLICT (tenant_id) DO NOTHING`, idgen.New(), a))
	require.NoError(t, exec(a, `INSERT INTO product_tenant_usage (id, tenant_id, created_by, updated_by)
VALUES (?, ?, 's', 's') ON CONFLICT (tenant_id) DO NOTHING`, idgen.New(), a), "首次使用建行幂等")
	assert.Equal(t, errorx.CodeInvalidArgument,
		errorx.CodeOf(exec(a, "UPDATE product_tenant_usage SET product_count = product_count - 1")))

	// Topic 类路径与协议 §3.3 的字符集一致
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(exec(a, `INSERT INTO product_topic_class (id, tenant_id,
product_id, path, access, created_by, updated_by) VALUES (?, ?, ?, 'a/b/c/d/e/f', 'sub', 's', 's')`, idgen.New(), a, id)))
}

func TestThingModelVersionAppendOnly(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	a := idgen.New()
	ctx := db.WithTenant(t.Context(), a.String())
	require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
		return insertRow(ctx, d, "product_tsl_version", idgen.New(), a)
	}))
	for _, tt := range []struct {
		name string
		stmt string
	}{
		{"update", "UPDATE product_tsl_version SET description = 'x'"},
		{"delete", "DELETE FROM product_tsl_version"},
		{"truncate", "TRUNCATE product_tsl_version"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := d.App.InTx(ctx, func(ctx context.Context) error {
				return db.MapError(d.App.Conn(ctx).Exec(tt.stmt).Error)
			})
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		})
	}
	insertVersion := func(product uuid.UUID) error {
		return d.App.InTx(ctx, func(ctx context.Context) error {
			return db.MapError(d.App.Conn(ctx).Exec(`INSERT INTO product_tsl_version (id, tenant_id, product_id, version,
content, content_sha256, row_bytes, column_count, charged_bytes, created_by, updated_by)
VALUES (?, ?, ?, 1, '{}', '`+sha+`', 8, 4, 2, 's', 's')`, idgen.New(), a, product).Error)
		})
	}
	product := idgen.New()
	require.NoError(t, insertVersion(product))
	assert.Equal(t, errorx.CodeAlreadyExists, errorx.CodeOf(insertVersion(product)), "同一产品的版本号唯一")
}

func TestMigrateDownAndUp(t *testing.T) {
	dbase := pg.NewDatabase(t)
	roles := testutil.Migrate(t, dbase)
	gm, err := migrations.GoMigrations(roles)
	require.NoError(t, err)
	m, err := db.OpenMigrator(testutil.Config(dbase.MigratorDSN, dbase.Password, nil), migrations.FS,
		db.WithGoMigrations(gm...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateDownTo, "0"}), "全部 down 迁移可执行")
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateUp}), "down 之后可重新 up")
}

// TestEventsAuditAndEnvelope 在真实库上验证 outbox 事件与审计写入同一事务、DEKStore 与信封加密（productSecret 的 AAD 约定）。
func TestEventsAuditAndEnvelope(t *testing.T) {
	clk := clock.NewFake(testNow)
	d := testutil.NewDB(t, pg, clk)
	dt := data.New(d.App, clk, idgen.V7{})
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk, IDs: idgen.V7{}})
	codec := aip.NewCodec("审计值")
	aip.Register(codec, func(s string) (proto.Message, error) { return wrapperspb.String(s), nil })
	events := data.NewEventPublisher(dt, writer, aip.NewCodec("事件载荷"))
	rec, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(clk))
	require.NoError(t, err)
	auditor := data.NewAuditor(dt, rec, codec)
	tenant := idgen.New()
	tx := data.NewTransactor(dt)

	// 事务回滚时事件与审计一起回滚
	boom := errorx.Internal(errorx.ReasonInternal, "boom")
	err = tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if err := events.Publish(ctx, biz.Event{
			TenantID: tenant, AggregateID: "p", AggregateVersion: 1,
			Payload: biz.ProductChanged{ProductKey: "a1B2c3D4e5F", Revision: 1, Change: biz.ChangeCreated},
		}); err != nil {
			return err
		}
		return boom
	})
	require.ErrorIs(t, err, boom)
	require.NoError(t, tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if err := events.Publish(ctx, biz.Event{
			TenantID: tenant, AggregateID: "p", AggregateVersion: 1,
			Payload: biz.ProductChanged{ProductKey: "a1B2c3D4e5F", Revision: 1, Change: biz.ChangeCreated},
		}); err != nil {
			return err
		}
		return auditor.Record(ctx, biz.AuditEntry{
			TenantID: tenant, Entity: "product", Action: "created",
			ResourceType: "product.iot/Product", ResourceName: "products/p", Actor: biz.SystemActor("product"),
		})
	}))
	var subjects []string
	require.NoError(t, d.Migrator.Conn(t.Context()).Raw("SELECT subject FROM mq_outbox ORDER BY created_at, subject").
		Scan(&subjects).Error)
	slices.Sort(subjects)
	assert.Equal(t, []string{"audit.product.product.created", "dom.product.product.changed"}, subjects)
	var payload []byte
	require.NoError(t, d.Migrator.Conn(t.Context()).Raw("SELECT payload FROM mq_outbox WHERE subject = ?",
		"dom.product.product.changed").Row().Scan(&payload))
	de := &eventv1.DomainEvent{}
	require.NoError(t, proto.Unmarshal(payload, de))
	cp := &productv1.ProductChangedPayload{}
	require.NoError(t, de.GetPayload().UnmarshalTo(cp))
	assert.Equal(t, productv1.ProductChangedPayload_CHANGE_CREATED, cp.GetChange())

	// 信封加密：DEK 写入 tenant_data_key（独立连接池），密文绑定 AAD
	dekPool, err := db.Open(t.Context(), testutil.Config(d.Database.AppDSN, d.Database.Password, nil), db.WithClock(clk))
	require.NoError(t, err)
	t.Cleanup(dekPool.Close)
	store, err := data.NewDEKStore(dekPool, clk, idgen.V7{})
	require.NoError(t, err)
	kms, err := crypto.NewKMS(crypto.KMSConfig{Provider: crypto.KMSProviderLocal, Local: crypto.LocalKMSConfig{
		Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey()),
	}}, nil)
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(kms, store, clk, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	aad := crypto.AAD{TenantID: tenant.String(), Table: "product", Column: "secret", RowID: idgen.New().String()}
	ct, ver, err := env.Encrypt(t.Context(), aad, []byte("0123456789abcdefABCDEF0123456789"))
	require.NoError(t, err)
	assert.Equal(t, uint32(1), ver, "首个 DEK 版本")
	other := aad
	other.RowID = idgen.New().String()
	_, err = env.Decrypt(t.Context(), other, ct)
	require.Error(t, err, "AAD 绑定产品 ID")
	pt, err := env.Decrypt(t.Context(), aad, ct)
	require.NoError(t, err)
	assert.Equal(t, "0123456789abcdefABCDEF0123456789", string(pt))
	var deks int
	require.NoError(t, d.App.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Raw("SELECT count(*) FROM tenant_data_key").Row().Scan(&deks)
	}))
	assert.Equal(t, 1, deks)
}
