//go:build integration

package data_test

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"gorm.io/gorm"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/principal"
	pkgtestutil "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/data/migrations"
	"github.com/linxin2429/Starling/services/device/internal/testutil"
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

var testNow = time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)

// tenantTables 是全部租户表及其最小插入语句（命名参数：@id 为行 ID，@tenant 为租户 ID，@name 为行 ID 派生的合法名称）。
var tenantTables = map[string]string{
	"device_product_usage": `INSERT INTO device_product_usage
(id, tenant_id, product_id, created_at, updated_at, created_by, updated_by)
VALUES (@id,@tenant,@id,now(),now(),'s','s')`,
	"device_registration_window": `INSERT INTO device_registration_window
(id, tenant_id, window_start, created_at, updated_at, created_by, updated_by)
VALUES (@id,@tenant,date_trunc('hour',now()),now(),now(),'s','s')`,
	"device_registration_source": `INSERT INTO device_registration_source
(id, tenant_id, product_id, network, last_seen_at, created_at, updated_at, created_by, updated_by)
VALUES (@id,@tenant,@id,'192.0.2.0/24',now(),now(),now(),'s','s')`,
	"device_scope_clock": `INSERT INTO device_scope_clock
(id,tenant_id,head_seq,floor_seq,changed_at,created_at,updated_at,created_by,updated_by)
VALUES (@id,@tenant,1,0,now(),now(),now(),'s','s')`,
	"device_scope_change": `INSERT INTO device_scope_change (id,tenant_id,scope_seq,ordinal,part_count,kind,object_id,
image,changed_at,created_at,updated_at,created_by,updated_by)
VALUES (@id,@tenant,1,0,1,'device.created',@id,'{}',now(),now(),now(),'s','s')`,
	"device_security_source": `INSERT INTO device_security_source (id,tenant_id,boot_id,last_end,
created_at,updated_at,created_by,updated_by) VALUES (@id,@tenant,@id,date_trunc('minute',now()),now(),now(),'s','s')`,
	"device_security_window": `INSERT INTO device_security_window (id,tenant_id,boot_id,window_start,window_end,request_id,
request_digest,auth_failures,short_sessions,complete,created_at,updated_at,created_by,updated_by)
VALUES (@id,@tenant,@id,date_trunc('minute',now()),date_trunc('minute',now())+interval '1 minute',@id,
decode(repeat('aa',32),'hex'),1,0,false,now(),now(),'s','s')`,
	"security_sample": `INSERT INTO security_sample (id,tenant_id,kind,scope,subject_id,window_start,window_end,
value,complete,resolved,event_id,created_at,updated_at,created_by,updated_by) VALUES
(@id,@tenant,'AUTH_FAILURE','MQTT',@tenant,now()-interval '1 minute',now(),0,false,false,@id,now(),now(),'s','s')`,
	"device": `INSERT INTO device (id, tenant_id, product_id, product_key, name, secret_cipher, key_version, created_by,
updated_by) VALUES (@id, @tenant, @id, 'a1B2c3D4e5F', @name, '\x00', 1, 's', 's')`,
	"device_connectivity": `INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch, change_time,
created_by, updated_by) VALUES (@id, @tenant, @id, 'online', 1, now(), 's', 's')`,
	"device_product_state": `INSERT INTO device_product_state (id, tenant_id, product_id, product_key, created_by,
updated_by) VALUES (@id, @tenant, @id, @name, 's', 's')`,
	"device_group": `INSERT INTO device_group (id, tenant_id, display_name, type, created_by, updated_by)
VALUES (@id, @tenant, @name, 'static', 's', 's')`,
	"device_group_member": `INSERT INTO device_group_member (id, tenant_id, group_id, device_id, created_by, updated_by)
VALUES (@id, @tenant, @id, @id, 's', 's')`,
	"device_tenant_usage": `INSERT INTO device_tenant_usage (id, tenant_id, created_by, updated_by)
VALUES (@id, @tenant, 's', 's')`,
	"device_task": `INSERT INTO device_task (id, tenant_id, kind, state, progress_time, created_by, updated_by)
VALUES (@id, @tenant, 'import', 'queued', now(), 's', 's')`,
	"device_import_row": `INSERT INTO device_import_row (id, tenant_id, task_id, row_number, device_name, status,
created_by, updated_by) VALUES (@id, @tenant, @id, 1, @name, 'pending', 's', 's')`,
	"tenant_data_key": `INSERT INTO tenant_data_key (id, tenant_id, version, wrapped, kek_version, created_by, updated_by)
VALUES (@id, @tenant, 1, '\x00', 1, 's', 's')`,
}

// insertRow 在当前事务中按 tenantTables 写入一行。
func insertRow(ctx context.Context, d *testutil.DB, table string, id, tenant uuid.UUID) error {
	err := d.App.Conn(ctx).Exec(tenantTables[table], sql.Named("id", id), sql.Named("tenant", tenant),
		sql.Named("name", "n"+idgen.Compact(id)[:16])).Error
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

// TestSchemaCommentsAndRLS 核对第 8.2 节的表清单、全部表与列的 COMMENT、全部租户表 ENABLE + FORCE RLS 与策略。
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

	// device 没有平台级表（D2）：除基础设施表外全部是租户表，ENABLE + FORCE RLS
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
		case "mq_outbox", "mq_inbox":
			assert.False(t, rls, name)
		default:
			assert.True(t, hasTenant, "%s 缺少 tenant_id", name)
			assert.True(t, rls, "%s 未启用 RLS", name)
		}
	}
	require.NoError(t, rows.Err())
	want := make([]string, 0, 2+len(tenantTables))
	want = append(want, "mq_outbox", "mq_inbox")
	for table := range tenantTables {
		want = append(want, table)
	}
	assert.ElementsMatch(t, want, tables)

	// 每张租户表恰好一条租户策略；任务、DEK、范围和安全候选表另有平台只读策略
	policies := queryStrings(t, admin, `SELECT tablename || ':' || policyname FROM pg_policies
WHERE schemaname = 'public' ORDER BY 1`)
	wantPolicies := make([]string, 0, 7+len(tenantTables))
	for _, name := range []string{
		"device_scope_change", "device_tenant_usage",
		"device_security_source", "device_security_window", "security_sample",
	} {
		wantPolicies = append(wantPolicies, name+":rls_"+name+"_sample")
	}
	wantPolicies = append(wantPolicies, "device_task:rls_device_task_platform",
		"tenant_data_key:rls_tenant_data_key_platform")
	for table := range tenantTables {
		wantPolicies = append(wantPolicies, table+":rls_"+table+"_tenant")
	}
	assert.ElementsMatch(t, wantPolicies, policies)

	// 设备表在原 6 个索引外增加按网关计数的部分索引（PG-35，ADR-0055）。
	indexCount := func(table string) int {
		var n int
		require.NoError(t, admin.QueryRow(t.Context(), "SELECT count(*) FROM pg_indexes WHERE tablename = $1",
			table).Scan(&n))
		return n
	}
	assert.Equal(t, 7, indexCount("device"))
	assert.Equal(t, []string{"idx_device_tenant_id_gateway_id"}, queryStrings(t, admin,
		"SELECT indexname FROM pg_indexes WHERE tablename='device' AND indexname='idx_device_tenant_id_gateway_id'"))
	assert.Equal(t, 5, indexCount("device_task"))
	assert.Equal(t, 3, indexCount("device_connectivity"))
	opts := queryStrings(t, admin, `SELECT unnest(reloptions) FROM pg_class WHERE relname = 'device_connectivity'`)
	assert.ElementsMatch(t, []string{"autovacuum_vacuum_scale_factor=0.02", "autovacuum_vacuum_cost_delay=1"}, opts)
	assert.Empty(t, queryStrings(t, admin, `SELECT indexname FROM pg_indexes WHERE indexname = 'idx_device_tags'`))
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

			// 追加表不授予 UPDATE，保留主表不授予 DELETE。其余操作即使漏写租户条件也必须被隔离。
			var stmts []string
			var canUpdate, canDelete bool
			require.NoError(t, d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
				return d.App.Conn(ctx).Raw(`SELECT has_table_privilege(current_user, ?, 'DELETE'),
                    has_table_privilege(current_user, ?, 'UPDATE')`, table, table).Row().Scan(&canDelete, &canUpdate)
			}))
			assert.Equal(t, !slices.Contains([]string{"device_scope_change", "security_sample", "device_security_window"}, table), canUpdate)
			if canUpdate {
				stmts = append(stmts, "UPDATE "+table+" SET updated_by = 'intruder'")
			}
			if canDelete {
				stmts = append(stmts, "DELETE FROM "+table)
			}
			for _, stmt := range stmts {
				var affected int64
				require.NoError(t, d.App.InTx(db.WithTenant(ctx, b.String()), func(ctx context.Context) error {
					res := d.App.Conn(ctx).Exec(stmt)
					affected = res.RowsAffected
					return res.Error
				}), stmt)
				assert.Zero(t, affected, "%s 不影响其他租户的行", stmt)
			}
			assert.Equal(t, 1, count(a, " WHERE tenant_id = ? AND updated_by = 's'"), "租户 A 的行未被修改或删除")

			err = d.App.Conn(ctx).Exec("SELECT count(*) FROM " + table).Error
			require.Error(t, err, "未设置租户时语句报错（fail closed）")
		})
	}
}

// TestGrants 核对角色参数化的 GRANT：设备行与产品状态行只能软删除或写墓碑；平台账号对任务表与 DEK 表只有只读的跨租户列出。
func TestGrants(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	a, b := idgen.New(), idgen.New()
	ctx := t.Context()
	exec := func(pool *db.DB, ctx context.Context, stmt string, args ...any) error {
		return pool.InTx(ctx, func(ctx context.Context) error {
			return db.MapError(pool.Conn(ctx).Exec(stmt, args...).Error)
		})
	}
	for _, tenant := range []uuid.UUID{a, b} {
		for _, table := range []string{"device", "device_product_state", "device_task", "tenant_data_key"} {
			require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
				return insertRow(ctx, d, table, idgen.New(), tenant)
			}))
		}
	}
	inA := db.WithTenant(ctx, a.String())
	for _, tt := range []struct {
		name string
		stmt string
	}{
		{"device_delete", "DELETE FROM device"},
		{"device_truncate", "TRUNCATE device"},
		{"product_state_delete", "DELETE FROM device_product_state"},
		{"product_state_truncate", "TRUNCATE device_product_state"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(exec(d.App, inA, tt.stmt)))
		})
	}
	// 软删除设备（清空密文）与写墓碑可以执行
	require.NoError(t, exec(d.App, inA, "UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL"))
	require.NoError(t, exec(d.App, inA,
		"UPDATE device_product_state SET tombstone_time = now(), product_delete_time = now()"))

	// 平台账号在 AsPlatform 下跨租户只读列出任务与 DEK，不能写
	plat := db.AsPlatform(ctx)
	for _, table := range []string{"device_task", "tenant_data_key"} {
		t.Run("platform_"+table, func(t *testing.T) {
			var n int
			require.NoError(t, d.Platform.InTx(plat, func(ctx context.Context) error {
				return d.Platform.Conn(ctx).Raw("SELECT count(*) FROM " + table).Row().Scan(&n)
			}, db.ReadOnly()))
			assert.Equal(t, 2, n, "两个租户的行都可见")
			for _, stmt := range []string{"UPDATE " + table + " SET updated_by = 'x'", "DELETE FROM " + table} {
				assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(exec(d.Platform, plat, stmt)), stmt)
			}
		})
	}
	// 其他租户表没有平台策略：平台模式下租户策略按占位租户求值，读不到任何租户的行
	var n int
	require.NoError(t, d.Platform.InTx(plat, func(ctx context.Context) error {
		return d.Platform.Conn(ctx).Raw("SELECT count(*) FROM device").Row().Scan(&n)
	}, db.ReadOnly()))
	assert.Zero(t, n)
}

// TestConstraints 核对第 8.2 节的约束：设备的名称、密文、位置与部分唯一索引；连接状态、墓碑、分组、导入行与用量的 CHECK。
func TestConstraints(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	tenant := idgen.New()
	ctx := db.WithTenant(t.Context(), tenant.String())
	exec := func(stmt string, args ...any) error {
		return d.App.InTx(ctx, func(ctx context.Context) error {
			return db.MapError(d.App.Conn(ctx).Exec(stmt, args...).Error)
		})
	}
	product := idgen.New()
	insertDevice := func(id uuid.UUID, name, extraCols, extraVals string) error {
		return exec(`INSERT INTO device (id, tenant_id, product_id, product_key, name, secret_cipher, key_version,
created_by, updated_by`+extraCols+`) VALUES (?, ?, ?, 'a1B2c3D4e5F', ?, '\x00', 1, 's', 's'`+extraVals+`)`,
			id, tenant, product, name)
	}
	first := idgen.New()
	require.NoError(t, insertDevice(first, "dev-0001", "", ""))

	invalid := []struct {
		name string
		err  error
	}{
		{"name_too_short", insertDevice(idgen.New(), "abc", "", "")},
		{"invalid_create_source", insertDevice(idgen.New(), "dev-0011", ", create_source", ", 'other'")},
		{"name_bad_char", insertDevice(idgen.New(), "dev 0001", "", "")},
		{"tags_not_object", insertDevice(idgen.New(), "dev-0002", ", tags", ", '[]'")},
		{"location_without_coordinate_system", insertDevice(idgen.New(), "dev-0003", ", longitude, latitude",
			", 120, 30")},
		{"altitude_only", insertDevice(idgen.New(), "dev-0004", ", altitude", ", 10")},
		{"longitude_out_of_range", insertDevice(idgen.New(), "dev-0005",
			", longitude, latitude, coordinate_system", ", 181, 30, 'wgs84'")},
		{"bad_coordinate_system", insertDevice(idgen.New(), "dev-0006",
			", longitude, latitude, coordinate_system", ", 120, 30, 'utm'")},
		{"display_name_too_long", insertDevice(idgen.New(), "dev-0007", ", display_name", ", repeat('昵', 65)")},
		{"secret_cleared_while_alive", exec("UPDATE device SET secret_cipher = NULL WHERE id = ?", first)},
		{"credential_revision_zero", exec("UPDATE device SET credential_revision = 0 WHERE id = ?", first)},
	}
	for _, tt := range invalid {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(tt.err))
		})
	}
	require.NoError(t, insertDevice(idgen.New(), "dev-0008", ", longitude, latitude, coordinate_system",
		", 120.5, 30.25, 'gcj02'"), "经纬度与坐标系同时给出，海拔可空")

	// 名称只在未删除设备中唯一：同名插入冲突；ON CONFLICT 重复部分唯一索引的谓词时不中止事务；删除后可复用
	dup := insertDevice(idgen.New(), "dev-0001", "", "")
	e := errorx.From(dup)
	assert.Equal(t, errorx.CodeAlreadyExists, e.Code())
	assert.Equal(t, "uk_device_tenant_id_product_id_name", e.Metadata()[db.MetaConstraint])
	require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
		var ids []uuid.UUID
		insert := `INSERT INTO device (id, tenant_id, product_id, product_key, name, secret_cipher, key_version,
created_by, updated_by) VALUES (?, ?, ?, 'a1B2c3D4e5F', ?, '\x00', 1, 's', 's')
ON CONFLICT (tenant_id, product_id, name) WHERE deleted_at IS NULL DO NOTHING RETURNING id`
		if err := d.App.Conn(ctx).Raw(insert, idgen.New(), tenant, product, "dev-0001").Scan(&ids).Error; err != nil {
			return err
		}
		assert.Empty(t, ids, "冲突时没有返回行")
		if err := d.App.Conn(ctx).Raw(insert, idgen.New(), tenant, product, "dev-0009").Scan(&ids).Error; err != nil {
			return err
		}
		assert.Len(t, ids, 1, "同一事务内换名成功")
		return nil
	}))
	require.NoError(t, exec("UPDATE device SET deleted_at = now(), secret_cipher = NULL, key_version = NULL WHERE id = ?",
		first), "删除时清空密文")
	require.NoError(t, insertDevice(idgen.New(), "dev-0001", "", ""), "删除后同名可再创建")

	others := []struct {
		name string
		stmt string
		args []any
	}{
		{"connectivity_bad_state", `INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch, change_time,
created_by, updated_by) VALUES (?, ?, ?, 'busy', 1, now(), 's', 's')`, []any{idgen.New(), tenant, idgen.New()}},
		{
			"connectivity_reason_too_long", `INSERT INTO device_connectivity (id, tenant_id, device_id, state, epoch,
reason, change_time, created_by, updated_by) VALUES (?, ?, ?, 'online', 1, repeat('x', 33), now(), 's', 's')`,
			[]any{idgen.New(), tenant, idgen.New()},
		},
		{
			"tombstone_without_delete_time", `INSERT INTO device_product_state (id, tenant_id, product_id, product_key,
tombstone_time, created_by, updated_by) VALUES (?, ?, ?, 'a1B2c3D4e5F', now(), 's', 's')`,
			[]any{idgen.New(), tenant, idgen.New()},
		},
		{"dynamic_group_without_filter", `INSERT INTO device_group (id, tenant_id, display_name, type, created_by,
updated_by) VALUES (?, ?, 'g1', 'dynamic', 's', 's')`, []any{idgen.New(), tenant}},
		{"static_group_with_filter", `INSERT INTO device_group (id, tenant_id, display_name, type, filter, created_by,
updated_by) VALUES (?, ?, 'g2', 'static', 'state=STATE_ONLINE', 's', 's')`, []any{idgen.New(), tenant}},
		{
			"dynamic_group_with_members", `INSERT INTO device_group (id, tenant_id, display_name, type, filter,
member_count, created_by, updated_by) VALUES (?, ?, 'g3', 'dynamic', 'state=STATE_ONLINE', 1, 's', 's')`,
			[]any{idgen.New(), tenant},
		},
		{
			"import_row_invalid_without_reason", `INSERT INTO device_import_row (id, tenant_id, task_id, row_number,
device_name, status, created_by, updated_by) VALUES (?, ?, ?, 1, 'x', 'invalid', 's', 's')`,
			[]any{idgen.New(), tenant, idgen.New()},
		},
		{
			"import_row_created_without_device", `INSERT INTO device_import_row (id, tenant_id, task_id, row_number,
device_name, status, created_by, updated_by) VALUES (?, ?, ?, 1, 'x', 'created', 's', 's')`,
			[]any{idgen.New(), tenant, idgen.New()},
		},
		{"task_bad_state", `INSERT INTO device_task (id, tenant_id, kind, state, progress_time, created_by, updated_by)
VALUES (?, ?, 'import', 'paused', now(), 's', 's')`, []any{idgen.New(), tenant}},
	}
	for _, tt := range others {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(exec(tt.stmt, tt.args...)))
		})
	}
	require.NoError(t, exec(`INSERT INTO device_group (id, tenant_id, display_name, type, filter, created_by, updated_by)
VALUES (?, ?, 'g4', 'dynamic', 'state=STATE_ONLINE', 's', 's')`, idgen.New(), tenant))
	assert.Equal(t, errorx.CodeAlreadyExists, errorx.CodeOf(exec(`INSERT INTO device_group (id, tenant_id, display_name,
type, created_by, updated_by) VALUES (?, ?, 'g4', 'static', 's', 's')`, idgen.New(), tenant)), "分组显示名租户内唯一")

	// 用量计数非负；首次使用建行幂等
	usage := `INSERT INTO device_tenant_usage (id, tenant_id, created_by, updated_by) VALUES (?, ?, 's', 's')
ON CONFLICT (tenant_id) DO NOTHING`
	require.NoError(t, exec(usage, idgen.New(), tenant))
	require.NoError(t, exec(usage, idgen.New(), tenant), "首次使用建行幂等")
	for _, col := range []string{"device_count", "group_count", "active_task_count", "upload_count", "export_count"} {
		assert.Equal(t, errorx.CodeInvalidArgument,
			errorx.CodeOf(exec("UPDATE device_tenant_usage SET "+col+" = "+col+" - 1")), col)
	}
}

func TestRegistrationConstraints(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	tenant := idgen.New()
	ctx := db.WithTenant(t.Context(), tenant.String())
	require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
		for _, table := range []string{"device", "device_product_usage", "device_registration_window", "device_registration_source"} {
			if err := insertRow(ctx, d, table, idgen.New(), tenant); err != nil {
				return err
			}
		}
		var source string
		var registered bool
		err := d.App.Conn(ctx).Raw("SELECT create_source, registered_at IS NOT NULL FROM device WHERE tenant_id = ?", tenant).
			Row().Scan(&source, &registered)
		assert.Equal(t, "platform", source)
		assert.False(t, registered)
		return err
	}))
	exec := func(stmt string, args ...any) error {
		return d.App.InTx(ctx, func(ctx context.Context) error {
			return db.MapError(d.App.Conn(ctx).Exec(stmt, args...).Error)
		})
	}
	for _, stmt := range []string{
		"UPDATE device_product_usage SET auto_device_count = -1 WHERE tenant_id = ?",
		"UPDATE device_registration_window SET repeat_count = -1 WHERE tenant_id = ?",
		"UPDATE device_registration_window SET new_source_count = -1 WHERE tenant_id = ?",
		"UPDATE device_registration_window SET window_start = window_start + interval '1 second' WHERE tenant_id = ?",
		"UPDATE device_registration_source SET network = '192.0.2.1/32' WHERE tenant_id = ?",
		"UPDATE device_registration_source SET network = '2001:db8::/64' WHERE tenant_id = ?",
	} {
		require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(exec(stmt, tenant)), stmt)
	}
	const sample = `INSERT INTO security_sample (id, tenant_id, kind, scope, subject_id, window_start, window_end,
	value, complete, resolved, event_id, created_at, updated_at, created_by, updated_by)
	VALUES (?, ?, 'REGISTRATION_ANOMALY', ?, ?, ?, ?, 5, true, false, ?, ?, ?, 'system:device', 'system:device')`
	write := func(scope string) error {
		return exec(sample, idgen.New(), tenant, scope, tenant, testNow, testNow.Add(5*time.Minute), idgen.New(), testNow, testNow)
	}
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(write("MQTT")))
	require.NoError(t, write("REGISTRATION"))
}

// TestModelsMatchSchema 核对模型与迁移的表结构一致：模型字段、模型的列清单都与表的列集合相同（表新增列而模型未跟上时失败，
// 例如 device_task 的列来自 pkg/lro.SchemaUp）；再用 GORM 模型写入并读回样例行（同表的样例合起来覆盖全部可空列）。
func TestModelsMatchSchema(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	admin := adminConn(t, d)
	tenant := idgen.New()
	ctx := db.WithTenant(t.Context(), tenant.String())
	ids := data.ModelSamples(tenant, testNow)
	for _, s := range ids {
		t.Run(s.Table, func(t *testing.T) {
			rows, err := admin.Query(ctx, `SELECT column_name FROM information_schema.columns
WHERE table_schema = 'public' AND table_name = $1`, s.Table)
			require.NoError(t, err)
			cols, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			require.NotEmpty(t, cols)
			stmt := &gorm.Statement{DB: d.App.Gorm()}
			require.NoError(t, stmt.Parse(s.Row))
			assert.ElementsMatch(t, cols, stmt.Schema.DBNames, "模型字段与表的列一致")
			assert.ElementsMatch(t, cols, s.Columns, "模型的列清单与表的列一致")

			require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
				return d.App.Conn(ctx).Create(s.Row).Error
			}))
			id, _ := stmt.Schema.PrioritizedPrimaryField.ValueOf(ctx, reflect.ValueOf(s.Row))
			got := s.Empty()
			require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
				return d.App.Conn(ctx).Select(s.Columns).Where("id = ?", id).Take(got).Error
			}))
			data.NormalizeTimes(got)
			assert.Equal(t, s.Row, got)
		})
	}
}

// TestScopeConditionSQL 在真实库上执行数据范围条件：五种范围下可见的设备与 biz.Visible 的判定一致。
func TestScopeConditionSQL(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	tenant := idgen.New()
	ctx := db.WithTenant(t.Context(), tenant.String())
	deptA, deptB := idgen.New(), idgen.New()
	self := "user:" + idgen.New().String()
	owners := map[uuid.UUID]biz.Owner{}
	for i, o := range []struct {
		org     uuid.UUID
		creator string
	}{{deptA, "app:x"}, {deptB, "app:x"}, {uuid.Nil, "app:x"}, {uuid.Nil, self}, {deptB, self}} {
		id := idgen.New()
		owners[id] = biz.Owner{TenantID: tenant, OrgID: o.org, CreatedBy: o.creator}
		var org any
		if o.org != uuid.Nil {
			org = o.org
		}
		require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
			return d.App.Conn(ctx).Exec(`INSERT INTO device (id, tenant_id, product_id, product_key, name, org_id,
secret_cipher, key_version, created_by, updated_by) VALUES (?, ?, ?, 'a1B2c3D4e5F', ?, ?, '\x00', 1, ?, ?)`,
				id, tenant, idgen.New(), fmt.Sprintf("dev-%04d", i), org, o.creator, o.creator).Error
		}))
	}
	tests := []struct {
		name string
		snap biz.ScopeSnapshot
	}{
		{"all", biz.ScopeSnapshot{DataScope: principal.ScopeAll}},
		// 本部门及下级展开后与本部门同形（部门集合），展开由 ScopeResolver 的单测覆盖
		{"org", biz.ScopeSnapshot{DataScope: principal.ScopeOrg, DepartmentIDs: []string{deptA.String()}}},
		{"custom", biz.ScopeSnapshot{
			DataScope: principal.ScopeCustom, DepartmentIDs: []string{deptA.String(), deptB.String()},
		}},
		{"self", biz.ScopeSnapshot{DataScope: principal.ScopeSelf, Creator: self}},
		{"unspecified", biz.ScopeSnapshot{DepartmentIDs: []string{deptA.String()}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f, err := tt.snap.Filter(tenant)
			require.NoError(t, err)
			got, err := data.VisibleDeviceIDs(ctx, d.App, f)
			require.NoError(t, err)
			var want []uuid.UUID
			for id, o := range owners {
				if biz.Visible(f, o) {
					want = append(want, id)
				}
			}
			assert.ElementsMatch(t, want, got)
		})
	}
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

// TestEventsAuditAndEnvelope 在真实库上验证 outbox 事件与审计写入同一事务、DEKStore 与信封加密（deviceSecret 的 AAD 约定）。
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
	tenant, deviceID := idgen.New(), idgen.New()
	tx := data.NewTransactor(dt)
	changed := biz.Event{
		TenantID: tenant, AggregateID: deviceID, AggregateVersion: 1,
		Payload: biz.DeviceChanged{
			ProductID: idgen.New(), ProductKey: "a1B2c3D4e5F", DeviceName: "dev-0001", Revision: 1,
			Change: biz.ChangeCreated, CredentialRevision: 1,
		},
	}

	// 事务回滚时事件与审计一起回滚
	boom := errorx.Internal(errorx.ReasonInternal, "boom")
	err = tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if err := events.Publish(ctx, changed); err != nil {
			return err
		}
		return boom
	})
	require.ErrorIs(t, err, boom)
	require.NoError(t, tx.InTx(t.Context(), tenant, func(ctx context.Context) error {
		if err := events.Publish(ctx, changed); err != nil {
			return err
		}
		return auditor.Record(ctx, biz.AuditEntry{
			TenantID: tenant, Entity: "device", Action: "created",
			ResourceType: "device.iot/Device", ResourceName: "devices/" + deviceID.String(),
			Actor: biz.SystemActor(data.ServiceName),
		})
	}))
	var subjects []string
	require.NoError(t, d.Migrator.Conn(t.Context()).Raw("SELECT subject FROM mq_outbox").Scan(&subjects).Error)
	slices.Sort(subjects)
	assert.Equal(t, []string{"audit.device.device.created", "dom.device.device.changed"}, subjects)
	var payload []byte
	require.NoError(t, d.Migrator.Conn(t.Context()).Raw("SELECT payload FROM mq_outbox WHERE subject = ?",
		"dom.device.device.changed").Row().Scan(&payload))
	de := &eventv1.DomainEvent{}
	require.NoError(t, proto.Unmarshal(payload, de))
	cp := &devicev1.DeviceChangedPayload{}
	require.NoError(t, de.GetPayload().UnmarshalTo(cp))
	assert.Equal(t, devicev1.DeviceChangedPayload_CHANGE_CREATED, cp.GetChange())
	assert.Equal(t, deviceID.String(), cp.GetDeviceId())

	// 信封加密：DEK 写入 tenant_data_key（独立连接池），密文绑定 AAD {租户, device, secret, 设备 ID}（D3）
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
	aad := crypto.AAD{TenantID: tenant.String(), Table: "device", Column: "secret", RowID: deviceID.String()}
	secret := crypto.RandomBase62(32)
	ct, ver, err := env.Encrypt(t.Context(), aad, []byte(secret))
	require.NoError(t, err)
	assert.Equal(t, uint32(1), ver, "首个 DEK 版本")
	other := aad
	other.RowID = idgen.New().String()
	_, err = env.Decrypt(t.Context(), other, ct)
	require.Error(t, err, "AAD 绑定设备 ID")
	pt, err := env.Decrypt(t.Context(), aad, ct)
	require.NoError(t, err)
	assert.Equal(t, secret, string(pt))
	var deks int
	require.NoError(t, d.App.InTx(db.WithTenant(t.Context(), tenant.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Raw("SELECT count(*) FROM tenant_data_key").Row().Scan(&deks)
	}))
	assert.Equal(t, 1, deks)
}
