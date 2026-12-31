//go:build integration

package data_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/iam/internal/data/migrations"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

func TestIAMExpansionTenantIsolation(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	tenant := idgen.NewString()
	pkgtest.CheckTenantIsolation(t, pkgtest.TenantIsolation{
		TenantID: tenant, App: d.App, Owner: d.Migrator, Platform: d.Platform, Now: testNow,
		Tables: map[string]pkgtest.TenantRow{
			"user_mfa":          {},
			"identity_provider": {"type": "'oidc'"},
			"user_identity":     {},
			"resource_grant": {
				"subject_type": "'user'", "resource_type": "'device.iot/DeviceGroup'",
				"resource_name": "'deviceGroups/' || $id::text", "actions": "ARRAY['read']",
			},
			"iam_task":        {"state": "'queued'"},
			"user_import_row": {"state": "'pending'"},
			"log_seal":        {"log_kind": "'audit'", "window_start": "date_trunc('hour',$now)"},
			"log_archive":     {"table_name": "'audit_log'", "partition_month": "'202611'"},
		},
	})

	for _, table := range []string{"log_seal", db.PartitionName("log_seal", testNow), "seal_manifest"} {
		for _, action := range []string{"DELETE FROM " + table, "TRUNCATE " + table, "UPDATE " + table + " SET id=id"} {
			err := d.App.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
				return d.App.Conn(ctx).Exec(action).Error
			})
			require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), action)
		}
	}
	require.NoError(t, d.App.Conn(t.Context()).Exec("UPDATE seal_manifest SET verified_at=now()").Error)
	err := d.App.Conn(t.Context()).Exec("UPDATE seal_manifest SET sha256=sha256").Error
	require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err))
	for _, table := range []string{"seal_manifest", "platform_stat"} {
		err = d.Platform.Conn(t.Context()).Exec("SELECT id FROM " + table).Error
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err))
	}
}

func TestIAMExpansionTextLimits(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	key := strings.Repeat("数", 341) + "a" // 1024 字节
	for _, tc := range []struct {
		name, query, max string
	}{
		{
			"导入用户名", `INSERT INTO user_import_row
 (id, tenant_id, task_id, line_no, username, payload_cipher, key_version, state, created_by, updated_by)
 VALUES (?, current_setting('app.tenant_id')::uuid, current_setting('app.tenant_id')::uuid, 1, ?, 'x', 1, 'invalid', 's', 's')`,
			strings.Repeat("名", 128),
		},
		{"日志归档对象键", `INSERT INTO log_archive
 (id, tenant_id, table_name, partition_month, object_key, row_count, size_bytes, sha256, completed_at,
  expire_at, created_by, updated_by) VALUES (?, current_setting('app.tenant_id')::uuid, 'audit_log', '202611',
  ?, 1, 1, decode(repeat('ab', 32),'hex'), now(), now()+interval '1 day', 's', 's')`, key},
		{"封口清单对象键", `INSERT INTO seal_manifest
 (id, window_start, object_key, sha256, entry_count, retain_until, created_by, updated_by)
 VALUES (?, now(), ?, decode(repeat('ab', 32),'hex'), 1, now()+interval '1 day', 's', 's')`, key},
	} {
		t.Run(tc.name, func(t *testing.T) {
			write := func(value string) error {
				return d.App.InTx(db.WithTenant(t.Context(), idgen.NewString()), func(ctx context.Context) error {
					return d.App.Conn(ctx).Exec(tc.query, idgen.New(), value).Error
				})
			}
			require.Equal(t, db.SQLStateCheckViolation, db.SQLState(write(tc.max+"x")))
			require.NoError(t, write(tc.max))
			if tc.max == key {
				require.Equal(t, db.SQLStateCheckViolation, db.SQLState(write("")))
			}
		})
	}
}

func expansionMigrator(t *testing.T, d *testutil.DB) *db.Migrator {
	t.Helper()
	roles, err := migrations.GoMigrations(d.Roles)
	require.NoError(t, err)
	cfg := testutil.Config(d.Database.MigratorDSN, d.Database.Password, func(c *db.Config) {
		c.MaxConns = 2
	})
	m, err := db.OpenMigrator(cfg, migrations.FS, db.WithGoMigrations(roles...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })
	return m
}

// TestIAMExpansionUpgrade 保留旧分区及真实行，验证扩展后的默认值和 N-1 写入方式。
func TestIAMExpansionUpgrade(t *testing.T) {
	d := testutil.NewDB(t, pg, clock.NewFake(testNow))
	m := expansionMigrator(t, d)
	ctx := t.Context()
	require.NoError(t, m.Run(ctx, []string{db.MigrateDownTo, "20261227052301"}))
	tenant := d.CreateTenant(t, testutil.TenantSpec{})
	writeOld := func() {
		t.Helper()
		require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
			for _, table := range []string{"role_binding", "session"} {
				if err := insertRow(ctx, d, table, idgen.New(), tenant); err != nil {
					return err
				}
			}
			if err := d.App.Conn(ctx).Exec(`INSERT INTO login_log
 (id, created_at, tenant_id, username, event, result, created_by, updated_by)
 VALUES (?, ?, ?, 'login', 'login', 'succeeded', 'system:test', 'system:test')`, idgen.New(), testNow, tenant).Error; err != nil {
				return err
			}
			return d.App.Conn(ctx).Exec(`INSERT INTO audit_log
 (id, created_at, tenant_id, received_at, source, actor_type, actor_id, action, resource_type, result, created_by, updated_by)
 VALUES (?, ?, ?, ?, 'iam', 'user', 'u', 'created', 't', 'succeeded', 'system:test', 'system:test')`,
				idgen.New(), testNow, tenant, testNow).Error
		}))
	}
	writeOld()
	require.NoError(t, m.Run(ctx, []string{db.MigrateUpTo, "20261231061605"}))
	interruptBuild(t, d, tenant, "role_binding", "idx_role_binding_source", `CREATE INDEX CONCURRENTLY
 idx_role_binding_source ON role_binding (tenant_id, source_provider_id) WHERE source_provider_id IS NOT NULL`)
	require.NoError(t, m.Run(ctx, []string{db.MigrateUpTo, "20261231061607"}))
	// 第一张分区已建成但未挂载，第二张因在途写入留下 INVALID 索引。
	require.NoError(t, d.Migrator.Conn(ctx).Exec(`CREATE INDEX CONCURRENTLY idx_audit_log_p202611_tenant_id_received_at_id
 ON audit_log_p202611 (tenant_id, received_at, id)`).Error)
	interruptBuild(t, d, tenant, "audit_log_p202612", "idx_audit_log_p202612_tenant_id_received_at_id",
		`CREATE INDEX CONCURRENTLY idx_audit_log_p202612_tenant_id_received_at_id ON audit_log_p202612 (tenant_id, received_at, id)`)
	for range 2 {
		require.NoError(t, m.Run(ctx, []string{db.MigrateUp}))
	}
	writeOld()
	checkExpandedValues(t, d, tenant)

	// 同名的其他索引不能冒充成功，也不能被自动清理。由操作者排除冲突后可从上一个版本继续。
	require.NoError(t, m.Run(ctx, []string{db.MigrateDownTo, "20261231061607"}))
	require.NoError(t, d.Migrator.Conn(ctx).Exec("DROP INDEX idx_role_binding_source").Error)
	require.NoError(t, d.Migrator.Conn(ctx).Exec("CREATE INDEX idx_role_binding_source ON role_binding (id)").Error)
	require.ErrorContains(t, m.Run(ctx, []string{db.MigrateUp}), "idx_role_binding_source")
	require.NoError(t, d.Migrator.Conn(ctx).Exec("DROP INDEX idx_role_binding_source").Error)
	require.NoError(t, m.Run(ctx, []string{db.MigrateUp}))
	checkExpandedValues(t, d, tenant)
}

// 列名相同不代表索引用途相同。错误定义既不能让迁移通过，也不能作为中断残留自动删除。
func TestIAMExpansionIndexConflicts(t *testing.T) {
	const (
		role    = "idx_role_binding_source"
		audit   = "idx_audit_log_p202611_tenant_id_received_at_id"
		partial = " WHERE source_provider_id IS NOT NULL"
	)
	for _, tc := range []struct {
		name, table, index, columns string
		interrupted                 bool
	}{
		{"不同方法", "role_binding", role, "USING brin (tenant_id, source_provider_id)" + partial, false},
		{"包含列不参与排序", "role_binding", role, "(tenant_id) INCLUDE (source_provider_id)" + partial, false},
		{"次序不同", "role_binding", role, "(source_provider_id, tenant_id)" + partial, false},
		{"不同方向", "role_binding", role, "(tenant_id, source_provider_id DESC)" + partial, false},
		{"非默认空值顺序", "role_binding", role, "(tenant_id NULLS FIRST, source_provider_id)" + partial, true},
		{"分区索引方法不同", "audit_log_p202611", audit, "USING brin (tenant_id, received_at, id)", true},
		{"分区索引包含列", "audit_log_p202611", audit, "(tenant_id, received_at) INCLUDE (id)", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			d := testutil.NewDB(t, pg, clock.NewFake(testNow))
			m := expansionMigrator(t, d)
			require.NoError(t, m.Run(ctx, []string{db.MigrateDownTo, "20261231061605"}))
			require.NoError(t, m.Run(ctx, []string{db.MigrateUpTo, "20261231061607"}))
			if tc.index == role {
				require.NoError(t, d.Migrator.Conn(ctx).Exec("DROP INDEX "+role).Error)
			}
			ddl := "CREATE INDEX CONCURRENTLY " + tc.index + " ON " + tc.table + " " + tc.columns
			if tc.interrupted {
				interruptBuild(t, d, idgen.New(), tc.table, tc.index, ddl)
			} else {
				require.NoError(t, d.Migrator.Conn(ctx).Exec(ddl).Error)
			}
			readID := func() int64 {
				var oid int64
				require.NoError(t, d.Migrator.Conn(ctx).Raw("SELECT ?::regclass::oid::bigint", tc.index).Row().Scan(&oid))
				return oid
			}
			before := readID()
			err := m.Run(ctx, []string{db.MigrateUp})
			require.Equal(t, before, readID(), "不能移除或替换其他定义的索引")
			require.ErrorContains(t, err, tc.index)
		})
	}
}

// PostgreSQL 登记并发索引后等待旧写者，锁超时会留下真实的 INVALID 目录项。
func interruptBuild(t *testing.T, d *testutil.DB, tenant uuid.UUID, table, index, ddl string) {
	t.Helper()
	ctx := t.Context()
	cfg := testutil.Config(d.Database.MigratorDSN, d.Database.Password, func(c *db.Config) {
		c.LockTimeout = 200 * time.Millisecond
	})
	builder, err := db.Open(ctx, cfg)
	require.NoError(t, err)
	defer builder.Close()
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		if err := d.App.Conn(ctx).Exec("LOCK TABLE " + table + " IN ROW EXCLUSIVE MODE").Error; err != nil {
			return err
		}
		buildErr := builder.Conn(ctx).Exec(ddl).Error
		require.Equal(t, db.SQLStateLockNotAvailable, db.SQLState(buildErr))
		return nil
	}))
	var valid bool
	require.NoError(t, d.Migrator.Conn(ctx).Raw("SELECT indisvalid FROM pg_index WHERE indexrelid=?::regclass",
		index).Row().Scan(&valid))
	require.False(t, valid)
}

func checkExpandedValues(t *testing.T, d *testutil.DB, tenant uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	var ok bool
	require.NoError(t, d.App.Conn(ctx).Raw(`SELECT quota_overrides='{}'::jsonb AND delete_time IS NULL
 AND purge_time IS NULL AND state='active' FROM tenant WHERE id=?`, tenant).Row().Scan(&ok))
	require.True(t, ok)
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		for _, query := range []string{
			"SELECT count(*)=1 FROM tenant_setting WHERE tenant_id=? AND resource_grant_version=0",
			"SELECT count(*)=2 FROM role_binding WHERE tenant_id=? AND source_provider_id IS NULL",
			"SELECT count(*)=2 FROM session WHERE tenant_id=? AND identity_provider_id IS NULL",
			"SELECT count(*)=2 FROM login_log WHERE tenant_id=? AND provider_id IS NULL",
			"SELECT count(*)=2 FROM audit_log WHERE tenant_id=? AND repeat_count=1",
		} {
			if err := d.App.Conn(ctx).Raw(query, tenant).Row().Scan(&ok); err != nil {
				return err
			}
			require.True(t, ok, query)
		}
		return nil
	}))
	var n int
	require.NoError(t, d.Migrator.Conn(ctx).Raw(`SELECT count(*) FROM pg_inherits h
 JOIN pg_index i ON i.indexrelid=h.inhrelid JOIN pg_index p ON p.indexrelid=h.inhparent
 WHERE h.inhparent='idx_audit_log_tenant_id_received_at_id'::regclass AND i.indisvalid AND p.indisvalid`).Row().Scan(&n))
	require.Equal(t, 4, n)
	require.NoError(t, d.Migrator.Conn(ctx).Raw(`SELECT indisvalid AND indpred IS NOT NULL AND indnatts=2
 FROM pg_index WHERE indexrelid='idx_role_binding_source'::regclass`).Row().Scan(&ok))
	require.True(t, ok)
	require.NoError(t, d.Migrator.Conn(ctx).Raw(`SELECT count(*) FROM pg_constraint WHERE convalidated
 AND conrelid IN ('tenant'::regclass,'tenant_setting'::regclass,'audit_log'::regclass,'login_log'::regclass)
 AND conname IN ('ck_tenant_state','ck_tenant_quota_overrides','ck_tenant_setting_resource_grant_version',
                 'ck_audit_log_repeat_count','ck_login_log_event')`).Row().Scan(&n))
	require.Equal(t, 5, n)
}
