//go:build integration

package migrations

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func TestOTAMigrations(t *testing.T) {
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	d := pg.NewDatabase(t)
	gm, err := GoMigrations(Roles{App: d.AppRole(), Platform: d.PlatformRole()})
	require.NoError(t, err)
	cfg := db.DefaultMigrateConfig("ota-it")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	m, err := db.OpenMigrator(cfg, FS, db.WithGoMigrations(gm...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.Close()) })
	for _, cmd := range []string{db.MigrateUp, db.MigrateUp, db.MigrateReset, db.MigrateUp} {
		require.NoError(t, m.Run(t.Context(), []string{cmd}), cmd)
	}

	open := func(dsn string) *db.DB {
		c := db.DefaultConfig("ota-it")
		c.DSN, c.Password, c.AllowPlatform = dsn, d.Password, dsn == d.PlatformDSN
		pool, err := db.Open(t.Context(), c)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return pool
	}
	tenant := idgen.NewString()
	app, owner, platform := open(d.AppDSN), open(d.MigratorDSN), open(d.PlatformDSN)
	testutil.CheckTenantIsolation(t, testutil.TenantIsolation{
		App: app, Owner: owner, Platform: platform, TenantID: tenant,
		Tables: map[string]testutil.TenantRow{
			"ota_package": {
				"product_key": "'abcdefgh'", "state": "'uploading'", "sign_method": "'sha256'", "sign_key_id": "'k1'",
			},
			"ota_job":           {"purpose": "'deploy'"},
			"ota_device_module": {"version": "'1.0'"},
			"ota_tenant_usage":  {},
			"ota_task":          {"kind": "'verify'", "state": "'queued'"},
		},
		PlatformColumns: map[string]string{
			"ota_package":       "tenant_id,id,object_sweep_at,deleted_at",
			"ota_job":           "tenant_id,id,release_pending,ended_at,state",
			"ota_device_module": "tenant_id,id,report_due_at,job_id",
			"ota_tenant_usage":  "tenant_id,firmware_storage_bytes",
			"ota_task":          "tenant_id,id,state,end_time,progress_time",
		},
	})

	var onlyOutbox bool
	require.NoError(t, owner.Conn(t.Context()).Raw(
		"SELECT to_regclass('mq_outbox') IS NOT NULL AND to_regclass('mq_inbox') IS NULL",
	).Row().Scan(&onlyOutbox))
	require.True(t, onlyOutbox)
	for _, stmt := range []string{
		"DELETE FROM ota_device_module", "TRUNCATE ota_device_module", "TRUNCATE ota_job", "TRUNCATE ota_package",
		"UPDATE ota_package SET product_id=id", "UPDATE ota_package SET version='other'",
	} {
		err := execute(t, app, tenant, stmt)
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), "%s: %v", stmt, err)
	}
	require.Equal(t, db.SQLStateInsufficientPriv,
		db.SQLState(platform.Conn(t.Context()).Exec("SELECT id FROM mq_outbox").Error))
	checkInvalidRows(t, owner, tenant)
	checkJobAndModule(t, app, tenant)
	checkPackage(t, app, tenant)
}

func execute(t *testing.T, pool *db.DB, tenant, sql string) error {
	t.Helper()
	return pool.InTx(db.WithTenant(t.Context(), tenant), func(ctx context.Context) error {
		res := pool.Conn(ctx).Exec(sql)
		if res.Error == nil {
			require.EqualValues(t, 1, res.RowsAffected, sql)
		}
		return res.Error
	})
}

func checkInvalidRows(t *testing.T, owner *db.DB, tenant string) {
	t.Helper()
	for _, stmt := range []string{
		"ota_package SET product_key='short'", "ota_package SET module='bad module'",
		"ota_package SET version='-1'", "ota_package SET version=repeat('1',65)",
		"ota_package SET base_version=version", "ota_package SET base_version='a b'",
		"ota_package SET size_bytes=1073741825", "ota_package SET sha256='x'",
		"ota_package SET sign_method='md5'", "ota_package SET sign_key_id=''",
		"ota_package SET platform_sign='x'", "ota_package SET state='checking'",
		"ota_package SET state='check_failed',check_task_id=id", "ota_package SET verified_at=now()",
		"ota_package SET state='unverified',check_task_id=id,md5=decode(repeat('ab',16),'hex')",
		"ota_job SET release_pending=true", "ota_job SET state='ended'", "ota_job SET purpose='custom'",
		"ota_job SET download_protocol='mqtt'", "ota_job SET url_ttl_seconds=3600",
		"ota_job SET download_protocol='https',url_ttl_seconds=601201", "ota_job SET ext_data='[]'",
		"ota_job SET download_protocol='mqtt',url_ttl_seconds=3599",
		"ota_device_module SET module='x/y'", "ota_device_module SET version='a b'",
		"ota_device_module SET phase='prepared',job_id=id", "ota_device_module SET attempt=1",
		"ota_device_module SET outcome='failed'", "ota_device_module SET report_due_at=now()",
		"ota_device_module SET error_detail=repeat('字',86)", "ota_device_module SET step=50",
		"ota_tenant_usage SET firmware_storage_bytes=-1", "ota_tenant_usage SET package_count=1001",
	} {
		err := execute(t, owner, tenant, "UPDATE "+stmt)
		require.Equal(t, db.SQLStateCheckViolation, db.SQLState(err), "%s: %v", stmt, err)
	}
}

func checkJobAndModule(t *testing.T, app *db.DB, tenant string) {
	t.Helper()
	for _, stmt := range []string{
		"UPDATE ota_job SET download_protocol='mqtt',url_ttl_seconds=3600",
		"UPDATE ota_job SET state='ended',ended_at=now(),release_pending=true",
		"UPDATE ota_tenant_usage SET package_count=1000,firmware_storage_bytes=1073741824",
		"UPDATE ota_device_module SET phase='prepared', job_id=id, execution_id=id, package_id=id, attempt=1," +
			"source_version=version, target_version='1.1', is_diff=false, prepared_at=now(),deadline_at=now()",
		"UPDATE ota_device_module SET phase='upgrading',started_at=now(),step=100,step_epoch=1,step_time=now()," +
			"step_mid=id,report_version=1,report_due_at=now()",
	} {
		require.NoError(t, execute(t, app, tenant, stmt))
	}
	for _, invalid := range []string{
		"step=0", "step=-5", "step=-1", "step_mid=NULL", "job_id=NULL", "phase='settled'", "attempt=0", "attempt=7",
	} {
		err := execute(t, app, tenant, "UPDATE ota_device_module SET "+invalid)
		require.Equal(t, db.SQLStateCheckViolation, db.SQLState(err), "%s: %v", invalid, err)
	}
	require.NoError(t, execute(t, app, tenant, "UPDATE ota_device_module SET phase='settled',settled_at=now(),"+
		"outcome='failed',error_reason='VERSION_NOT_APPLIED',report_version=2"))
}

func checkPackage(t *testing.T, app *db.DB, tenant string) {
	t.Helper()
	const duplicate = "INSERT INTO ota_package (id,tenant_id,product_id,product_key,module,version,size_bytes," +
		"sha256,sign_method,state,upload_expire_at,created_by,updated_by) SELECT product_id,tenant_id,product_id," +
		"product_key,module,version,size_bytes,sha256,'md5','uploading',upload_expire_at,created_by,updated_by " +
		"FROM ota_package"
	err := execute(t, app, tenant, duplicate)
	require.True(t, db.IsUniqueViolation(err, "uk_ota_package_identity"), "%v", err)
	for _, stmt := range []string{
		"UPDATE ota_package SET state='checking',check_task_id=id",
		"UPDATE ota_package SET state='unverified',md5=decode(repeat('ab',16),'hex')," +
			"platform_sign=decode(repeat('ab',64),'hex')",
		"UPDATE ota_package SET state='verified',verify_job_id=id,verified_at=now()",
		"UPDATE ota_package SET deleted_at=now()",
		duplicate,
		"UPDATE ota_package SET state='check_failed',check_task_id=id,check_error='DIGEST_MISMATCH' " +
			"WHERE deleted_at IS NULL",
	} {
		require.NoError(t, execute(t, app, tenant, stmt))
	}
}
