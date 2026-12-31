//go:build integration

package data

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/command/internal/data/migrations"
	"github.com/linxin2429/Starling/services/command/internal/testutil"
)

func checkJobStorage(t *testing.T, pg *pkgtest.Postgres) {
	// 用独立库前推数月，验证持续型任务与分区共存，不影响指令用例。
	start := time.Date(2028, time.February, 1, 0, 0, 0, 0, time.UTC)
	clk := clock.NewFake(start)
	d := testutil.NewDB(t, pg, clk)
	tenant, job := idgen.New(), idgen.NewV7At(start)
	key := "'" + job.String() + "'::uuid"
	pkgtest.CheckTenantIsolation(t, pkgtest.TenantIsolation{
		App: d.App, Owner: d.Migrator, Platform: d.Platform, TenantID: tenant.String(), Now: start,
		Tables: map[string]pkgtest.TenantRow{
			"job": {
				"id": key, "type": "'message'", "purpose": "'deploy'", "operation_json": "'{}'",
				"target_kind": "'filter'", "selection": "'continuous'", "authorizer_type": "'user'",
				"required_permissions": "ARRAY['command:job:create']", "window_time_zone": "''",
				"execution_timeout_seconds": "60", "state": "'running'", "module": "''", "pause_reason": "''",
				"error_reason": "''", "next_run_at": "$now",
			},
			"job_execution": {
				"job_id": key, "state": "'waiting'", "created_by": "'system:command'", "updated_by": "'system:command'",
			},
			"job_progress":      {"job_id": key, "waiting_count": "-1"},
			"job_target_upload": {"expire_at": "$now + interval '7 days'"},
		},
		PlatformColumns: map[string]string{
			"job":               "id, tenant_id, state, next_run_at, finished_at, created_at, selection",
			"job_target_upload": "id, tenant_id, expire_at",
		},
	})
	ctx := db.WithTenant(t.Context(), tenant.String())
	checkJobConstraints(ctx, t, d.App)
	checkJobPlans(ctx, t, d, job, start)
	checkSchedulePlans(ctx, t, d, job)
	checkJobDetach(t, d, tenant, start, clk)
}

func jobExec(ctx context.Context, app *db.DB, query string, args ...any) error {
	return app.InTx(ctx, func(ctx context.Context) error {
		return app.Conn(ctx).Exec(query, args...).Error
	})
}

func checkJobConstraints(ctx context.Context, t *testing.T, app *db.DB) {
	t.Helper()
	for _, stmt := range []string{
		"UPDATE job SET created_at=created_at+interval '1 microsecond'",
		"UPDATE job SET authorizer_type='app'",
		"UPDATE job SET window_start_minute=0",
		"UPDATE job SET rate_per_minute=10001",
		"UPDATE job SET failure_threshold_percent=0",
		"UPDATE job SET target_kind='csv'",
		"UPDATE job_execution SET job_created_at=job_created_at+interval '1 month'",
		"UPDATE job_execution SET progress=101",
		"UPDATE job_execution SET status_details_json='[]'",
		"UPDATE job_execution SET status_details_json=json_build_object('x',repeat('a',4096))::text",
		"UPDATE job_progress SET shard=16",
		"UPDATE job_target_upload SET size_bytes=33554433",
	} {
		require.Equal(t, db.SQLStateCheckViolation, db.SQLState(jobExec(ctx, app, stmt)), stmt)
	}
	const detail = `{"x":"\u0000","n":1e4000}`
	require.NoError(t, jobExec(ctx, app, "UPDATE job_execution SET status_details_json=?", detail))
	require.NoError(t, app.InTx(ctx, func(ctx context.Context) error {
		var got string
		if err := app.Conn(ctx).Raw("SELECT status_details_json FROM job_execution").Row().Scan(&got); err != nil {
			return err
		}
		require.Equal(t, detail, got)
		return nil
	}))
	const duplicate = `INSERT INTO job_execution
 (id,tenant_id,job_id,job_created_at,device_id,product_id,device_name,state,error_reason,attempt,
 release_tries,deferred_count,evaluation_round,delivery_unconfirmed,progress,created_at,updated_at,created_by,updated_by)
 SELECT ?,tenant_id,job_id,job_created_at,device_id,product_id,device_name,state,error_reason,attempt,
 release_tries,deferred_count,evaluation_round,delivery_unconfirmed,progress,created_at,updated_at,created_by,updated_by
 FROM job_execution`
	require.Equal(t, db.SQLStateUniqueViolation, db.SQLState(jobExec(ctx, app, duplicate, idgen.New())))
}

// 用积压数据检查真实账号下的选取、逐设备翻页和唤醒，不能禁用顺序扫描。
func checkJobPlans(ctx context.Context, t *testing.T, d *testutil.DB, job uuid.UUID, start time.Time) {
	t.Helper()
	const backlog = `INSERT INTO job_execution
 (id,tenant_id,job_id,job_created_at,device_id,product_id,device_name,state,error_reason,attempt,
 release_tries,deferred_count,evaluation_round,delivery_unconfirmed,progress,created_at,updated_at,created_by,updated_by,next_at)
 SELECT md5('exec-'||i)::uuid,tenant_id,id,created_at,md5('device-'||i)::uuid,authorizer_id,'d'||i,
 CASE WHEN i=1 THEN 'retrying' ELSE 'ready' END,'',1,0,0,0,false,0,created_at,updated_at,
 'system:command','system:command',start_at
 FROM job CROSS JOIN generate_series(1,10000) AS i`
	require.NoError(t, jobExec(ctx, d.App, backlog))
	require.NoError(t, d.Migrator.Conn(ctx).Exec("ANALYZE job_execution").Error)
	require.NoError(t, d.App.InTx(ctx, func(ctx context.Context) error {
		tx := d.App.Conn(ctx)
		active := db.PartitionName("job_execution", start)
		const ready = `SELECT id FROM job_execution WHERE job_created_at=? AND job_id=?
 AND state='retrying' AND next_at<=? ORDER BY next_at,id LIMIT 200`
		const devices = `SELECT id FROM job_execution WHERE job_created_at=? AND job_id=?
 AND device_id>? ORDER BY device_id LIMIT 20`
		const wake = `SELECT id FROM job_execution WHERE tenant_id=current_setting('app.tenant_id')::uuid
 AND device_id=md5('device-1')::uuid AND state IN ('waiting','ready','retrying','releasing','in_progress')`
		checkExecutionIndex(t, tx, active, "idx_job_execution_job_id_state_next_at_id", ready, start, job, start)
		checkExecutionIndex(t, tx, active, "uk_job_execution_job_id_device_id", devices, start, job, uuid.Nil)
		checkExecutionIndex(t, tx, active, "idx_job_execution_tenant_id_device_id_open", wake)
		return nil
	}, db.ReadOnly()))
}

func checkExecutionIndex(t *testing.T, tx *gorm.DB, table, index, query string, args ...any) {
	t.Helper()
	var physical string
	require.NoError(t, tx.Raw(`SELECT i.inhrelid::regclass::text FROM pg_inherits i
 JOIN pg_index idx ON idx.indexrelid=i.inhrelid WHERE i.inhparent=?::regclass AND idx.indrelid=?::regclass`,
		index, table).Row().Scan(&physical))
	plan := checkJobIndex(t, tx, physical, query, args...)
	if len(args) != 0 {
		require.NotContains(t, plan, "Append")
		require.NotContains(t, plan, "Sort")
	}
}

func checkJobIndex(t *testing.T, tx *gorm.DB, index, query string, args ...any) string {
	t.Helper()
	var lines []string
	require.NoError(t, tx.Raw("EXPLAIN (ANALYZE, BUFFERS) "+query, args...).Scan(&lines).Error)
	plan := strings.Join(lines, "\n")
	t.Log(plan)
	require.Contains(t, plan, index)
	return plan
}

func checkSchedulePlans(ctx context.Context, t *testing.T, d *testutil.DB, job uuid.UUID) {
	t.Helper()
	// 任务和上传积压时，平台循环都只需按时间取少量候选。通过同一毫秒内不同的任务模拟长列表。
	const jobs = `INSERT INTO job
 (id,tenant_id,display_name,type,purpose,module,operation_json,target_kind,target_json,selection,
 authorizer_type,authorizer_id,required_permissions,scope_json,start_at,window_time_zone,rate_per_minute,
 max_in_flight,max_in_flight_per_gateway,execution_timeout_seconds,max_retries,failure_threshold_percent,
 min_finished,state,pause_reason,error_reason,cancel_force,revision,stage_index,evaluation_round,rescan_requested,
 excluded_count,next_run_at,created_at,updated_at,created_by,updated_by)
 SELECT overlay(id::text placing lpad(to_hex(i),12,'0') from 25 for 12)::uuid,
 tenant_id,display_name,type,purpose,module,operation_json,target_kind,target_json,selection,
 authorizer_type,authorizer_id,required_permissions,scope_json,start_at,window_time_zone,rate_per_minute,
 max_in_flight,max_in_flight_per_gateway,execution_timeout_seconds,max_retries,failure_threshold_percent,
 min_finished,state,pause_reason,error_reason,cancel_force,revision,stage_index,evaluation_round,rescan_requested,
 excluded_count,start_at + i * interval '1 minute',created_at,updated_at,created_by,updated_by
 FROM job CROSS JOIN generate_series(1,2048) AS i WHERE id=?`
	require.NoError(t, jobExec(ctx, d.App, jobs, job))
	for _, op := range []struct {
		kind, module, unique string
	}{
		{"config_push", "", "uk_job_config_push_open"},
		{"ota_upgrade", "default", "uk_job_continuous_ota"},
	} {
		const conflict = `UPDATE job SET type=?,module=?,product_id=?,reference_id=? WHERE finished_at IS NULL`
		err := jobExec(ctx, d.App, conflict, op.kind, op.module, idgen.New(), idgen.New())
		require.True(t, db.IsUniqueViolation(err, op.unique), "%v", err)
	}
	const uploads = `INSERT INTO job_target_upload
 (id,tenant_id,object_key,size_bytes,expire_at,created_at,updated_at,created_by,updated_by)
 SELECT id, tenant_id,id::text,1,next_run_at + interval '7 days',created_at,updated_at,created_by,updated_by FROM job`
	require.NoError(t, jobExec(ctx, d.App, uploads))
	require.NoError(t, d.Migrator.Conn(ctx).Exec("ANALYZE job, job_target_upload").Error)
	require.NoError(t, d.Platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		tx := d.Platform.Conn(ctx)
		checkJobIndex(t, tx, "idx_job_next_run_at_id",
			"SELECT id,tenant_id FROM job WHERE next_run_at IS NOT NULL ORDER BY next_run_at,id LIMIT 20")
		checkJobIndex(t, tx, "idx_job_target_upload_expire_at_id",
			"SELECT id,tenant_id FROM job_target_upload ORDER BY expire_at,id LIMIT 20")
		return nil
	}, db.ReadOnly()))
}

func checkJobDetach(t *testing.T, d *testutil.DB, tenant uuid.UUID, start time.Time, clk *clock.Fake) {
	t.Helper()
	ctx := t.Context()
	tenantCtx := db.WithTenant(ctx, tenant.String())
	specs := migrations.PartitionSpecs(d.Roles, 30*24*time.Hour, 90*24*time.Hour, d.Platform)
	pm, err := db.NewPartman(d.Migrator, specs, db.WithPartmanClock(clk))
	require.NoError(t, err)
	check := func(want bool) {
		t.Helper()
		reports, err := pm.Maintain(ctx)
		require.NoError(t, err)
		require.Equal(t, want, len(reports[2].Dropped) != 0)
		var exists bool
		require.NoError(t, d.Migrator.Conn(ctx).Raw("SELECT to_regclass(?) IS NOT NULL",
			db.PartitionName("job_execution", start)).Row().Scan(&exists))
		require.Equal(t, !want, exists)
	}
	clk.Advance(start.AddDate(0, 1, 0).Add(90 * 24 * time.Hour).Sub(start))
	// 缺少平台读取权限时不能把空的租户视图当作整月无任务。
	denied := migrations.PartitionSpecs(d.Roles, 30*24*time.Hour, 90*24*time.Hour, d.App)
	safe, err := denied[2].BeforeDetach(ctx, start, start.AddDate(0, 1, 0))
	require.ErrorIs(t, err, db.ErrPlatformNotAllowed)
	require.False(t, safe)
	wrongConfig := testutil.Config(d.Database.AppDSN, d.Database.Password, func(c *db.Config) { c.AllowPlatform = true })
	wrongPool, err := db.Open(ctx, wrongConfig, db.WithName("wrong-role"))
	require.NoError(t, err)
	t.Cleanup(wrongPool.Close)
	wrongRole := migrations.PartitionSpecs(d.Roles, 30*24*time.Hour, 90*24*time.Hour, wrongPool)
	safe, err = wrongRole[2].BeforeDetach(ctx, start, start.AddDate(0, 1, 0))
	require.False(t, safe)
	require.ErrorContains(t, err, "平台角色")
	check(false)
	require.NoError(t, jobExec(tenantCtx, d.App, "UPDATE job SET state='completed',finished_at=?,next_run_at=NULL", clk.Now()))
	check(false)
	require.NoError(t, jobExec(tenantCtx, d.App, "DELETE FROM job"))
	check(true)
}
