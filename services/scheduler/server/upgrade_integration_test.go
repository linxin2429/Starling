//go:build integration

package server

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/conf"
)

func TestUpgradeFromOneShotSchema(t *testing.T) {
	ctx := t.Context()
	pg := deps.Postgres
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(ctx, pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })
	cfg := conf.Migration{App: app.DefaultConfig("scheduler")}
	cfg.Migrate.Config = db.DefaultMigrateConfig("scheduler")
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Migrate.DSN, cfg.Migrate.Password = d.MigratorDSN, d.Password
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUpTo, "20261224161002"}, io.Discard))
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateRedo}, io.Discard))
	id, tenant := idgen.New(), idgen.New()
	_, err = admin.Exec(ctx, `INSERT INTO timer
		(id,tenant_id,owner,kind,timer_key,shard,version,state,fire_id,fire_at,scheduled_at,created_by,updated_by)
		VALUES ($1,$2,'processor','debounce','legacy',0,9,'pending',$3,now(),now(),'system:processor','system:processor')`,
		id, tenant, idgen.New())
	require.NoError(t, err)
	// 登记回执表已删除。逐步回退须先恢复空表及原有授权，再由更早的迁移删除。
	receipts := func() (exists, granted bool) {
		require.NoError(t, admin.QueryRow(ctx, `SELECT to_regclass('timer_receipt') IS NOT NULL,
			COALESCE(has_column_privilege($1, to_regclass('timer_receipt'), 'expires_at', 'SELECT')
			  AND NOT has_column_privilege($1, to_regclass('timer_receipt'), 'digest', 'SELECT'), false)`,
			d.PlatformRole()).Scan(&exists, &granted))
		return exists, granted
	}
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUp}, io.Discard))
	exists, _ := receipts()
	require.False(t, exists)
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateDown}, io.Discard))
	exists, granted := receipts()
	require.True(t, exists && granted)
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateDownTo, "20261224161002"}, io.Discard))
	var output bytes.Buffer
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUp}, &output))
	require.Contains(t, output.String(), "future=3")
	output.Reset()
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateRedo}, &output))
	require.Contains(t, output.String(), "future=3")
	var version int64
	require.NoError(t, admin.QueryRow(ctx, "SELECT version FROM timer WHERE id=$1 AND tenant_id=$2", id, tenant).Scan(&version))
	require.EqualValues(t, 9, version)
	var keys int
	require.NoError(t, admin.QueryRow(ctx, `SELECT count(id) FROM cron_schedule`).Scan(&keys))
	require.Zero(t, keys)
	_, err = admin.Exec(ctx, "SELECT pg_advisory_lock(20261227051126)")
	require.NoError(t, err)
	require.ErrorContains(t, RunMigrate(ctx, &cfg, []string{"partitions"}, io.Discard), "已有迁移")
	_, err = admin.Exec(ctx, "SELECT pg_advisory_unlock(20261227051126)")
	require.NoError(t, err)
	require.NoError(t, RunMigrate(ctx, &cfg, []string{"partitions"}, io.Discard))
}
