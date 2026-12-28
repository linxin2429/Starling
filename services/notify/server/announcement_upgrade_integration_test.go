//go:build integration

package server

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/notify/conf"
)

// 在已执行原权限迁移且包含业务数据的实例上前滚，使用普通应用角色验证新旧约束。
func announcementUpgrade(t *testing.T, pg *testutil.Postgres) {
	t.Helper()
	ctx := t.Context()
	d := pg.NewDatabase(t)
	cfg := conf.DefaultConfig()
	cfg.Migrate.AppRole, cfg.Migrate.PlatformRole = d.AppRole(), d.PlatformRole()
	cfg.Migrate.DSN, cfg.Migrate.Password = d.MigratorDSN, d.Password
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUpTo, "20261227000900"}, io.Discard))
	cfg.DB.DSN, cfg.DB.Password = d.AppDSN, d.Password
	pool, err := db.Open(ctx, cfg.DB)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	tid, id, revision := idgen.New(), idgen.New(), idgen.New()
	tenant := db.WithTenant(ctx, tid.String())
	exec := func(query string, args ...any) error {
		return pool.InTx(tenant, func(ctx context.Context) error {
			return pool.Conn(ctx).Exec(query, args...).Error
		})
	}
	const work = `INSERT INTO notify_work
 (id,tenant_id,kind,object_id,due_at,generation,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,?,now(),0,now(),now(),'test','test')`
	require.NoError(t, exec(work, idgen.New(), tid, "resolve", idgen.New()))
	require.Error(t, exec(work, idgen.New(), tid, "activate", revision))
	require.NoError(t, exec(`INSERT INTO announcement
 (id,tenant_id,revision_id,all_users,start_at,end_at,created_at,updated_at,created_by,updated_by)
 VALUES(?,?,?,true,now(),now()+interval '1 hour',now(),now(),'test','test')`, id, tid, revision))
	require.NoError(t, RunMigrate(ctx, &cfg, []string{db.MigrateUp}, io.Discard))
	require.NoError(t, exec(work, idgen.New(), tid, "activate", revision))
	require.Error(t, exec(work, idgen.New(), tid, "unknown", idgen.New()))
	var retained bool
	require.NoError(t, pool.InTx(tenant, func(ctx context.Context) error {
		return pool.Conn(ctx).Raw(`SELECT EXISTS(
 SELECT 1 FROM announcement WHERE tenant_id=? AND id=? AND activated_at IS NULL)
 AND (SELECT count(*) FROM notify_work WHERE tenant_id=? AND kind IN ('resolve','activate'))=2
 AND (SELECT count(*) FROM pg_constraint WHERE convalidated AND
 conname IN ('ck_notify_work_kind','ck_announcement_activation'))=2`, tid, id, tid).Scan(&retained).Error
	}))
	require.True(t, retained)
	require.Error(t, exec("UPDATE announcement SET activated_at=end_at WHERE tenant_id=? AND id=?", tid, id))
	require.NoError(t, exec("UPDATE announcement SET activated_at=start_at WHERE tenant_id=? AND id=?", tid, id))
}
