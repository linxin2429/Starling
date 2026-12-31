//go:build integration

package pg_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

// TestReaderPermissions 复现 pginit 给只读登录的默认 SELECT，验证增量权限迁移的最终效果。
func TestReaderPermissions(t *testing.T) {
	ctx := t.Context()
	server, err := pkgtest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	d := server.NewDatabase(t)
	admin, err := pgx.Connect(ctx, server.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	defer func() { assert.NoError(t, admin.Close(ctx)) }()
	_, err = admin.Exec(ctx, "CREATE ROLE data_ro NOBYPASSRLS; CREATE ROLE "+pgx.Identifier{d.Name + "_writer"}.Sanitize()+
		" NOBYPASSRLS; ALTER DEFAULT PRIVILEGES FOR ROLE "+pgx.Identifier{d.MigratorRole()}.Sanitize()+
		" IN SCHEMA public GRANT SELECT ON TABLES TO data_ro")
	require.NoError(t, err)
	roles := testutil.Migrate(t, d)
	testutil.Migrate(t, d)

	const access = `SELECT has_any_column_privilege($1::name,$2::regclass,'SELECT,INSERT,UPDATE,REFERENCES')
		OR has_table_privilege($1::name,$2::regclass,'DELETE,TRUNCATE')`
	for _, table := range []string{
		"ingest_health", "ingest_progress", "ingest_bitmap", "ingest_checkpoint",
		"ingest_plan_gc", "ingest_recovery_audit", "ingest_retired_epoch",
		"telemetry_reader", "telemetry_open", "telemetry_member",
	} {
		for _, role := range []string{"data_ro", roles.Platform} {
			var exposed bool
			require.NoError(t, admin.QueryRow(ctx, access, role, table).Scan(&exposed))
			assert.False(t, exposed, "%s 不应访问 %s", role, table)
		}
	}
	var normal bool
	require.NoError(t, admin.QueryRow(ctx, "SELECT has_table_privilege('data_ro','data_task','SELECT')").Scan(&normal))
	assert.True(t, normal, "租户表的只读策略应保留")
	var columns []string
	const query = `SELECT array_agg(attname::text ORDER BY attname::text COLLATE "C") FROM pg_attribute
		WHERE attrelid='public.data_task'::regclass AND attnum>0 AND NOT attisdropped
		AND has_column_privilege($1::name,attrelid,attnum,'SELECT')`
	require.NoError(t, admin.QueryRow(ctx, query, roles.Platform).Scan(&columns))
	assert.Equal(t, []string{"end_time", "id", "progress_time", "state", "tenant_id"}, columns)
}
