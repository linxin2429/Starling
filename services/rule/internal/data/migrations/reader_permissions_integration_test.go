//go:build integration

package migrations_test

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// TestReaderPermissions 复现 initdb 给只读登录的默认 SELECT。读者位置跨租户且不启用 RLS，
// 只有规则求值账号可以按列读写。
func TestReaderPermissions(t *testing.T) {
	ctx := t.Context()
	server, err := testutil.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	d := server.NewDatabase(t)
	admin, err := pgx.Connect(ctx, server.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	defer func() { assert.NoError(t, admin.Close(ctx)) }()
	sink := d.Name + "_sink"
	_, err = admin.Exec(ctx, "CREATE ROLE rule_ro NOBYPASSRLS; CREATE ROLE "+pgx.Identifier{sink}.Sanitize()+
		" NOBYPASSRLS; ALTER DEFAULT PRIVILEGES FOR ROLE "+pgx.Identifier{d.MigratorRole()}.Sanitize()+
		" IN SCHEMA public GRANT SELECT ON TABLES TO rule_ro")
	require.NoError(t, err)
	roles := testkit.NewDB(t, d, sink, clock.Real()).Roles

	granted := func(role, table, privilege string) (columns []string) {
		t.Helper()
		const query = `SELECT array_agg(attname::text ORDER BY attnum) FROM pg_attribute
			WHERE attrelid=$2::regclass AND attnum>0 AND NOT attisdropped
			AND has_column_privilege($1::name,attrelid,attnum,$3)`
		require.NoError(t, admin.QueryRow(ctx, query, role, table, privilege).Scan(&columns))
		return columns
	}
	whole := func(role, table, privilege string) (ok bool) {
		t.Helper()
		require.NoError(t, admin.QueryRow(ctx, "SELECT has_table_privilege($1::name,$2::regclass,$3)",
			role, table, privilege).Scan(&ok))
		return ok
	}
	for _, table := range []string{"telemetry_reader", "telemetry_member"} {
		for _, role := range []string{"rule_ro", roles.Platform, sink} {
			for _, privilege := range []string{"SELECT", "INSERT", "UPDATE", "REFERENCES"} {
				assert.Empty(t, granted(role, table, privilege), "%s 不应访问 %s", role, table)
			}
			assert.False(t, whole(role, table, "DELETE,TRUNCATE"), "%s 不应访问 %s", role, table)
		}
		assert.False(t, whole(roles.App, table, "TRUNCATE"))
	}
	assert.False(t, whole(roles.App, "telemetry_reader", "DELETE"), "丢失位置会使读者从头重读")
	assert.True(t, whole(roles.App, "telemetry_member", "DELETE"))
	assert.Equal(t, []string{"done_seq", "holder", "revision", "renewed_at", "updated_at"},
		granted(roles.App, "telemetry_reader", "UPDATE"))
	assert.True(t, whole("rule_ro", "rule_definition", "SELECT"), "租户表的只读策略应保留")
	var open *string
	require.NoError(t, admin.QueryRow(ctx, "SELECT to_regclass('telemetry_open')::text").Scan(&open))
	assert.Nil(t, open, "规则读者不转存，没有未决表")
}
