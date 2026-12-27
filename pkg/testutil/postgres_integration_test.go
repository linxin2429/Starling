//go:build integration

package testutil_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// TestPostgresFsync 直接验证两个容器启动入口。通过运行中的数据库读取最终配置，覆盖启动参数的优先顺序。
func TestPostgresFsync(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start func(context.Context) (*testutil.Postgres, error)
		fsync string
	}{
		{"default", testutil.StartPostgres, "off"},
		{"durable", testutil.StartDurablePostgres, "on"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pg, err := tc.start(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
			conn, err := pgx.Connect(ctx, pg.AdminDSN())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
			var fsync, syncCommit string
			const sql = "SELECT current_setting('fsync'), current_setting('synchronous_commit')"
			err = conn.QueryRow(ctx, sql).Scan(&fsync, &syncCommit)
			require.NoError(t, err)
			require.Equal(t, tc.fsync, fsync)
			require.Equal(t, "on", syncCommit)
		})
	}
}
