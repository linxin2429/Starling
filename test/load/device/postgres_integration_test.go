//go:build integration

package device

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// TestPostgresObservation 使用与压测部署相同的监控权限，验证 PostgreSQL 对 COMMIT 的实际统计。
func TestPostgresObservation(t *testing.T) {
	ctx := t.Context()
	server, err := postgres.Run(ctx, testutil.PostgresImage, postgres.WithDatabase("iot_device"),
		testcontainers.WithCmd("postgres", "-c", "shared_preload_libraries=pg_stat_statements"),
		postgres.BasicWaitStrategies())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, testcontainers.TerminateContainer(server)) })
	dsn, err := server.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	conn, err := pgx.Connect(ctx, dsn)
	require.NoError(t, err)
	defer conn.Close(ctx)
	_, err = conn.Exec(ctx, `CREATE EXTENSION pg_stat_statements;
CREATE ROLE device_app;
CREATE ROLE iot_monitor;
GRANT pg_monitor TO iot_monitor;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO iot_monitor, device_app;
CREATE TABLE device_connectivity (id bigint PRIMARY KEY);
GRANT INSERT ON TABLE device_connectivity TO device_app;
SET ROLE iot_monitor`)
	require.NoError(t, err)
	before, err := snapshot(ctx, conn)
	require.NoError(t, err)
	_, err = conn.Exec(ctx, "RESET ROLE; SET ROLE device_app")
	require.NoError(t, err)
	for i := range 3 {
		tx, err := conn.Begin(ctx)
		require.NoError(t, err)
		_, err = tx.Exec(ctx, "INSERT INTO device_connectivity (id) VALUES ($1)", i)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
	}
	_, err = conn.Exec(ctx, "RESET ROLE; SELECT pg_stat_force_next_flush(); SET ROLE iot_monitor")
	require.NoError(t, err)
	var after pgSnapshot
	require.Eventually(t, func() bool {
		after, err = snapshot(ctx, conn)
		return err == nil && after.DeviceAppCommits-before.DeviceAppCommits == 3 && after.WALBytes > before.WALBytes
	}, 8*time.Second, 100*time.Millisecond)
	report := postgresReport{Before: before, After: after}
	require.NoError(t, report.calculate())
	assert.Positive(t, report.MeanCommitMS)
	assert.Positive(t, report.WALBytesPerSecond)
	assert.Positive(t, after.Connections)
	assert.Positive(t, after.TableBytes)
	assert.Positive(t, after.IndexBytes)
}
