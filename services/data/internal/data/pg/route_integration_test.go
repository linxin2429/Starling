//go:build integration

package pg_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func TestPostgres(t *testing.T) {
	server, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *testutil.DB)
	}{
		{"bootstrap", testBootstrap},
		{"retain", testRetain},
		{"backlog", testBacklog},
		{"fill", testFill},
		{"outage", testOutage},
		{"orphan", testOrphan},
		{"retire", testRetire},
		{"budget", testRetireBudget},
		{"replay", testReplayRetirement},
		{"proof", testCheckpointProof},
		{"round", testRound},
		{"round_faults", testRoundFaults},
		{"telemetry_window", testTelemetryWindow},
		{"telemetry_fill", testTelemetryFill},
		{"telemetry_outage", testTelemetryOutage},
		{"telemetry_gap", testTelemetryGap},
		{"coverage", testCoverage},
		{"ingest", testIngest},
		{"migration", testMigration},
		{"route", testRoute},
		{"registry", testRegistry},
		{"request", testRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := testutil.NewDB(t, server, clock.Real())
			tc.run(t, d)
		})
	}
}

func testMigration(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	testutil.Migrate(t, d.Database)
	var failures []string
	const stmt = `SELECT c.relname || COALESCE('.' || a.attname,'')
 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
 LEFT JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum>0 AND NOT a.attisdropped
 WHERE n.nspname='public' AND c.relkind IN ('r','p') AND c.relname<>'goose_db_version'
 AND (obj_description(c.oid, 'pg_class') IS NULL
 OR (a.attname IS NOT NULL AND col_description(c.oid,a.attnum) IS NULL))`
	require.NoError(t, d.Migrator.Conn(ctx).Raw(stmt).Scan(&failures).Error)
	assert.Empty(t, failures)
	tenant := uuid.New()
	const insert = `INSERT INTO data_tenant_usage (id,tenant_id,created_by,updated_by) VALUES (?,?,?,?)`
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec(insert, uuid.New(), tenant, "system:data", "system:data").Error
	}))
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, uuid.NewString()), func(ctx context.Context) error {
		var count int
		err := d.App.Conn(ctx).Raw("SELECT count(*) FROM data_tenant_usage").Scan(&count).Error
		assert.Zero(t, count)
		return err
	}))
	require.Error(t, d.App.InTx(db.WithTenant(ctx, uuid.NewString()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec(insert, uuid.New(), uuid.New(), "system:data", "system:data").Error
	}))
}

func testRoute(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data"})
	recorder, err := audit.NewRecorder("data", writer)
	require.NoError(t, err)
	store := pg.Routes{DB: d.App, Audit: recorder}
	catalog := route.Catalog{"d30": {Name: "iot_d30", KeepDays: 30}, "d90": {Name: "iot_d90", KeepDays: 90}}
	state := route.State{TenantID: uuid.New(), Tier: "d30", Version: 1}
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err = store.Apply(ctx, state, catalog, now, 2*time.Minute)
	require.NoError(t, err)
	state.Version, state.Tier = 3, "d90"
	// 临时约束让审计记录写入失败，验证已执行的换档 SQL 随事务回滚。
	const reject = `ALTER TABLE mq_outbox ADD CONSTRAINT test_reject_storage_audit
 CHECK (subject <> 'audit.data.tenant_storage.changed')`
	require.NoError(t, d.Migrator.Conn(ctx).Exec(reject).Error)
	_, err = store.Apply(ctx, state, catalog, now, 2*time.Minute)
	require.ErrorContains(t, err, "test_reject_storage_audit")
	require.NoError(t, d.Migrator.Conn(ctx).Exec("ALTER TABLE mq_outbox DROP CONSTRAINT test_reject_storage_audit").Error)
	before, err := store.List(ctx)
	require.NoError(t, err)
	require.Len(t, before, 1)
	require.Equal(t, int64(1), before[0].Version)
	require.Equal(t, "d30", before[0].Tier)
	require.Len(t, before[0].Periods, 1)
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			_, err := store.Apply(ctx, state, catalog, now, 2*time.Minute)
			assert.NoError(t, err)
		})
	}
	workers.Wait()
	stale := route.State{TenantID: state.TenantID, Tier: "d30", Version: 2}
	_, err = store.Apply(ctx, stale, catalog, now, 2*time.Minute)
	require.NoError(t, err)
	rows, err := store.List(ctx)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.Equal(t, state, rows[0].State)
	require.Len(t, rows[0].Periods, 2)
	assert.Equal(t, now.Add(2*time.Minute), *rows[0].Periods[1].StartTime)
	state.Version = 4
	_, err = store.Apply(ctx, state, catalog, now.Add(31*24*time.Hour), 2*time.Minute)
	require.NoError(t, err)
	var count int
	const stmt = "SELECT count(*) FROM mq_outbox WHERE subject='audit.data.tenant_storage.changed'"
	require.NoError(t, d.Migrator.Conn(ctx).Raw(stmt).Scan(&count).Error)
	assert.Equal(t, 1, count)
	rows, err = store.List(ctx)
	require.NoError(t, err)
	require.Len(t, rows[0].Periods, 1)
	require.Nil(t, rows[0].Periods[0].StartTime)
}
