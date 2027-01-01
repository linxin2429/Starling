//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/data/internal/biz/analytics"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type inspectionDevices struct {
	devicev1.InternalServiceClient
	enumerated int
}

func (d *inspectionDevices) ResolveDeviceTargets(_ context.Context, _ *devicev1.ResolveDeviceTargetsRequest,
	_ ...grpc.CallOption,
) (*devicev1.ResolveDeviceTargetsResponse, error) {
	d.enumerated++
	return &devicev1.ResolveDeviceTargetsResponse{}, nil
}

func TestInspectionComponents(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, clk := rollupWiring(t)
	clk.Set(time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC))
	server, err := pkgtest.StartPostgres(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate()) })
	d := testutil.NewDB(t, server, clk)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "data", Clock: clk})
	rec, err := audit.NewRecorder("data", writer, audit.WithClock(clk))
	require.NoError(t, err)
	catalog := route.Catalog{"d30": {Name: "iot_d30", KeepDays: 30}}
	w.evidence = pg.Evidence{DB: d.App, Clock: clk, Catalog: catalog}
	w.identity = "inspection-test"
	w.control = &pg.Control{Evidence: w.evidence, Audit: rec, Platform: d.Platform, Instance: w.identity}
	w.am = newAnalyticsMetrics(w.app.Metrics())
	breaker := query.NewBreaker(query.BreakerOptions{Failures: 2, Clock: clk})
	w.analytics = &analytics.Service{Query: &query.Service{Executor: query.NewExecutor(8, 4, breaker, nil)}}
	devices := &inspectionDevices{}
	w.device = devices
	t.Cleanup(w.analytics.Query.Executor.Close)
	routes := pg.Routes{DB: d.Writer}
	tenant := idgen.New()
	_, err = routes.Apply(ctx, route.State{TenantID: tenant, Tier: "d30", Version: 1}, catalog, clk.Now(), time.Minute)
	require.NoError(t, err)
	require.NoError(t, w.addInspection())
	require.NoError(t, w.control.RegisterInspection(ctx, inspection.Due(clk.Now())))
	for range 3 {
		require.NoError(t, inspectPages(ctx, inspection.Service{Ledger: w.control}, w.am))
	}
	require.NoError(t, w.cleanupInspection(ctx))
	require.Len(t, platformRecords(t.Context(), t, d, "audit.data.scan.analytics_cleanup"), 2)
	run := w.prefixMaintenance()
	require.NoError(t, run(ctx))
	require.NoError(t, run(ctx))
	require.Empty(t, platformRecords(t.Context(), t, d, "audit.data.scan.status_prefix"))
	require.NoError(t, w.reportOverview(ctx))
	last, err := w.control.LastInspection(ctx)
	require.NoError(t, err)
	require.True(t, clk.Now().Equal(last))
	_, err = w.countPublished(ctx, inspection.Published{TenantID: tenant})
	require.Error(t, err)
	require.Zero(t, devices.enumerated)
	const activate = `INSERT INTO ingest_health
 (id,source_partition,partition_count,source_epoch,source_from,baseline_digest)
 VALUES(?,0,1,?,?,?)`
	clk.Advance(time.Minute)
	err = d.Writer.Conn(ctx).Exec(activate, idgen.New(), idgen.New(), clk.Now().Add(-time.Hour),
		make([]byte, 32)).Error
	require.NoError(t, err)
	require.NoError(t, run(ctx))
	require.Zero(t, devices.enumerated)
	clk.Advance(time.Minute)
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET blocked=false,checked_at=?", clk.Now()).Error)
	require.NoError(t, run(ctx))
	require.Equal(t, 1, devices.enumerated)
	clk.Advance(time.Minute)
	require.Error(t, run(ctx))
	require.Equal(t, 1, devices.enumerated)
	clk.Advance(time.Minute)
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", clk.Now()).Error)
	require.NoError(t, run(ctx))
	require.Equal(t, 2, devices.enumerated)
	require.NoError(t, run(ctx))
	prefix := platformRecords(t.Context(), t, d, "audit.data.scan.status_prefix")
	require.Len(t, prefix, 8)
	results := map[any]int{}
	for _, r := range prefix {
		results[r.GetNewValue().AsMap()["state"]]++
	}
	require.Equal(t, map[any]int{"STARTED": 4, "SUCCEEDED": 3, "FAILED": 1}, results)
	t.Run("audit", func(t *testing.T) { testInspectionAudit(t, testutil.NewDB(t, server, clk)) })
	t.Run("dispatch", func(t *testing.T) { testDispatchAudit(t, testutil.NewDB(t, server, clk)) })
	t.Run("prefix-repair", func(t *testing.T) { testInspectionRepairEndpoint(t, testutil.NewDB(t, server, clk)) })
}
