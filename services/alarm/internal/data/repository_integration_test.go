//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func setup(t *testing.T, pg *pkgtest.Postgres) (*testutil.Fixture, *data.Repository) {
	t.Helper()
	f, r, _ := setupPools(t, pg)
	return f, r
}

func setupPools(t *testing.T, pg *pkgtest.Postgres) (*testutil.Fixture, *data.Repository, *testutil.DB) {
	t.Helper()
	f := testutil.New()
	pools := testutil.NewDB(t, pg, f.Clock)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "alarm", Clock: f.Clock, IDs: idgen.V7{}})
	recorder, err := audit.NewRecorder("alarm", writer, audit.WithClock(f.Clock))
	require.NoError(t, err)
	r := &data.Repository{App: pools.App, Platform: pools.Platform, Clock: f.Clock, Writer: writer, Audit: recorder}
	require.NoError(t, r.EnableScanAudit(idgen.NewString()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		require.NoError(t, r.CloseScanAudit(ctx))
	})
	f.Engine.Store = r
	return f, r, pools
}

func TestRepository(t *testing.T) {
	pg, err := pkgtest.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	t.Run("countrace", func(t *testing.T) { testCountRace(t, pg) })
	t.Run("parentrace", func(t *testing.T) { testParentRace(t, pg) })
	t.Run("policies", func(t *testing.T) { testPolicies(t, pg) })
	t.Run("definition", func(t *testing.T) { testDefinitionParts(t, pg) })
	t.Run("schedules", func(t *testing.T) { testSchedules(t, pg) })
	t.Run("controls", func(t *testing.T) { testControls(t, pg) })
	t.Run("gap", func(t *testing.T) { testGap(t, pg) })
	t.Run("exports", func(t *testing.T) { testExports(t, pg) })
	t.Run("manual", func(t *testing.T) { testManualGap(t, pg) })
	t.Run("handoff", func(t *testing.T) { testHandoff(t, pg) })
	t.Run("escalation", func(t *testing.T) { testEscalation(t, pg) })
	t.Run("storm", func(t *testing.T) { testStorm(t, pg) })
	t.Run("concurrency", func(t *testing.T) { testConcurrency(t, pg) })
	t.Run("repair", func(t *testing.T) { testRepair(t, pg) })
	t.Run("maintenance", func(t *testing.T) { testMaintenance(t, pg) })
	t.Run("cold", func(t *testing.T) {
		f, r := setup(t, pg)
		ctx := f.Context(t)
		p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
		require.Equal(t, biz.Active, p.Status)
		s := f.Signal(p, 1, biz.Raise)
		result := f.Apply(t, s)
		require.Equal(t, biz.Applied, result.Outcome)
		f.Drain(t)
		f.Clock.Advance(time.Second)
		count := f.Apply(t, f.Signal(p, 2, biz.Raise))
		require.Equal(t, result.Revision, count.Revision)
		c := f.Command(result.AlarmID, "alarm", "acknowledged")
		current, err := f.Engine.Handle(ctx, c, biz.Operation{Kind: biz.Accepted, Expected: 1}, "")
		testutil.OK(t, err)
		require.Equal(t, biz.Acknowledged, current.State)
		f.Clock.Advance(time.Second)
		f.Apply(t, f.Signal(p, 3, biz.Clear))
		f.Drain(t)
		incident, err := f.Engine.Alarm(ctx, c)
		testutil.OK(t, err)
		require.Equal(t, biz.Cleared, incident.State)
		require.Equal(t, int64(2), incident.HitCount)
		view, err := f.Engine.Alarms(ctx, c, listing.Query{Page: listing.Page{Limit: 21}}, nil, false)
		testutil.OK(t, err)
		require.Len(t, view.Rows, 1)
		q := biz.Query{Start: f.Clock.Now().Add(-time.Minute), End: f.Clock.Now().Add(time.Second), GroupBy: "POLICY"}
		f.Clock.Advance(2 * time.Second)
		stats, err := f.Engine.Statistics(ctx, c, q)
		testutil.OK(t, err)
		require.Equal(t, int64(2), stats.Total.Hits)
		require.Equal(t, int64(1000), stats.Total.AckSumMS)
		require.Equal(t, int64(2000), stats.Total.ClearSumMS)
		q.GroupBy, q.AlarmID = "", result.AlarmID
		rows, err := f.Engine.History(ctx, c, q, biz.RecordCursor{}, 100)
		testutil.OK(t, err)
		require.Len(t, rows, 6)
		changes, err := f.Engine.InstanceChanges(ctx, p.TenantID, biz.ChangeWindow{})
		testutil.OK(t, err)
		require.Len(t, changes.Events, 3)
		err = r.InTx(ctx, idgen.NewString(), func(ctx context.Context) error {
			_, err := r.Incident(ctx, result.AlarmID, biz.Unlocked)
			return err
		})
		require.ErrorIs(t, err, biz.ErrNotFound)
	})
}
