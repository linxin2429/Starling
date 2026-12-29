//go:build integration

package pg_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testExportProof(t *testing.T, d *testutil.DB) {
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	ctx := t.Context()
	key := schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}
	dir := schema.Directory{
		"p": {ID: "p", Columns: []schema.Field{
			{Name: "c_p__temp", Field: "temp", Type: tsl.TypeInt},
			{Name: "c_p__alive", Field: "alive", Type: tsl.TypeBool},
		}},
		"arr": {ID: "arr", Ext: tsl.ExtJSON},
	}
	require.NoError(t, writer.RegisterModel(ctx, key, 1, dir))
	device := q.DeviceID
	q.Source, q.DeviceID = coverage.Raw, uuid.Nil
	q.Selection = &coverage.Selection{Devices: []uuid.UUID{device}, Paths: []string{"p.temp", "p.alive", "arr"}}
	initial, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.EqualValues(t, 1, initial.ModelVersion)
	first := q
	first.Selection = &coverage.Selection{Devices: []uuid.UUID{device}, Paths: []string{"p.temp"}}
	q.Selection.Paths = append(q.Selection.Paths, "missing")
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	q.Selection.Paths = q.Selection.Paths[:3]
	gap := coverage.Incident{
		TenantID: q.TenantID, ProductID: q.ProductID, Path: "arr", Sources: coverage.RawGap,
		IncidentID: coverage.IncidentKey(initial.Epoch, "EVENTS_0", 5), Start: q.Start, End: q.End, Cause: "write",
		Stream: "EVENTS_0", Sequence: 5,
	}
	require.NoError(t, writer.RecordGap(ctx, gap))
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	q.Selection.Paths = q.Selection.Paths[:2]
	_, err = api.Coverage(ctx, q)
	require.NoError(t, err)
	q.Selection.Paths = nil
	for _, src := range []string{coverage.Event, coverage.Status} {
		q.Source = src
		_, err = api.Coverage(ctx, q)
		require.NoError(t, err)
	}
	gap.IncidentID = coverage.IncidentKey(initial.Epoch, "EVENTS_0", 6)
	gap.Sequence, gap.Path, gap.Sources, gap.DeviceID = 6, "", coverage.StatusGap, device
	require.NoError(t, writer.RecordGap(ctx, gap))
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	q.Selection.Devices = []uuid.UUID{idgen.New()}
	_, err = api.Coverage(ctx, q)
	require.NoError(t, err)
	reg, _ := registry(t, d)
	store := pg.Routes{DB: writer.DB, Audit: reg.Audit}
	t.Run("retention", func(t *testing.T) { testExportRetention(t, api, first, store) })
}

func testExportRetention(t *testing.T, api pg.Evidence, q coverage.Request, store pg.Routes) {
	ctx := t.Context()
	const day = 24 * time.Hour
	api.Catalog["d90"] = route.Database{Name: "iot_d90", KeepDays: 90}
	at := api.Clock.Now().Add(30 * day)
	state := route.State{TenantID: q.TenantID, Tier: "d90", Version: 2}

	_, err := store.Apply(ctx, state, api.Catalog, at, time.Minute)
	require.NoError(t, err)
	for _, days := range []time.Duration{10, 32} {
		now := at.Add(days * day)
		api.Clock = clock.NewFake(now)
		require.NoError(t, store.DB.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", now).Error)
		storage, err := store.Apply(ctx, state, api.Catalog, now, time.Minute)
		require.NoError(t, err)
		q.Start, q.End = now.Add(-28*day), now
		proof, err := api.Coverage(ctx, q)
		require.NoError(t, err)
		if days == 10 {
			require.Len(t, storage.Periods, 2)
			require.True(t, proof.CompleteFrom.Equal(now.Add(-28*day)))
			testExportCut(t, api, q)
			q.Start = now.Add(-31 * day)
		} else {
			require.Len(t, storage.Periods, 1)
			require.True(t, proof.CompleteFrom.Equal(at.Add(6*time.Minute)))
			q.Start = at.Add(5 * time.Minute)
		}
		_, err = api.Coverage(ctx, q)
		require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	}
}

func testExportCut(t *testing.T, api pg.Evidence, q coverage.Request) {
	t.Helper()
	// 在旧的单日余量内、接收界限前 1 毫秒的点，设备补传时允许被丢弃。
	q.Start = q.Start.Add(-time.Millisecond)
	_, err := api.Coverage(t.Context(), q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	q.Selection = &coverage.Selection{Devices: q.Selection.Devices}
	q.Source = coverage.Event
	_, err = api.Coverage(t.Context(), q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	q.Start = q.Start.Add(time.Millisecond)
	_, err = api.Coverage(t.Context(), q)
	require.NoError(t, err)
	q.Source, q.Start = coverage.Status, q.Start.Add(-24*time.Hour)
	s, err := api.Coverage(t.Context(), q)
	require.NoError(t, err)
	require.True(t, s.CompleteFrom.Equal(q.Start))
}
