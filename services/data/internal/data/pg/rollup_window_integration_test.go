//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

type windowSetup struct {
	c        *pg.Control
	writer   pg.BatchStore
	plan     rollup.Plan
	schedule rollup.Schedule
	clk      *clock.Fake
}

func newWindow(t *testing.T, d *testutil.DB) (context.Context, windowSetup) {
	t.Helper()
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	key := schema.Key{TenantID: q.TenantID, ProductID: q.ProductID}
	dir := schema.Directory{"p": {ID: "p", Columns: []schema.Field{{Name: "c_p", Type: tsl.TypeInt}}}}
	require.NoError(t, writer.RegisterModel(t.Context(), key, 1, dir))
	start := rollup.Boundary(j.Clock.Now(), time.Hour)
	ctx, c, p, s, clk := newPlan(t, d, q.TenantID, q.ProductID, start)
	c.Catalog = api.Catalog
	writer.Clock = clk
	clk.Advance(time.Hour + time.Duration(s.Minute)*time.Minute)
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", clk.Now()).Error)
	fireSchedule(ctx, t, c, s, clk.Now())
	return ctx, windowSetup{c: c, writer: pg.BatchStore{Evidence: writer}, plan: p, schedule: s, clk: clk}
}

func (z windowSetup) claim(ctx context.Context, t *testing.T) (rollup.Window, []coverage.Snapshot) {
	t.Helper()
	w, err := z.c.ClaimWindow(ctx, z.schedule.TenantID)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil, w.ID)
	require.Equal(t, z.plan.ID, w.Plan.ID)
	v, err := z.c.Coverage(ctx, w.Request("p"))
	require.NoError(t, err)
	return w, []coverage.Snapshot{v}
}

func (z windowSetup) batch(w rollup.Window, ids []uuid.UUID) rollup.Batch {
	return rollup.Batch{
		ID: idgen.New(), TenantID: z.schedule.TenantID, GenerationID: w.GenerationID, WindowID: w.ID,
		ProductID: z.plan.ProductID, Start: w.Start, Granularity: w.Granularity, Paths: w.Plan.Paths,
		Devices: ids, Page: w.PageCount + 1, Size: 50,
	}
}

func testWindow(t *testing.T, d *testutil.DB) {
	ctx, z := newWindow(t, d)
	tenant, c := z.schedule.TenantID, z.c
	w, proofs := z.claim(ctx, t)
	require.False(t, w.Sealed)
	same, err := c.ClaimWindow(ctx, tenant)
	require.NoError(t, err)
	require.Zero(t, same.ID)
	ids := []uuid.UUID{idgen.New(), idgen.New(), idgen.New()}
	rollup.SortIDs(ids)
	b := z.batch(w, ids[:2])
	bad := proofs[0]
	bad.ModelVersion++
	err = c.CommitBatch(ctx, w, b, "next", []coverage.Snapshot{bad})
	require.ErrorIs(t, err, biz.ErrIngestPending)
	require.NotErrorIs(t, err, pg.ErrScanLeaseLost)
	require.NoError(t, c.CommitBatch(ctx, w, b, "next", proofs))
	err = c.CommitBatch(ctx, w, b, "next", proofs)
	require.ErrorIs(t, err, biz.ErrIngestPending)
	require.NotErrorIs(t, err, pg.ErrScanLeaseLost)
	second, proofs := z.claim(ctx, t)
	require.ErrorIs(t, c.Reject(ctx, w, biz.ErrUnavailable), pg.ErrScanLeaseLost)
	require.Equal(t, "next", second.PageToken)
	b2 := z.batch(second, ids[2:])
	require.NoError(t, c.CommitBatch(ctx, second, b2, "", proofs))
	sealed, _ := z.claim(ctx, t)
	require.True(t, sealed.Sealed)
	require.EqualValues(t, 3, sealed.Plan.SeriesCount)
	_, ready, err := c.Manifest(ctx, sealed)
	require.NoError(t, err)
	require.False(t, ready)
	for _, want := range []*rollup.Batch{&b, &b2} {
		got, err := z.writer.ClaimBatch(ctx, tenant)
		require.NoError(t, err)
		require.Equal(t, want.ID, got.ID)
		require.Equal(t, want.Devices, got.Devices)
		require.Equal(t, want.Paths, got.Paths)
		require.NoError(t, z.writer.Confirm(ctx, got, nil))
		require.ErrorIs(t, z.writer.Confirm(ctx, got, nil), biz.ErrIngestPending)
	}
	z.clk.Advance(3 * time.Second)
	sealed, proofs = z.claim(ctx, t)
	manifest, ready, err := c.Manifest(ctx, sealed)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, ids, manifest.IDs)
	wrong := manifest
	wrong.Digest[0]++
	require.ErrorIs(t, c.Publish(ctx, sealed, wrong, proofs), rollup.ErrIntegrity)
	in := rollup.Request{
		Actor: z.plan.Grant.Actor(), ProductID: z.plan.ProductID, Devices: ids, Paths: z.plan.Paths,
		Granularity: "hour", Range: query.Range{Start: w.Start, End: w.Start.Add(time.Hour)},
	}
	before, err := c.Capture(ctx, in)
	require.NoError(t, err)
	require.Equal(t, "sealed", before.Frames[0].State)
	require.NoError(t, c.Publish(ctx, sealed, manifest, proofs))
	require.ErrorIs(t, c.Verify(ctx, in, before), biz.ErrUnavailable)
	after, err := c.Capture(ctx, in)
	require.NoError(t, err)
	require.Equal(t, "published", after.Frames[0].State)
	require.False(t, after.Frames[0].Invalid)
	require.Len(t, after.Frames[0].Members, 3)
	require.NoError(t, c.Verify(ctx, in, after))
	in.Devices = []uuid.UUID{idgen.New()}
	other, err := c.Capture(ctx, in)
	require.NoError(t, err)
	require.Empty(t, other.Frames[0].Members)
	require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec("DELETE FROM rollup_roster_page WHERE tenant_id=?", tenant).Error
	}))
	missing, err := c.Capture(ctx, in)
	require.NoError(t, err)
	require.True(t, missing.Frames[0].Invalid)

	require.ErrorIs(t, c.Publish(ctx, sealed, manifest, proofs), biz.ErrIngestPending)
	p, err := c.GetPolicy(ctx, tenant, z.plan.ID)
	require.NoError(t, err)
	require.True(t, p.LastPublishTime.Equal(z.clk.Now()))
	same, err = c.ClaimWindow(ctx, tenant)
	require.NoError(t, err)
	require.Zero(t, same.ID)
}

func testWindowRetry(t *testing.T, d *testutil.DB) {
	ctx, z := newWindow(t, d)
	tenant, c := z.schedule.TenantID, z.c
	w, proofs := z.claim(ctx, t)
	require.NoError(t, c.CommitBatch(ctx, w, z.batch(w, []uuid.UUID{idgen.New()}), "", proofs))
	first, err := z.writer.ClaimBatch(ctx, tenant)
	require.NoError(t, err)
	require.NoError(t, z.writer.Confirm(ctx, first, biz.ErrUnavailable))
	z.clk.Advance(2 * time.Second)
	second, err := z.writer.ClaimBatch(ctx, tenant)
	require.NoError(t, err)
	require.Equal(t, first.ID, second.ID)
	require.Greater(t, second.LeaseVersion, first.LeaseVersion)
	require.NoError(t, z.writer.Confirm(ctx, second, rollup.ErrIntegrity))
	w, _ = z.claim(ctx, t)
	_, _, err = c.Manifest(ctx, w)
	require.ErrorIs(t, err, rollup.ErrIntegrity)
	require.NoError(t, c.Reject(ctx, w, err))
	z.clk.Advance(3 * time.Second)
	fresh, proofs := z.claim(ctx, t)
	require.NotEqual(t, w.GenerationID, fresh.GenerationID)
	require.NoError(t, c.CommitBatch(ctx, fresh, z.batch(fresh, nil), "", proofs))
	empty, proofs := z.claim(ctx, t)
	manifest, ready, err := c.Manifest(ctx, empty)
	require.NoError(t, err)
	require.True(t, ready)
	require.Empty(t, manifest.IDs)
	require.NoError(t, c.Publish(ctx, empty, manifest, proofs))
}
