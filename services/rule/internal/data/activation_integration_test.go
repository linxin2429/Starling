//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestStageBatches(t *testing.T) {
	pools := testkit.Open(t)
	clk := clock.NewFake(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC))
	s := &Store{DB: pools.App, Clock: clk}
	r := catalog.Release{Stamp: catalog.Stamp{ID: idgen.NewString(), TenantID: idgen.NewString()}}
	binding := idgen.NewString()
	seeds := make([]catalog.Seed, 501)
	for i := range seeds {
		seeds[i] = catalog.Seed{
			ID:        idgen.NewString(),
			BindingID: binding,
			ObjectID:  idgen.NewString(),
			SegmentID: idgen.NewString(),
			ReleaseID: r.ID,
		}
	}
	ctx := t.Context()
	stage := func(items []catalog.Seed) error {
		return s.InTx(ctx, r.TenantID, func(ctx context.Context) error { return s.Stage(ctx, r, items) })
	}
	require.NoError(t, stage(nil))
	require.ErrorIs(t, stage(seeds), catalog.ErrBudget)
	require.ErrorIs(t, stage([]catalog.Seed{{ReleaseID: "other"}}), catalog.ErrConflict)
	require.NoError(t, stage(seeds[:500]))
	for i := range seeds {
		seeds[i].ID = idgen.NewString()
	}
	seeds[0].SegmentID = idgen.NewString()
	require.NoError(t, stage(seeds[:500]))
	require.NoError(t, stage(seeds[500:]))
	require.NoError(t, s.InTx(ctx, r.TenantID, func(ctx context.Context) error {
		tx := s.DB.Conn(ctx)
		var n int
		require.NoError(
			t,
			tx.Raw(`SELECT count(1) FROM rule_stage WHERE tenant_id=? AND release_id=? AND activate_at IS NULL`, r.TenantID, r.ID).
				Scan(&n).
				Error,
		)
		require.Equal(t, 502, n)
		done, err := s.CloseSeed(ctx, r.TenantID, seeds[0])
		require.NoError(t, err)
		require.True(t, done)
		return nil
	}))
	require.ErrorIs(t, stage(seeds[:500]), catalog.ErrConflict)
}
