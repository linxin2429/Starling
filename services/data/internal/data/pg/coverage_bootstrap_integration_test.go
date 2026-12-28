//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testBootstrap(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	q.CreatedAt = time.Time{}
	first, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.False(t, first.Prefix.Verified)
	next := coverage.Prefix{Verified: true, CutAt: q.Start, Epoch: 4, Rank: 1, EffectiveAt: q.Start.Add(-time.Second)}
	require.NoError(t, api.SavePrefix(ctx, q, first, next))
	batch := idgen.New()
	mark := func(stmt string, args ...any) {
		t.Helper()
		require.NoError(t, d.App.InTx(db.WithTenant(ctx, q.TenantID.String()), func(ctx context.Context) error {
			return d.App.Conn(ctx).Exec(stmt, args...).Error
		}))
	}
	mark("UPDATE status_prefix SET bootstrap_batch_id=? WHERE tenant_id=?", batch, q.TenantID)
	mark(`INSERT INTO data_prefix_checkpoint(id,tenant_id,source_epoch,cut_at,batch_id,next_fold_at)
        VALUES (?,?,?,?,?,now())`, idgen.New(), q.TenantID, j.Epoch, q.Start, batch)
	partial, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.False(t, partial.Prefix.Verified)
	require.NoError(t, writer.Observe(ctx, j.Epoch, []coverage.Observation{{
		TenantID: q.TenantID, DeviceID: q.DeviceID, ProductID: q.ProductID, Epoch: 5,
		State: "sleep", At: q.Start.Add(-500 * time.Millisecond),
	}}))
	mark("UPDATE data_prefix_checkpoint SET finished_at=now() WHERE tenant_id=?", q.TenantID)
	published, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.True(t, published.Prefix.Verified)
	require.EqualValues(t, 5, published.Prefix.Epoch)
	require.NoError(t, api.SavePrefix(ctx, q, published, published.Prefix))
	mark("UPDATE data_prefix_checkpoint SET finished_at=NULL WHERE tenant_id=?", q.TenantID)
	folded, err := api.Coverage(ctx, q)
	require.NoError(t, err)
	require.True(t, folded.Prefix.Verified)
}
