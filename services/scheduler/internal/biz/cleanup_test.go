package biz

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func (f *dispatchProbe) ListExpiredReceipts(ctx context.Context, shard, limit int) ([]EndedRef, error) {
	return f.ListEnded(ctx, shard, time.Time{}, limit)
}

func (f *dispatchProbe) DeleteReceipts(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (int64, error) {
	return f.DeleteEnded(ctx, tenant, ids, time.Time{})
}

type mixedCleanupProbe struct {
	*dispatchProbe
	receipts *dispatchProbe
}

func (p mixedCleanupProbe) ListExpiredReceipts(ctx context.Context, shard, limit int) ([]EndedRef, error) {
	return p.receipts.ListEnded(ctx, shard, time.Time{}, limit)
}

func (p mixedCleanupProbe) DeleteReceipts(ctx context.Context, tenant uuid.UUID, ids []uuid.UUID) (int64, error) {
	return p.receipts.DeleteEnded(ctx, tenant, ids, time.Time{})
}

func TestReceiptAuditCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, once := newDispatchFixture()
		w, cron := newCronWorkerTest(t)
		receipts := &dispatchProbe{}
		probe := mixedCleanupProbe{once, receipts}
		d.opts.Due, d.opts.Repo = probe, probe
		w.run.Once = d
		// 一个已结束定时器、两条登记回执、三条周期请求。
		ended := func() EndedRef { return EndedRef{ID: idgen.New(), TenantID: cron.plan.TenantID} }
		once.expired = []EndedRef{ended()}
		receipts.expired = []EndedRef{ended(), ended()}
		cron.expired = []EndedRef{ended(), ended(), ended()}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan ShardStats, 1)
		go func() { done <- w.Run(ctx, cron.plan.Shard(), leaseMock(3)) }()
		synctest.Wait()
		once.advance(10 * time.Second)
		cancel()
		synctest.Wait()
		stats := <-done
		require.Empty(t, once.expired)
		require.Empty(t, receipts.expired)
		require.EqualValues(t, 1, stats.Purged)
		require.EqualValues(t, 5, stats.RequestsPurged)
	})
}

func TestReceiptCleanup(t *testing.T) {
	d, f := newDispatchFixture()
	tenants := []uuid.UUID{idgen.New(), idgen.New()}
	for i := range 1001 {
		f.expired = append(f.expired, EndedRef{ID: idgen.New(), TenantID: tenants[i%2]})
	}
	for _, phase := range []string{"list", "delete"} {
		f.broken = phase
		n, err := d.purgeReceipts(t.Context(), 0)
		require.Error(t, err)
		require.Zero(t, n)
		require.Len(t, f.expired, 1001)
	}
	f.broken = ""
	n, err := d.purgeReceipts(t.Context(), 0)
	require.NoError(t, err)
	require.Equal(t, int64(1001), n)
	require.Empty(t, f.expired)
}
