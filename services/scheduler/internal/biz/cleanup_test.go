package biz

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// 一次性定时器与周期请求各自清理，任期审计须分开计数。
func TestCleanupAuditCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, once := newDispatchFixture()
		w, cron := newCronWorkerTest(t)
		w.run.Once = d
		ended := func() EndedRef { return EndedRef{ID: idgen.New(), TenantID: cron.plan.TenantID} }
		once.expired = []EndedRef{ended()}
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
		require.EqualValues(t, 1, stats.Purged)
		require.EqualValues(t, 3, stats.RequestsPurged)
	})
}
