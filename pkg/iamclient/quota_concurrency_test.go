package iamclient

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/quota"
)

// startQuotaWorker 在 synctest 中启动批查组件。停止函数同步等待所有在途请求退出。
func startQuotaWorker(t *testing.T, c *QuotaCache) func() {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	return func() {
		t.Helper()
		cancel()
		require.NoError(t, <-done)
	}
}

type quotaResult struct {
	q   Quotas
	err error
}

func startQuotaGet(ctx context.Context, c *QuotaCache, tenant uuid.UUID) <-chan quotaResult {
	result := make(chan quotaResult, 1)
	go func() {
		q, err := c.Get(ctx, tenant)
		result <- quotaResult{q, err}
	}()
	return result
}

func TestQuotaCachePeekBatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		rpc := &quotaRPC{answer: func(ctx context.Context, ids []string, _ int) (*iamv1.BatchGetTenantQuotasResponse, error) {
			select {
			case <-release:
				return quotaAnswer(ids, 1), nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}}
		c, _ := cacheForTest(t, rpc)
		defer startQuotaWorker(t, c)()
		ids := make([]string, 100)
		var g sync.WaitGroup
		for i := range ids {
			tenant := uuid.UUID(idgen.New())
			ids[i] = tenant.String()
			g.Go(func() {
				c.Peek(tenant)
				c.Peek(tenant)
			})
		}
		g.Wait()
		synctest.Wait()
		history := rpc.history()
		require.Len(t, history, 1)
		require.ElementsMatch(t, ids, history[0])

		a := uuid.MustParse(ids[0])
		_, known := c.Peek(a)
		require.False(t, known)
		waiter := startQuotaGet(t.Context(), c, a)
		ctx, cancel := context.WithCancel(t.Context())
		canceled := startQuotaGet(ctx, c, a)
		synctest.Wait()
		cancel()
		require.ErrorIs(t, (<-canceled).err, context.Canceled)
		close(release)
		res := <-waiter
		require.NoError(t, res.err)
		require.Equal(t, int64(1), res.q.Revision)
		synctest.Wait()
		for _, id := range ids {
			q, ok := c.Peek(uuid.MustParse(id))
			require.True(t, ok)
			require.Equal(t, int64(100), q.Limit(quota.DevicesPerTenant))
		}
		require.Len(t, rpc.history(), 1, "Peek 与 Get 只发生一次合并回源")
	})
}

func TestQuotaCachePeekTimerAndShutdown(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
			return quotaAnswer(ids, int64(n)), nil
		}}
		c, clk := cacheForTest(t, rpc)
		a, b := uuid.MustParse(tenantA), uuid.MustParse(quotaTenantB)
		stop := startQuotaWorker(t, c)
		_, known := c.Peek(a)
		require.False(t, known)
		c.Peek(b)
		synctest.Wait()
		// Get 不应被已排队但尚未请求的 Peek 拖慢。
		_, err := c.Get(t.Context(), a)
		require.NoError(t, err)
		clk.Advance(19 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, [][]string{{tenantA}}, rpc.history())
		clk.Advance(time.Millisecond)
		synctest.Wait()
		require.Equal(t, [][]string{{tenantA}, {quotaTenantB}}, rpc.history())
		clk.Advance(10 * time.Minute)
		q, known := c.Peek(b)
		require.True(t, known)
		require.Equal(t, int64(2), q.Revision)
		synctest.Wait()
		clk.Advance(20 * time.Millisecond)
		synctest.Wait()
		q, known = c.Peek(b)
		require.True(t, known)
		require.Equal(t, int64(3), q.Revision)
		c.Peek(a)
		synctest.Wait()
		stop()
		require.Len(t, rpc.history(), 3, "退出时停止未满一页的读取")
		require.Empty(t, c.active)
		require.Empty(t, c.queued)
	})
}

func TestQuotaCacheLeaderCanceled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rpc := &quotaRPC{answer: func(ctx context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
			if n == 1 {
				<-ctx.Done()
				// 模拟第一轮调用在取消之后仍返回，过时响应不能写入缓存。
				return quotaAnswer(ids, 1), nil
			}
			return quotaAnswer(ids, 2), nil
		}}
		c, _ := cacheForTest(t, rpc)
		ctx, cancel := context.WithCancel(t.Context())
		a := uuid.MustParse(tenantA)
		first := startQuotaGet(ctx, c, a)
		synctest.Wait()
		waiter := startQuotaGet(t.Context(), c, a)
		synctest.Wait()
		cancel()
		require.ErrorIs(t, (<-first).err, context.Canceled)
		_, err := c.Get(ctx, a)
		require.ErrorIs(t, err, context.Canceled)
		res := <-waiter
		require.NoError(t, res.err)
		require.Equal(t, int64(2), res.q.Revision)
		require.Len(t, rpc.history(), 2, "等待者可重试且不重用取消错误")
	})
}

func TestQuotaCacheInvalidateInflight(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"plan", "quota_overrides", "reset"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
					<-release
					return quotaAnswer(ids, int64(n)), nil
				}}
				c, _ := cacheForTest(t, rpc)
				a := uuid.MustParse(tenantA)
				done := startQuotaGet(t.Context(), c, a)
				synctest.Wait()
				if mode == "reset" {
					c.Reset()
				} else {
					require.NoError(t, c.Handle(t.Context(), quotaMessage(t, tenantA, 2, mode)))
				}
				close(release)
				result := <-done
				require.NoError(t, result.err)
				require.Equal(t, int64(1), result.q.Revision)
				q, ok := c.Peek(a)
				require.True(t, ok)
				require.Equal(t, int64(1), q.Revision, "旧读取应保留供故障时使用")
				q, err := c.Get(t.Context(), a)
				require.NoError(t, err)
				require.Equal(t, int64(2), q.Revision, "旧读取不得覆盖过期标记")
			})
		})
	}
}

func TestQuotaCacheMixedPage(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rpc := &quotaRPC{answer: func(_ context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
			switch n {
			case 1, 2:
				return quotaAnswer(ids, 9), nil
			case 3:
				resp := quotaAnswer(ids, 10)
				for _, row := range resp.GetQuotas() {
					switch row.GetTenantId() {
					case tenantA:
						row.Revision = 0 // 非法值不能按回退重试。
					case quotaTenantB:
						row.Revision = 4
					}
				}
				return resp, nil
			default:
				return quotaAnswer(ids, 5), nil
			}
		}}
		c, clk := cacheForTest(t, rpc)
		defer startQuotaWorker(t, c)()
		a, b, other := uuid.MustParse(tenantA), uuid.MustParse(quotaTenantB), uuid.UUID(idgen.New())
		for _, id := range []uuid.UUID{a, b} {
			_, err := c.Get(t.Context(), id)
			require.NoError(t, err)
		}
		c.Reset()
		for _, id := range []uuid.UUID{a, b, other} {
			c.Peek(id)
		}
		synctest.Wait()
		clk.Advance(20 * time.Millisecond)
		synctest.Wait()
		for id, rev := range map[uuid.UUID]int64{a: 9, b: 5, other: 10} {
			q, err := c.Get(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, rev, q.Revision)
		}
		require.Equal(t, [][]string{{tenantA}, {quotaTenantB}, {tenantA, quotaTenantB, other.String()}, {quotaTenantB}}, rpc.history())
		require.Equal(t, float64(1), testutil.ToFloat64(c.lookups.WithLabelValues("regressed")))
	})
}

func TestQuotaCacheBounded(t *testing.T) {
	t.Parallel()
	rpc := &quotaRPC{answer: func(_ context.Context, ids []string, _ int) (*iamv1.BatchGetTenantQuotasResponse, error) {
		return quotaAnswer(ids, 1), nil
	}}
	c, _ := cacheForTest(t, rpc)
	a, b := uuid.MustParse(tenantA), uuid.MustParse(quotaTenantB)
	ids := []uuid.UUID{a, b}
	for len(ids) < 1000 {
		ids = append(ids, uuid.UUID(idgen.New()))
	}
	for _, id := range ids {
		_, err := c.Get(t.Context(), id)
		require.NoError(t, err)
	}
	c.Peek(a)
	_, err := c.Get(t.Context(), uuid.UUID(idgen.New()))
	require.NoError(t, err)
	_, cached := c.Peek(a)
	require.True(t, cached)
	_, cached = c.Peek(b)
	require.False(t, cached, "应优先淘汰最久没有读过的租户")
	for range 1500 {
		c.Peek(uuid.UUID(idgen.New()))
	}
	require.Len(t, c.queued, 1000, "队列不能随冷租户数量无限增长")
	require.Len(t, rpc.history(), 1001, "Peek 应避免同步回源")
}

func TestQuotaCacheSaturatedWorkers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		rpc := &quotaRPC{answer: func(ctx context.Context, ids []string, _ int) (*iamv1.BatchGetTenantQuotasResponse, error) {
			if len(ids) > 1 {
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return quotaAnswer(ids, 1), nil
		}}
		c, _ := cacheForTest(t, rpc)
		defer startQuotaWorker(t, c)()
		for range 899 {
			c.Peek(uuid.UUID(idgen.New()))
		}
		a := uuid.MustParse(tenantA)
		c.Peek(a)
		synctest.Wait()
		require.Len(t, rpc.history(), 8)
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		q, err := c.Get(ctx, a)
		require.NoError(t, err, "第九页尚未发出，Get 不应等待前八页")
		require.Equal(t, int64(1), q.Revision)
		close(release)
		synctest.Wait()
		history := rpc.history()
		require.Len(t, history, 10)
		require.Equal(t, []string{tenantA}, history[8])
		require.Len(t, history[9], 99)
		require.NotContains(t, history[9], tenantA, "同步已完成的租户应从第九页中去重")
	})
}

func TestQuotaCacheDeadlineBackoff(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		rpc := &quotaRPC{answer: func(ctx context.Context, ids []string, n int) (*iamv1.BatchGetTenantQuotasResponse, error) {
			if n == 2 || n == 3 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return quotaAnswer(ids, int64(n)), nil
		}}
		c, clk := cacheForTest(t, rpc)
		a, b := uuid.MustParse(tenantA), uuid.MustParse(quotaTenantB)
		expired, cancel := context.WithTimeout(t.Context(), 0)
		defer cancel()
		_, err := c.Get(expired, a)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		_, err = c.client.BatchGetTenantQuotas(expired, &iamv1.BatchGetTenantQuotasRequest{TenantIds: []string{tenantA}})
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Empty(t, rpc.history(), "调用前已超时不触发回源或退避")
		_, err = c.Get(t.Context(), a)
		require.NoError(t, err)
		c.Reset()
		for _, id := range []uuid.UUID{a, b} {
			ctx, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
			first := startQuotaGet(ctx, c, id)
			synctest.Wait()
			waiter := startQuotaGet(t.Context(), c, id)
			synctest.Wait()
			err = (<-first).err
			stop()
			require.ErrorIs(t, err, context.DeadlineExceeded)
			res := <-waiter
			if id == a {
				require.NoError(t, res.err)
				require.Equal(t, int64(1), res.q.Revision)
			} else {
				require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(res.err))
			}
		}
		clk.Advance(time.Second - time.Nanosecond)
		q, err := c.Get(t.Context(), a)
		require.NoError(t, err)
		require.Equal(t, int64(1), q.Revision, "已超时的回源应保留旧值与退避")
		_, err = c.Get(t.Context(), b)
		require.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err))
		require.Len(t, rpc.history(), 3, "后续请求不能立即重复发起已超时的回源")
		clk.Advance(time.Nanosecond)
		for _, id := range []uuid.UUID{a, b} {
			q, err = c.Get(t.Context(), id)
			require.NoError(t, err)
			require.Greater(t, q.Revision, int64(1))
		}
		require.Len(t, rpc.history(), 5)
	})
}
