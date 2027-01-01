package query

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

func TestExecutorIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var abandoned atomic.Int64
		b := NewBreaker(BreakerOptions{Clock: clock.Real(), Failures: 5})
		e := NewExecutor(3, 2, b, func(n int) { abandoned.Add(int64(n)) })
		one, two := idgen.New(), idgen.New()
		release := make(chan struct{})
		entered := make(chan int, 4)
		var group sync.WaitGroup
		var first []error
		group.Go(func() {
			first = e.Run(t.Context(), one, 4, func(_ context.Context, i int, _ Pending) error {
				entered <- i
				<-release
				return nil
			})
		})
		synctest.Wait()
		require.Len(t, entered, 2)
		var running, handled atomic.Int64
		fast := func(context.Context, int, Pending) error {
			if running.Add(1) > 1 {
				t.Error("名额不足时未顺序执行")
			}
			handled.Add(1)
			running.Add(-1)
			return nil
		}
		require.NoError(t, FirstError(e.Run(t.Context(), one, 6, fast)))
		require.EqualValues(t, 6, handled.Load())
		// 模拟 adapter 超时但驱动仍在等待网络，唯一空闲的名额必须保留。
		done := make(chan struct{})
		deferRelease := func(_ context.Context, _ int, track Pending) error {
			track(done)
			return context.DeadlineExceeded
		}
		for _, err := range e.Run(t.Context(), one, 2, deferRelease) {
			require.ErrorIs(t, err, biz.ErrTimeout)
		}
		require.EqualValues(t, 1, abandoned.Load())
		require.ErrorIs(t, FirstError(e.Run(t.Context(), one, 1, fast)), biz.ErrRateLimited)
		require.NoError(t, FirstError(e.Run(t.Context(), two, 1, fast)))
		close(done)
		synctest.Wait()
		require.Zero(t, abandoned.Load())
		require.NoError(t, FirstError(e.Run(t.Context(), one, 1, fast)))
		close(release)
		group.Wait()
		require.NoError(t, FirstError(first))
		require.Len(t, entered, 4)
		require.Empty(t, e.Run(t.Context(), one, 0, fast))
		e.Close()
		require.ErrorIs(t, FirstError(e.Run(t.Context(), two, 1, fast)), biz.ErrUnavailable)
	})
}

// 名额按折算值占用：大范围语句减少同租户的并发，超过单请求并行上限时按租户上限折算并顺次执行，
// 超时后仍按折算值保留到语句结束。
func TestExecutorCost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := NewExecutor(8, 4, NewBreaker(BreakerOptions{Clock: clock.Real(), Failures: 5}), nil)
		tenant := idgen.New()
		var running, peak atomic.Int64
		release := make(chan struct{})
		var group sync.WaitGroup
		wide := func(count, cost int) {
			group.Go(func() {
				require.NoError(t, FirstError(e.RunCost(t.Context(), tenant, count, cost,
					func(context.Context, int, Pending) error {
						peak.Store(max(peak.Load(), running.Add(1)))
						<-release
						running.Add(-1)
						return nil
					})))
			})
			synctest.Wait()
		}
		one := func(context.Context, int, Pending) error { return nil }
		wide(10, 4)
		require.EqualValues(t, 1, running.Load())
		wide(10, 4)
		require.EqualValues(t, 2, running.Load())
		require.ErrorIs(t, FirstError(e.Run(t.Context(), tenant, 1, one)), biz.ErrRateLimited)
		require.NoError(t, FirstError(e.Run(t.Context(), idgen.New(), 1, one)))
		close(release)
		group.Wait()
		require.EqualValues(t, 2, peak.Load())

		// cost 超过 parallel（4）时按 limit（8）折算，单租户仅能同时执行 1 条重聚合。
		release = make(chan struct{})
		wide(10, 100)
		require.EqualValues(t, 1, running.Load())
		require.ErrorIs(t, e.CheckCapacity(t.Context(), tenant, 8), biz.ErrRateLimited)
		require.ErrorIs(t, FirstError(e.RunCost(t.Context(), tenant, 1, 8, one)), biz.ErrRateLimited)
		require.ErrorIs(t, FirstError(e.Run(t.Context(), tenant, 1, one)), biz.ErrRateLimited)
		require.NoError(t, FirstError(e.Run(t.Context(), idgen.New(), 1, one)))
		close(release)
		group.Wait()

		done := make(chan struct{})
		errs := e.RunCost(t.Context(), tenant, 1, 8, func(_ context.Context, _ int, track Pending) error {
			track(done)
			return context.DeadlineExceeded
		})
		require.ErrorIs(t, FirstError(errs), biz.ErrTimeout)
		require.ErrorIs(t, e.CheckCapacity(t.Context(), tenant, 1), biz.ErrRateLimited)
		require.ErrorIs(t, FirstError(e.Run(t.Context(), tenant, 1, one)), biz.ErrRateLimited)
		close(done)
		synctest.Wait()
		require.NoError(t, e.CheckCapacity(t.Context(), tenant, 8))
		require.NoError(t, FirstError(e.RunCost(t.Context(), tenant, 1, 8, one)))
		e.Close()
		require.Zero(t, e.heavy)
	})
}

// TestExecutorHeavyLaneIsolation 核对多租户并发重聚合受副本级重查询上限约束，且不阻塞其他租户的轻量查询。
func TestExecutorHeavyLaneIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := NewExecutor(8, 4, NewBreaker(BreakerOptions{Clock: clock.Real(), Failures: 5}), nil)
		t1, t2, t3, t4 := idgen.New(), idgen.New(), idgen.New(), idgen.New()
		release := make(chan struct{})
		var group sync.WaitGroup
		startHeavy := func(tenant uuid.UUID, cost int) {
			group.Go(func() {
				require.NoError(t, FirstError(e.RunCost(t.Context(), tenant, 2, cost,
					func(context.Context, int, Pending) error {
						<-release
						return nil
					})))
			})
			synctest.Wait()
		}
		one := func(context.Context, int, Pending) error { return nil }
		// 两个租户各占 1 份重查询名额后，副本级重查询上限（2）已满。
		startHeavy(t1, 8)
		startHeavy(t2, 6)
		require.Equal(t, 2, e.heavy)
		// 第三个租户的重查询被拒绝，且 CheckCapacity 提前拒绝。
		require.ErrorIs(t, e.CheckCapacity(t.Context(), t3, 8), biz.ErrRateLimited)
		require.ErrorIs(t, FirstError(e.RunCost(t.Context(), t3, 1, 8, one)), biz.ErrRateLimited)
		// 其他租户的轻量单设备查询与 t2 剩余的轻量名额均不受重查询上限阻塞。
		require.NoError(t, e.CheckCapacity(t.Context(), t4, 1))
		require.NoError(t, FirstError(e.Run(t.Context(), t4, 4, one)))
		require.NoError(t, FirstError(e.Run(t.Context(), t2, 2, one)))
		// 超时放弃的重查询在底层完成前继续占用重查询名额。
		close(release)
		group.Wait()
		require.Zero(t, e.heavy)

		done1, done2 := make(chan struct{}), make(chan struct{})
		timeout := func(ch <-chan struct{}) Job {
			return func(_ context.Context, _ int, track Pending) error {
				track(ch)
				return context.DeadlineExceeded
			}
		}
		require.ErrorIs(t, FirstError(e.RunCost(t.Context(), t1, 1, 8, timeout(done1))), biz.ErrTimeout)
		require.ErrorIs(t, FirstError(e.RunCost(t.Context(), t2, 1, 8, timeout(done2))), biz.ErrTimeout)
		require.Equal(t, 2, e.heavy)
		require.ErrorIs(t, FirstError(e.RunCost(t.Context(), t3, 1, 8, one)), biz.ErrRateLimited)
		require.NoError(t, FirstError(e.Run(t.Context(), t4, 1, one)))
		close(done1)
		synctest.Wait()
		require.Equal(t, 1, e.heavy)
		require.NoError(t, FirstError(e.RunCost(t.Context(), t3, 1, 8, one)))
		close(done2)
		synctest.Wait()
		require.Zero(t, e.heavy)
		e.Close()
	})
}

func TestIndependentProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewFake(time.Now())
		var probes int
		var fault error
		var transitions []bool
		b := NewBreaker(BreakerOptions{
			Clock: clk, Failures: 5, OpenDuration: 10 * time.Second, ProbeTimeout: time.Second,
			Probe:    func(context.Context) error { probes++; return fault },
			OnChange: func(open bool) { transitions = append(transitions, open) },
		})
		ctx, cancel := context.WithCancel(t.Context())
		var group sync.WaitGroup
		group.Go(func() { _ = b.Run(ctx) })
		for range 10 {
			b.observe(context.DeadlineExceeded)
		}
		synctest.Wait()
		require.False(t, b.IsOpen())
		require.Equal(t, 1, probes)
		fault = biz.ErrUnavailable
		for range 5 {
			b.observe(context.DeadlineExceeded)
		}
		synctest.Wait()
		require.Equal(t, 1, probes)
		clk.Advance(time.Second)
		synctest.Wait()
		require.True(t, b.IsOpen())
		require.Equal(t, 2, probes)
		b.observe(nil)
		e := NewExecutor(8, 4, b, nil)
		tenant := idgen.New()
		require.ErrorIs(t, FirstError(e.Run(ctx, tenant, 2, nil)), biz.ErrUnavailable)
		clk.Advance(10 * time.Second)
		synctest.Wait()
		require.True(t, b.IsOpen())
		require.Equal(t, 3, probes)
		fault = nil
		clk.Advance(10 * time.Second)
		synctest.Wait()
		require.False(t, b.IsOpen())
		require.Equal(t, 4, probes)
		disconnect := func(context.Context, int, Pending) error { return ErrDisconnected }
		errs := e.Run(ctx, tenant, 5, disconnect)
		require.ErrorIs(t, FirstError(errs), biz.ErrUnavailable)
		require.True(t, b.IsOpen())
		require.Equal(t, []bool{true, false, true}, transitions)
		cancel()
		group.Wait()
		require.ErrorIs(t, FirstError(e.Run(ctx, tenant, 1, disconnect)), context.Canceled)
		e.Close()
	})
}

func TestExecutorWorkloadBudgets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := NewExecutor(8, 4, NewBreaker(BreakerOptions{Clock: clock.Real(), Failures: 5}), nil)
		done := make(chan struct{})
		hold := func(_ context.Context, _ int, track Pending) error { track(done); return nil }
		run := func(key workKey, n int) error {
			return FirstError(e.Run(WithWorkload(t.Context(), key.class), key.tenant, n, hold))
		}
		for range 4 {
			key := workKey{idgen.New(), ArchiveCheck}
			require.NoError(t, run(key, 1))
			require.ErrorIs(t, run(key, 1), biz.ErrRateLimited)
		}
		require.ErrorIs(t, run(workKey{idgen.New(), ArchiveCheck}, 1), biz.ErrRateLimited)
		for range 2 {
			id := idgen.New()
			for _, w := range []Workload{RuleAggregate, Export, Rollup} {
				key := workKey{id, w}
				require.NoError(t, run(key, w.limit()))
				require.ErrorIs(t, run(key, 1), biz.ErrRateLimited)
			}
		}
		require.ErrorIs(t, run(workKey{idgen.New(), Rollup}, 1), biz.ErrRateLimited)
		require.NoError(t, run(workKey{idgen.New(), Interactive}, 1))
		close(done)
		synctest.Wait()
		e.Close()
		require.Empty(t, e.classes)
		require.Zero(t, e.background)
		require.Zero(t, e.checks)
	})
}
