package data

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// TestQueryLimiter 覆盖按租户的范围查询并发（D16）：同租户同类别等待超时后被拒并计数，释放后恢复；不同租户、不同类别
// 互不影响。
func TestQueryLimiter(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, err := NewMetrics(nil)
		require.NoError(t, err)
		l := NewQueryLimiter(2, 3*time.Second, m)
		ctx := t.Context()
		a, b := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())
		r1, err := l.Acquire(ctx, a, biz.QueryOpList)
		require.NoError(t, err)
		r2, err := l.Acquire(ctx, a, biz.QueryOpList)
		require.NoError(t, err)

		// 同租户同类别超出：等满 queryWait 后被拒，RATE_LIMITED 带 retry_after_ms，计数一次
		start := time.Now()
		_, err = l.Acquire(ctx, a, biz.QueryOpList)
		assert.Equal(t, queryWait, time.Since(start))
		e := errorx.From(err)
		assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
		assert.Equal(t, errorx.ReasonRateLimited, e.Reason())
		assert.Equal(t, "3000", e.Metadata()["retry_after_ms"])
		assert.InDelta(t, 1, testutil.ToFloat64(m.queryRejections.WithLabelValues("list")), 0)

		// 不同租户、不同类别各自计数，不等待
		start = time.Now()
		rb, err := l.Acquire(ctx, b, biz.QueryOpList)
		require.NoError(t, err, "其他租户不受影响")
		rt, err := l.Acquire(ctx, a, biz.QueryOpTargets)
		require.NoError(t, err, "设备集合解析与北向列表分别计数")
		assert.Zero(t, time.Since(start))
		assert.InDelta(t, 0, testutil.ToFloat64(m.queryRejections.WithLabelValues("targets")), 0)

		// 释放后恢复；release 重复调用只生效一次
		r1()
		r1()
		r3, err := l.Acquire(ctx, a, biz.QueryOpList)
		require.NoError(t, err, "释放后恢复")
		_, err = l.Acquire(ctx, a, biz.QueryOpList)
		require.Error(t, err, "重复 release 不会多释放名额")
		assert.InDelta(t, 2, testutil.ToFloat64(m.queryRejections.WithLabelValues("list")), 0)

		for _, release := range []func(){r2, r3, rb, rt} {
			release()
		}
		assert.Empty(t, l.slots, "没有请求持有或等待的键被删除")
	})
}

// TestQueryLimiterWaits 覆盖瞬时并发：超出名额的请求按到达顺序等到名额，不被拒绝，同时执行的数量不超过上限。
func TestQueryLimiterWaits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, err := NewMetrics(nil)
		require.NoError(t, err)
		l := NewQueryLimiter(1, time.Second, m)
		tenant := uuid.Must(uuid.NewV7())
		running, peak := 0, 0
		var order []int
		for i := range 64 {
			go func() {
				release, err := l.Acquire(t.Context(), tenant, biz.QueryOpTargets)
				if !assert.NoError(t, err) {
					return
				}
				l.mu.Lock()
				running++
				peak = max(peak, running)
				order = append(order, i)
				l.mu.Unlock()
				time.Sleep(2 * time.Millisecond)
				l.mu.Lock()
				running--
				l.mu.Unlock()
				release()
			}()
			synctest.Wait() // 固定到达顺序
		}
		time.Sleep(queryWait)
		synctest.Wait()
		assert.Len(t, order, 64)
		assert.IsIncreasing(t, order)
		assert.Equal(t, 1, peak)
		assert.InDelta(t, 0, testutil.ToFloat64(m.queryRejections.WithLabelValues("targets")), 0)
		assert.Empty(t, l.slots)
	})
}

// TestQueryLimiterCanceled 覆盖等待期间请求取消或到期：原样返回请求自身的错误，不计为拒绝。
func TestQueryLimiterCanceled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m, err := NewMetrics(nil)
		require.NoError(t, err)
		l := NewQueryLimiter(1, time.Second, m)
		tenant := uuid.Must(uuid.NewV7())
		release, err := l.Acquire(t.Context(), tenant, biz.QueryOpTargets)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), queryWait/2)
		defer cancel()
		_, err = l.Acquire(ctx, tenant, biz.QueryOpTargets)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.InDelta(t, 0, testutil.ToFloat64(m.queryRejections.WithLabelValues("targets")), 0)
		release()
		assert.Empty(t, l.slots)
	})
}
