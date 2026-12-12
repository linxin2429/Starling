package data

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// TestQueryLimiter 覆盖按租户的范围查询并发（D16）：同租户同类别超出被拒并计数，释放后恢复；不同租户、不同类别互不影响。
func TestQueryLimiter(t *testing.T) {
	t.Parallel()
	m, err := NewMetrics(nil)
	require.NoError(t, err)
	l := NewQueryLimiter(2, 3*time.Second, m)
	ctx := context.Background()
	a, b := uuid.Must(uuid.NewV7()), uuid.Must(uuid.NewV7())

	r1, err := l.Acquire(ctx, a, biz.QueryOpList)
	require.NoError(t, err)
	r2, err := l.Acquire(ctx, a, biz.QueryOpList)
	require.NoError(t, err)

	// 同租户同类别超出：立即被拒（不等待），RATE_LIMITED 带 retry_after_ms，计数一次
	_, err = l.Acquire(ctx, a, biz.QueryOpList)
	e := errorx.From(err)
	assert.Equal(t, errorx.CodeResourceExhausted, e.Code())
	assert.Equal(t, errorx.ReasonRateLimited, e.Reason())
	assert.Equal(t, "3000", e.Metadata()["retry_after_ms"])
	assert.InDelta(t, 1, testutil.ToFloat64(m.queryRejections.WithLabelValues("list")), 0)

	// 不同租户、不同类别各自计数
	rb, err := l.Acquire(ctx, b, biz.QueryOpList)
	require.NoError(t, err, "其他租户不受影响")
	rt, err := l.Acquire(ctx, a, biz.QueryOpTargets)
	require.NoError(t, err, "设备集合解析与北向列表分别计数")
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
	l.mu.Lock()
	assert.Empty(t, l.inFlight, "计数归零的键被删除")
	l.mu.Unlock()
}

// TestQueryLimiterConcurrent 并发获取时恰好有上限个成功，全部释放后计数回到 0。
func TestQueryLimiterConcurrent(t *testing.T) {
	t.Parallel()
	l := NewQueryLimiter(3, time.Second, nil)
	tenant := uuid.Must(uuid.NewV7())
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		releases []func()
	)
	for range 64 {
		wg.Go(func() {
			release, err := l.Acquire(context.Background(), tenant, biz.QueryOpList)
			if err != nil {
				return
			}
			mu.Lock()
			releases = append(releases, release)
			mu.Unlock()
		})
	}
	wg.Wait()
	assert.Len(t, releases, 3, "持有期间只有上限个获取成功")
	for _, release := range releases {
		release()
	}
	l.mu.Lock()
	assert.Empty(t, l.inFlight)
	l.mu.Unlock()
}
