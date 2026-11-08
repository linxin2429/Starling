package ratelimit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

func TestLimitValidate(t *testing.T) {
	t.Parallel()
	assert.NoError(t, PerSecond(10).Validate())
	assert.Equal(t, Limit{Rate: 5, Burst: 5, Period: time.Minute}, PerMinute(5))
	assert.Equal(t, Limit{Rate: 5, Burst: 5, Period: time.Hour}, PerHour(5))
	assert.Equal(t, "10/1s (burst 10)", PerSecond(10).String())
	for _, l := range []Limit{{}, {Rate: 1, Burst: 0, Period: time.Second}, {Rate: 1, Burst: 1}, {Rate: -1, Burst: 1, Period: 1}} {
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(l.Validate()), l.String())
	}
}

func TestResultErr(t *testing.T) {
	t.Parallel()
	require.NoError(t, Result{Allowed: true}.Err())
	err := Result{RetryAfter: 1500*time.Microsecond + 100*time.Millisecond}.Err()
	require.ErrorIs(t, err, ErrRateLimited)
	assert.Equal(t, errorx.CodeResourceExhausted, errorx.CodeOf(err))
	assert.Equal(t, errorx.ReasonRateLimited, errorx.ReasonOf(err))
	assert.Equal(t, "102", errorx.From(err).Metadata()["retry_after_ms"], "向上取整到毫秒")
}

func TestLocal(t *testing.T) {
	t.Parallel()
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	type step struct {
		advance    time.Duration
		n          int
		allowed    bool
		remaining  int
		retryAfter time.Duration
	}
	tests := []struct {
		name  string
		limit Limit
		steps []step
	}{
		{
			name: "burst_then_refill", limit: PerSecond(10),
			steps: []step{
				{n: 10, allowed: true, remaining: 0},
				{n: 1, allowed: false, remaining: 0, retryAfter: 100 * time.Millisecond},
				{advance: 100 * time.Millisecond, n: 1, allowed: true, remaining: 0},
				{advance: 500 * time.Millisecond, n: 0, allowed: true, remaining: 5},
				{n: 6, allowed: false, remaining: 5, retryAfter: 100 * time.Millisecond},
				{n: 5, allowed: true, remaining: 0},
				{advance: time.Hour, n: 0, allowed: true, remaining: 10},
			},
		},
		{
			name: "burst_larger_than_rate", limit: Limit{Rate: 1, Burst: 3, Period: time.Minute},
			steps: []step{
				{n: 1, allowed: true, remaining: 2},
				{n: 2, allowed: true, remaining: 0},
				{n: 1, allowed: false, remaining: 0, retryAfter: time.Minute},
				{advance: 30 * time.Second, n: 1, allowed: false, remaining: 0, retryAfter: 30 * time.Second},
				{advance: 30 * time.Second, n: 1, allowed: true, remaining: 0},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			clk := clock.NewFake(start)
			l := NewLocal(0, WithClock(clk))
			for i, s := range tt.steps {
				clk.Advance(s.advance)
				res, err := l.AllowN(t.Context(), "k", tt.limit, s.n)
				require.NoError(t, err, "step %d", i)
				assert.Equal(t, s.allowed, res.Allowed, "step %d", i)
				assert.Equal(t, s.remaining, res.Remaining, "step %d", i)
				assert.Equal(t, s.retryAfter, res.RetryAfter, "step %d", i)
				assert.Equal(t, tt.limit, res.Limit)
				assert.Equal(t, s.allowed, res.Err() == nil)
			}
		})
	}
}

func TestLocalResetAfterAndKeys(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	l := NewLocal(2, WithClock(clk))
	ctx := t.Context()
	res, err := l.AllowN(ctx, "a", PerSecond(10), 4)
	require.NoError(t, err)
	assert.Equal(t, 400*time.Millisecond, res.ResetAfter)

	res, err = Allow(ctx, l, "b", PerSecond(1))
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	res, err = Allow(ctx, l, "b", PerSecond(1))
	require.NoError(t, err)
	assert.False(t, res.Allowed, "key 之间独立计数")

	_, err = Allow(ctx, l, "c", PerSecond(1)) // 淘汰最久未使用的 a
	require.NoError(t, err)
	assert.Equal(t, 2, l.Len())
	res, err = l.AllowN(ctx, "a", PerSecond(10), 0)
	require.NoError(t, err)
	assert.Equal(t, 10, res.Remaining, "被淘汰的 key 从满桶开始")
}

func TestLocalLimitChange(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	l := NewLocal(10, WithClock(clk))
	ctx := t.Context()
	res, err := l.AllowN(ctx, "k", PerSecond(10), 10)
	require.NoError(t, err)
	assert.Equal(t, 0, res.Remaining)

	res, err = l.AllowN(ctx, "k", Limit{Rate: 100, Burst: 100, Period: time.Second}, 1)
	require.NoError(t, err)
	assert.False(t, res.Allowed, "调整阈值保留已消耗的令牌")
	clk.Advance(10 * time.Millisecond)
	res, err = l.AllowN(ctx, "k", Limit{Rate: 100, Burst: 100, Period: time.Second}, 1)
	require.NoError(t, err)
	assert.True(t, res.Allowed, "按新速率恢复")
}

func TestArgumentErrors(t *testing.T) {
	t.Parallel()
	l := NewLocal(10)
	ctx := t.Context()
	_, err := l.AllowN(ctx, "k", PerSecond(5), 6)
	require.ErrorIs(t, err, ErrCostExceedsBurst)
	_, err = l.AllowN(ctx, "k", PerSecond(5), -1)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = l.AllowN(ctx, "k", Limit{}, 1)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = NewValkey(nil).AllowN(ctx, "k", PerSecond(5), 6)
	require.ErrorIs(t, err, ErrCostExceedsBurst, "参数错误不访问 Valkey")
}

func TestLocalConcurrent(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	l := NewLocal(100, WithClock(clk))
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for range 50 {
				res, err := Allow(context.Background(), l, "hot", PerSecond(100))
				if err == nil && res.Allowed {
					allowed.Add(1)
				}
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int64(100), allowed.Load(), "时间不变时恰好放行 burst 次")
}

// stubLimiter 返回预设结果。
type stubLimiter struct {
	res   Result
	err   error
	calls int
}

func (s *stubLimiter) AllowN(context.Context, string, Limit, int) (Result, error) {
	s.calls++
	return s.res, s.err
}

func TestFallback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	secondary := &stubLimiter{res: Result{Allowed: true, Remaining: 7}}

	ok := &stubLimiter{res: Result{Allowed: false}}
	res, err := Fallback(ok, secondary, nil).AllowN(ctx, "k", PerSecond(1), 1)
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	assert.Equal(t, 0, secondary.calls)

	var reported []error
	broken := &stubLimiter{err: errors.New("连接被拒绝")}
	f := Fallback(broken, secondary, func(_ context.Context, err error) { reported = append(reported, err) })
	res, err = f.AllowN(ctx, "k", PerSecond(1), 1)
	require.NoError(t, err)
	assert.Equal(t, 7, res.Remaining)
	assert.Len(t, reported, 1)

	argErr := &stubLimiter{err: ErrCostExceedsBurst}
	_, err = Fallback(argErr, secondary, nil).AllowN(ctx, "k", PerSecond(1), 1)
	require.ErrorIs(t, err, ErrCostExceedsBurst, "参数错误不降级")
	assert.Equal(t, 1, secondary.calls)
}

func TestValkeyUnavailable(t *testing.T) {
	t.Parallel()
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: time.Second})
	t.Cleanup(func() { _ = client.Close() })
	v := NewValkey(client, WithKeyPrefix("test:"))
	_, err := v.AllowN(t.Context(), "k", PerSecond(1), 1)
	require.Error(t, err)

	// Valkey 故障时降级到本地限流。
	res, err := Fallback(v, NewLocal(10), nil).AllowN(t.Context(), "k", PerSecond(1), 1)
	require.NoError(t, err)
	assert.True(t, res.Allowed)
}

func TestParseResult(t *testing.T) {
	t.Parallel()
	l := PerSecond(10)
	res, err := parseResult(l, []any{int64(0), int64(3), "0.25", "0.5"})
	require.NoError(t, err)
	assert.Equal(t, Result{Limit: l, Remaining: 3, RetryAfter: 250 * time.Millisecond, ResetAfter: 500 * time.Millisecond}, res)
	res, err = parseResult(l, []any{int64(1), int64(-1), "0", "1e-7"})
	require.NoError(t, err)
	assert.True(t, res.Allowed)
	assert.Equal(t, 0, res.Remaining)
	assert.Equal(t, time.Microsecond, res.ResetAfter, "向上取整到微秒")

	bad := [][]any{
		{int64(1)},
		{"1", int64(1), "0", "0"},
		{int64(1), int64(1), "x", "0"},
		{int64(1), int64(1), "0", "y"},
	}
	for _, out := range bad {
		_, err := parseResult(l, out)
		assert.Error(t, err, "%v", out)
	}
}

func TestInstrument(t *testing.T) {
	t.Parallel()
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg)
	require.NoError(t, err)
	_, err = NewMetrics(reg)
	require.Error(t, err)

	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	l := Instrument(NewLocal(10, WithClock(clk)), m, "api_tenant")
	ctx := t.Context()
	_, _ = Allow(ctx, l, "k", PerSecond(1))
	_, _ = Allow(ctx, l, "k", PerSecond(1))
	_, _ = l.AllowN(ctx, "k", PerSecond(1), 5)
	assert.InDelta(t, 1, testutil.ToFloat64(m.requests.WithLabelValues("api_tenant", "allowed")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.requests.WithLabelValues("api_tenant", "limited")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(m.requests.WithLabelValues("api_tenant", "error")), 0)
}
