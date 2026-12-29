package ratelimit

import (
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

func TestLocalReserveN(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name          string
		used, n       int
		maxWait, wait time.Duration
		retry         string
	}{
		{"只用突发", 3, 5, 0, 0, ""},
		{"部分等待", 7, 3, time.Second, 500 * time.Millisecond, ""},
		{"恰好两秒", 8, 8, 2 * time.Second, 2 * time.Second, ""},
		{"超时一纳秒", 8, 8, 2*time.Second - time.Nanosecond, 0, "2000"},
		{"不允许等待", 4, 5, 0, 0, "250"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(1234, 0))
			l := NewLocal(1, WithClock(clk))
			limit := Limit{Rate: 4, Burst: 8, Period: time.Second}
			res, err := l.AllowN(t.Context(), "key", limit, tt.used)
			require.NoError(t, err)
			require.True(t, res.Allowed)
			before, err := l.AllowN(t.Context(), "key", limit, 0)
			require.NoError(t, err)
			wait, cancel, err := l.ReserveN("key", limit, tt.n, tt.maxWait)
			assert.Equal(t, tt.wait, wait)
			if tt.retry != "" {
				require.ErrorIs(t, err, ErrRateLimited)
				assert.Equal(t, tt.retry, errorx.From(err).Metadata()["retry_after_ms"])
				assert.Nil(t, cancel)
			} else {
				require.NoError(t, err)
				after, err := l.AllowN(t.Context(), "key", limit, 0)
				require.NoError(t, err)
				assert.Equal(t, before.ResetAfter+time.Duration(tt.n)*250*time.Millisecond, after.ResetAfter)
				cancel()
				cancel()
			}
			after, err := l.AllowN(t.Context(), "key", limit, 0)
			require.NoError(t, err)
			assert.Equal(t, before, after, "超出上限或放弃使用均不应占用本次额度")
			assert.Zero(t, clk.Waiters(), "预约函数不自行等待")
		})
	}
}

func TestLocalReserveThreeBuckets(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(3, WithClock(clk))
	// 后一层拒绝时，前两层的即时预约和未来预约都应归还。
	const cost = 64 << 10
	limit := PerSecond(cost)
	for _, key := range []string{"tenant", "replica"} {
		_, _, err := l.ReserveN(key, limit, cost, 0)
		require.NoError(t, err)
	}
	_, _, err := l.ReserveN("replica", limit, cost, time.Second)
	require.NoError(t, err)
	wait, releaseConnection, err := l.ReserveN("connection", limit, cost, time.Second)
	require.NoError(t, err)
	require.Zero(t, wait)
	wait, releaseTenant, err := l.ReserveN("tenant", limit, cost, time.Second)
	require.NoError(t, err)
	require.Equal(t, time.Second, wait)
	_, _, err = l.ReserveN("replica", limit, cost, time.Second)
	require.ErrorIs(t, err, ErrRateLimited)
	clk.Advance(125 * time.Millisecond)
	releaseTenant()
	releaseConnection()

	for key, expected := range map[string]time.Duration{
		"connection": 0,
		"tenant":     875 * time.Millisecond,
		"replica":    1875 * time.Millisecond,
	} {
		wait, _, err := l.ReserveN(key, limit, cost, expected)
		require.NoError(t, err, key)
		assert.Equal(t, expected, wait, key)
	}
}

func TestLocalReserveInterleavedRefunds(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		elapsed time.Duration
		reverse bool
	}{
		{"即时预约顺序归还", time.Microsecond, false},
		{"即时预约倒序归还", time.Microsecond, true},
		{"部分自然补充", 125 * time.Millisecond, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(1234, 0))
			l := NewLocal(1, WithClock(clk))
			limit := PerSecond(8)
			_, first, err := l.ReserveN("tenant", limit, 4, 0)
			require.NoError(t, err)
			clk.Advance(tt.elapsed)
			_, second, err := l.ReserveN("tenant", limit, 4, 0)
			require.NoError(t, err)
			if tt.reverse {
				first, second = second, first
			}
			first()
			second()
			first()
			res, err := l.AllowN(t.Context(), "tenant", limit, 0)
			require.NoError(t, err)
			require.Equal(t, limit.Burst, res.Remaining)
			require.Zero(t, res.ResetAfter)
			res, err = l.AllowN(t.Context(), "tenant", limit, limit.Burst)
			require.NoError(t, err)
			require.True(t, res.Allowed)
			res, err = l.AllowN(t.Context(), "tenant", limit, 1)
			require.NoError(t, err)
			require.False(t, res.Allowed, "自然补充与撤销之和不能突破突发上限")
		})
	}
}

func TestLocalReserveRefundWithOutstandingWait(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	limit := PerSecond(8)
	_, err := l.AllowN(t.Context(), "tenant", limit, 8)
	require.NoError(t, err)
	_, first, err := l.ReserveN("tenant", limit, 4, time.Second)
	require.NoError(t, err)
	clk.Advance(125 * time.Millisecond)
	wait, _, err := l.ReserveN("tenant", limit, 4, time.Second)
	require.NoError(t, err)
	require.Equal(t, 875*time.Millisecond, wait)
	first()
	res, err := l.AllowN(t.Context(), "tenant", limit, 5)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, 1, res.Remaining, "已补充的令牌可用，后一个请求仍按原时刻扣减")
	require.Equal(t, time.Second, res.RetryAfter, "总共需要九个令牌，已有一个")
	clk.Advance(wait)
	res, err = l.AllowN(t.Context(), "tenant", limit, 0)
	require.NoError(t, err)
	require.Equal(t, 4, res.Remaining)
}

func TestLocalReserveRefundLimits(t *testing.T) {
	t.Parallel()
	const key = "tenant"
	limit := PerSecond(8)
	t.Run("旧预约不可冲抵满桶后的消费", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1234, 0))
		l := NewLocal(1, WithClock(clk))
		_, release, err := l.ReserveN(key, limit, 8, 0)
		require.NoError(t, err)
		clk.Advance(time.Second)
		_, _, err = l.ReserveN(key, limit, 8, 0)
		require.NoError(t, err)
		release()
		res, err := l.AllowN(t.Context(), key, limit, 0)
		require.NoError(t, err)
		require.Zero(t, res.Remaining)
	})
	t.Run("突发收窄后不能保留超额退款", func(t *testing.T) {
		l := NewLocal(1, WithClock(clock.NewFake(time.Unix(1234, 0))))
		_, release, err := l.ReserveN(key, limit, 8, 0)
		require.NoError(t, err)
		_, err = l.AllowN(t.Context(), key, PerSecond(4), 0)
		require.NoError(t, err)
		release()
		res, err := l.AllowN(t.Context(), key, limit, 0)
		require.NoError(t, err)
		require.Equal(t, 4, res.Remaining)
	})
	t.Run("封顶后保留半个令牌的精度", func(t *testing.T) {
		clk := clock.NewFake(time.Unix(1234, 0))
		l := NewLocal(1, WithClock(clk))
		_, release, err := l.ReserveN(key, limit, 8, 0)
		require.NoError(t, err)
		const half = time.Second / 16
		clk.Advance(half)
		release()
		res, err := l.AllowN(t.Context(), key, limit, 8)
		require.NoError(t, err)
		require.True(t, res.Allowed)
		clk.Advance(half)
		res, err = l.AllowN(t.Context(), key, limit, 1)
		require.NoError(t, err)
		require.Equal(t, half, res.RetryAfter)
	})
}

func TestLocalReserveRefundAcrossCharges(t *testing.T) {
	t.Parallel()
	conn := Limit{Rate: 2 << 20, Burst: 1 << 20, Period: time.Second}
	for _, tt := range []struct {
		name          string
		first, second Limit
		a, b          int
		elapsed       time.Duration
	}{
		{"部分补充后其他请求占用突发", conn, conn, 128 << 10, 128 << 10, time.Second / 32},
		{"收窄后其他请求占用新突发", PerSecond(8), PerSecond(4), 5, 3, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clk := clock.NewFake(time.Unix(1234, 0))
			l := NewLocal(1, WithClock(clk))
			_, refund, err := l.ReserveN("conn", tt.first, tt.a, 0)
			require.NoError(t, err)
			clk.Advance(tt.elapsed)
			_, _, err = l.ReserveN("conn", tt.second, tt.b, 0)
			require.NoError(t, err)
			refund()
			res, err := l.AllowN(t.Context(), "conn", tt.second, 0)
			require.NoError(t, err)
			require.Equal(t, tt.second.Burst-tt.b, res.Remaining)
		})
	}
}

func TestLocalReservePreservesScheduledBandwidth(t *testing.T) {
	t.Parallel()
	const cost = 128 << 10
	conn := Limit{Rate: 2 << 20, Burst: 1 << 20, Period: time.Second}
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	reserve := func() (time.Duration, func()) {
		t.Helper()
		wait, release, err := l.ReserveN("conn", conn, cost, 2*time.Second)
		require.NoError(t, err)
		return wait, release
	}
	for range 8 {
		wait, _ := reserve()
		require.Zero(t, wait)
	}
	// 第一组等待中的分片被后级拒绝。其后八片仍在原时刻使用带宽。
	releases := make([]func(), 0, 8)
	for range 8 {
		_, release := reserve()
		releases = append(releases, release)
	}
	arrivals := make([]time.Duration, 0, 16)
	for range 8 {
		wait, _ := reserve()
		arrivals = append(arrivals, wait)
	}
	for _, release := range releases {
		release()
	}
	for range 8 {
		wait, _ := reserve()
		arrivals = append(arrivals, wait)
	}
	slices.Sort(arrivals)
	for i, start := range arrivals {
		for j, end := range arrivals[i:] {
			budget := conn.Burst + int((end-start).Seconds()*float64(conn.Rate))
			require.LessOrEqual(t, (j+1)*cost, budget, "区间 %v 至 %v", start, end)
		}
	}
}

func TestLocalReserveReusesCanceledSlots(t *testing.T) {
	t.Parallel()
	conn := Limit{Rate: 2 << 20, Burst: 1 << 20, Period: time.Second}
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	const cost = 128 << 10
	var releases [40]func()
	for i := range releases {
		_, release, err := l.ReserveN("conn", conn, cost, 2*time.Second)
		require.NoError(t, err)
		releases[i] = release
	}
	// 保留突发的八片和最后八片，重新安排中间的 24 片。
	const elapsed = 125 * time.Microsecond
	clk.Advance(elapsed)
	for _, release := range releases[8:32] {
		release()
	}
	for i := range 24 {
		wait, _, err := l.ReserveN("conn", conn, cost, 2*time.Second)
		require.NoError(t, err)
		require.Equal(t, time.Duration(i+1)*time.Second/16-elapsed, wait)
	}
	_, _, err := l.ReserveN("conn", conn, cost, 2*time.Second)
	require.ErrorIs(t, err, ErrRateLimited)
}

func TestLocalReserveFractionalBalanceOnRateChange(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	_, _, err := l.ReserveN("key", PerSecond(1), 1, 0)
	require.NoError(t, err)
	clk.Advance(time.Second / 2)
	limit := Limit{Rate: 1, Burst: 1, Period: time.Nanosecond}
	wait, _, err := l.ReserveN("key", limit, 1, time.Nanosecond)
	require.NoError(t, err)
	require.Equal(t, time.Nanosecond, wait, "旧速率补充的半个令牌不能直接进位")
}

func TestLocalReserveAtWaitLimit(t *testing.T) {
	t.Parallel()
	conn := Limit{Rate: 2 << 20, Burst: 1 << 20, Period: time.Second}
	l := NewLocal(1, WithClock(clock.NewFake(time.Unix(1234, 0))))
	for range 69 {
		_, _, err := l.ReserveN("conn", conn, 75000, 2*time.Second)
		require.NoError(t, err)
	}
	// 最后一片使总量恰好等于突发加两秒补充。
	wait, _, err := l.ReserveN("conn", conn, (5<<20)-69*75000, 2*time.Second)
	require.NoError(t, err)
	require.Equal(t, 2*time.Second, wait)
}

func TestLocalReserveShrinkBeforeUse(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	_, _, err := l.ReserveN("key", PerSecond(8), 8, 0)
	require.NoError(t, err)
	wait, _, err := l.ReserveN("key", PerSecond(8), 8, time.Second)
	require.NoError(t, err)
	res, err := l.AllowN(t.Context(), "key", PerSecond(4), 1)
	require.NoError(t, err)
	require.Equal(t, 2250*time.Millisecond, res.RetryAfter)
	clk.Advance(wait)
	res, err = l.AllowN(t.Context(), "key", PerSecond(4), 1)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, 1250*time.Millisecond, res.RetryAfter, "已承诺的 8 个令牌在原时刻扣完")
	clk.Advance(res.RetryAfter)
	res, err = l.AllowN(t.Context(), "key", PerSecond(4), 1)
	require.NoError(t, err)
	require.True(t, res.Allowed)
}

func TestLocalReserveRemainingAfterShrink(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	limit := PerSecond(8)
	_, _, err := l.ReserveN("key", limit, 8, 0)
	require.NoError(t, err)
	_, refund, err := l.ReserveN("key", limit, 8, time.Second)
	require.NoError(t, err)
	_, _, err = l.ReserveN("key", limit, 8, 2*time.Second)
	require.NoError(t, err)
	refund()
	clk.Advance(time.Second / 2)
	limit.Burst = 4
	res, err := l.AllowN(t.Context(), "key", limit, 0)
	require.NoError(t, err)
	require.Zero(t, res.Remaining, "尚未兑现的预约会透支新突发上限")
	res, err = l.AllowN(t.Context(), "key", limit, 1)
	require.NoError(t, err)
	require.False(t, res.Allowed)
	require.Equal(t, 2125*time.Millisecond, res.RetryAfter)
}

func TestLocalReserveConcurrentRefunds(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	limit := PerSecond(64)
	var releases []func()
	for i := range limit.Burst {
		clk.Advance(time.Microsecond)
		_, release, err := l.ReserveN("tenant", limit, 1, 0)
		require.NoError(t, err)
		if i%2 == 0 {
			releases = append(releases, release)
		}
	}
	var wg sync.WaitGroup
	for _, release := range releases {
		wg.Go(release)
		wg.Go(release)
	}
	wg.Wait()
	res, err := l.AllowN(t.Context(), "tenant", limit, 0)
	require.NoError(t, err)
	require.Equal(t, len(releases), res.Remaining)
}

// BenchmarkLocalOTARefund 模拟同租户的两次分片下载均在后级桶被拒绝。
func BenchmarkLocalOTARefund(b *testing.B) {
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	const cost = 64 << 10
	limit := PerSecond(2 * cost)
	var lost int64
	b.ReportAllocs()
	for b.Loop() {
		_, first, err := l.ReserveN("tenant", limit, cost, 0)
		if err != nil {
			b.Fatal(err)
		}
		clk.Advance(time.Microsecond)
		_, second, err := l.ReserveN("tenant", limit, cost, 0)
		if err != nil {
			b.Fatal(err)
		}
		first()
		second()
		res, err := l.AllowN(b.Context(), "tenant", limit, 0)
		if err != nil {
			b.Fatal(err)
		}
		lost += int64(limit.Burst - res.Remaining)
		clk.Advance(time.Second)
	}
	b.ReportMetric(float64(lost)/float64(b.N), "unreturned-bytes/op")
}

func TestLocalReserveNArguments(t *testing.T) {
	t.Parallel()
	l := NewLocal(1)
	limit := PerSecond(2)
	for _, tt := range []struct {
		name    string
		limit   Limit
		n       int
		maxWait time.Duration
	}{
		{"规则非法", Limit{}, 1, 0},
		{"负数量", limit, -1, 0},
		{"超过突发", limit, 3, time.Hour},
		{"负等待上限", limit, 1, -1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			wait, cancel, err := l.ReserveN("key", tt.limit, tt.n, tt.maxWait)
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			assert.Nil(t, cancel)
			assert.Zero(t, wait)
		})
	}
	wait, cancel, err := l.ReserveN("key", limit, 0, 0)
	require.NoError(t, err)
	assert.Zero(t, wait)
	cancel()
	assert.Zero(t, l.Len(), "非法请求与零额度不占用桶")
}

func TestLocalReserveConcurrent(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	limit := PerSecond(64)
	_, release, err := l.ReserveN("key", limit, 1, 0)
	require.NoError(t, err)
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for range 128 {
		wg.Go(func() {
			release()
			if _, _, err := l.ReserveN("key", limit, 1, 0); err == nil {
				admitted.Add(1)
			} else {
				assert.ErrorIs(t, err, ErrRateLimited)
			}
		})
	}
	wg.Wait()
	assert.Equal(t, int64(limit.Burst), admitted.Load(), "并发撤销同一预约只退还一次")
}

func TestLocalReserveEvictionAndLimitChange(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	_, cancel, err := l.ReserveN("key", PerSecond(1), 1, 0)
	require.NoError(t, err)
	_, _, err = l.ReserveN("other", PerSecond(1), 1, 0)
	require.NoError(t, err)
	_, _, err = l.ReserveN("key", PerSecond(1), 1, 0)
	require.NoError(t, err)
	cancel() // 原桶已淘汰，撤销不能退到新桶。
	wait, _, err := l.ReserveN("key", PerSecond(2), 1, time.Second)
	require.NoError(t, err)
	assert.Equal(t, 500*time.Millisecond, wait, "调整速率保留已消耗的令牌")
	clk.Advance(wait)
	res, err := l.AllowN(t.Context(), "key", PerSecond(2), 1)
	require.NoError(t, err)
	assert.False(t, res.Allowed, "到期额度已被成功预约")
	assert.Equal(t, 500*time.Millisecond, res.RetryAfter)
}

// 同一桶内被拒绝的请求不会阻止先前的即时预约归还额度。
func TestLocalReserveCancelAfterRejection(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	limit := PerSecond(8)
	_, err := l.AllowN(t.Context(), "key", limit, 4)
	require.NoError(t, err)
	_, cancel, err := l.ReserveN("key", limit, 4, 0)
	require.NoError(t, err)
	clk.Advance(125 * time.Millisecond)
	_, _, err = l.ReserveN("key", limit, 2, 0)
	require.ErrorIs(t, err, ErrRateLimited)
	cancel()
	res, err := l.AllowN(t.Context(), "key", limit, 0)
	require.NoError(t, err)
	assert.Equal(t, 5, res.Remaining, "四个退回额度加一个自然恢复，不能少退或重复补充")
}

func TestLocalReserveOverflow(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(1234, 0))
	l := NewLocal(1, WithClock(clk))
	limit := Limit{Rate: 1, Period: 1 << 62, Burst: 2}
	_, _, err := l.ReserveN("key", limit, 2, 0)
	require.NoError(t, err)
	_, _, err = l.ReserveN("key", limit, 2, time.Second)
	require.ErrorIs(t, err, ErrRateLimited, "等待时长不能溢出为负数")
	res, err := l.AllowN(t.Context(), "key", limit, 2)
	require.NoError(t, err)
	assert.False(t, res.Allowed)
	assert.Positive(t, res.RetryAfter)
	assert.Equal(t, res.RetryAfter, res.ResetAfter)
	_, _, err = l.ReserveN("key", limit, 1, limit.Period)
	require.NoError(t, err)
	res, err = l.AllowN(t.Context(), "key", limit, 2)
	require.NoError(t, err)
	require.Equal(t, time.Duration(math.MaxInt64), res.RetryAfter, "排队与补充所需的总时长不能溢出")
}
