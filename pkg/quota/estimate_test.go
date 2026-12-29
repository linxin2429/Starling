package quota

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

type account struct{ owner string }

type delayedCount struct {
	calls   int
	release chan int64
}

func (d *delayedCount) CountPending(ctx context.Context, _ account, _ int64) (int64, error) {
	d.calls++
	select {
	case n := <-d.release:
		return n, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func TestQuotaSingleRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		c := clock.NewFake(now)
		repo := &delayedCount{release: make(chan int64)}
		q := &struct {
			Counter[account]
			limit int64
		}{limit: 100}
		begin := func() *Reservation[account] { return q.Begin(account{}, c, repo.CountPending) }
		take := func(r *Reservation[account]) chan bool {
			got := make(chan bool, 1)
			go func() { ok, err := r.Take(t.Context(), q.limit); got <- ok && err == nil }()
			synctest.Wait()
			return got
		}
		r1, r2, r3, r4, r5 := begin(), begin(), begin(), begin(), begin()
		first, second := take(r1), take(r2)
		require.Empty(t, first)
		require.Empty(t, second)
		require.Equal(t, 1, repo.calls)
		c.Advance(150 * time.Millisecond)
		repo.release <- 78
		require.True(t, <-first)
		require.True(t, <-second)
		e := q.states[r1.account]
		require.Equal(t, now.Add(3*time.Second), e.validUntil(q.limit))
		r1.Finish(false)
		require.Equal(t, now.Add(10*time.Second), e.validUntil(q.limit))
		c.Set(now.Add(9900 * time.Millisecond))
		early := take(r3)
		require.Empty(t, early)
		require.True(t, <-take(r4))
		r2.Finish(true)
		c.Advance(100 * time.Millisecond)
		expired := take(r5)
		require.Empty(t, expired)
		require.Equal(t, 2, repo.calls)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := begin().Take(ctx, q.limit)
		require.ErrorIs(t, err, context.Canceled)
		repo.release <- 98
		require.False(t, <-early)
		require.False(t, <-expired)
		require.Equal(t, int64(99), e.pending)
		require.Equal(t, int64(1), e.reserved)
		r3.Finish(true)
		r4.Finish(true)
		r5.Finish(true)
		require.Equal(t, int64(100), e.pending)
		require.Zero(t, e.reserved)
		c.Advance(2 * time.Minute)
		q.get(account{owner: "new"}, c.Now())
		require.NotContains(t, q.states, r1.account)
	})
}

func TestQuotaPerAccountAndDynamicLimit(t *testing.T) {
	t.Parallel()
	now := clock.NewFake(time.Unix(1700000000, 0))
	var c Counter[string]
	rows := map[string]int64{"a": 4, "b": 9}
	queries := map[string][]int64{}
	start := func(key string) *Reservation[string] {
		return c.Begin(key, now, func(_ context.Context, account string, bound int64) (int64, error) {
			queries[account] = append(queries[account], bound)
			return min(rows[account], bound), nil
		})
	}
	a, b := start("a"), start("b")
	require.Equal(t, "a", a.Account())
	for _, tc := range []struct {
		r     *Reservation[string]
		limit int64
		want  bool
	}{
		{a, 5, true},
		{a, 5, false},
		{b, 3, false},
		// a 的首次查询未截断。调高限额直接使用原计数，同时保留已预留的名额。
		{a, 6, true},
		{a, 4, false},
		// b 原来只查了 4 行。调高限额后必须补查，不能错把截断值当实际行数。
		{b, 9, false},
		{b, 10, true},
		{b, 10, false},
	} {
		got, err := tc.r.Take(t.Context(), tc.limit)
		require.NoError(t, err)
		require.Equal(t, tc.want, got, "%s, limit=%d", tc.r.Account(), tc.limit)
	}
	require.Equal(t, map[string][]int64{"a": {6}, "b": {4, 10}}, queries)
	require.True(t, a.Finish(true))
	require.False(t, a.Finish(true), "重复提交不重复扣减或告警")
	require.False(t, b.Finish(false), "回滚归还预留且不告警")
	require.Equal(t, int64(6), c.states["a"].pending)
	require.Equal(t, int64(9), c.states["b"].pending)

	warn := func(want bool) {
		r := start("a")
		ok, err := r.Take(t.Context(), 3)
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, want, r.Finish(true))
	}
	warn(false)
	now.Advance(time.Minute)
	warn(true)
}

func TestQuotaFailedCountDoesNotConsume(t *testing.T) {
	t.Parallel()
	now := clock.NewFake(time.Unix(1700000000, 0))
	var c Counter[string]
	attempt := 0
	r := c.Begin("a", now, func(_ context.Context, _ string, _ int64) (int64, error) {
		attempt++
		switch attempt {
		case 1:
			return 0, context.DeadlineExceeded
		case 2:
			return -1, nil
		default:
			return 0, nil
		}
	})
	for _, limit := range []int64{-1, 0, MaxLimit + 1} {
		ok, err := r.Take(t.Context(), limit)
		require.Error(t, err)
		require.False(t, ok)
	}
	require.Zero(t, attempt)
	_, err := r.Take(t.Context(), 1)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = r.Take(t.Context(), 1)
	require.Error(t, err)
	ok, err := r.Take(t.Context(), 1)
	require.NoError(t, err)
	require.True(t, ok)
	require.False(t, r.Finish(true))
	require.Equal(t, int64(1), c.states["a"].pending)
}

func TestQuotaConcurrentLastSlot(t *testing.T) {
	t.Parallel()
	now := clock.NewFake(time.Unix(1700000000, 0))
	var c Counter[string]
	count := func(_ context.Context, _ string, bound int64) (int64, error) {
		return bound - 2, nil
	}
	var wg sync.WaitGroup
	type result struct {
		ok  bool
		err error
	}
	out := make(chan result, 32)
	for range cap(out) {
		wg.Go(func() {
			r := c.Begin("tenant", now, count)
			ok, err := r.Take(t.Context(), 100)
			r.Finish(true)
			out <- result{ok, err}
		})
	}
	wg.Wait()
	close(out)
	allowed := 0
	for v := range out {
		require.NoError(t, v.err)
		if v.ok {
			allowed++
		}
	}
	require.Equal(t, 1, allowed)
}
