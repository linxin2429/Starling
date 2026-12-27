package biz

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

type delayedCount struct {
	TimerRepo
	calls   int
	release chan int64
}

func (d *delayedCount) CountPending(ctx context.Context, _ uuid.UUID, _ string, _ int64) (int64, error) {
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
		q := &quota{limit: 100, clock: c, repo: repo, states: map[account]*estimate{}, logger: slog.New(slog.DiscardHandler)}
		take := func(r *reservation) chan bool {
			got := make(chan bool, 1)
			go func() { ok, err := q.take(t.Context(), r); got <- ok && err == nil }()
			synctest.Wait()
			return got
		}
		r1, r2, r3, r4, r5 := new(reservation), new(reservation), new(reservation), new(reservation), new(reservation)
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
		q.finish(t.Context(), r1, false)
		require.Equal(t, now.Add(10*time.Second), e.validUntil(q.limit))
		c.Set(now.Add(9900 * time.Millisecond))
		early := take(r3)
		require.Empty(t, early)
		require.True(t, <-take(r4))
		q.finish(t.Context(), r2, true)
		c.Advance(100 * time.Millisecond)
		expired := take(r5)
		require.Empty(t, expired)
		require.Equal(t, 2, repo.calls)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := q.take(ctx, new(reservation))
		require.ErrorIs(t, err, context.Canceled)
		repo.release <- 98
		require.False(t, <-early)
		require.False(t, <-expired)
		require.Equal(t, int64(99), e.pending)
		require.Equal(t, int64(1), e.reserved)
		q.finish(t.Context(), r3, true)
		q.finish(t.Context(), r4, true)
		q.finish(t.Context(), r5, true)
		require.Equal(t, int64(100), e.pending)
		require.Zero(t, e.reserved)
		c.Advance(2 * time.Minute)
		q.get(account{owner: "new"}, c.Now())
		require.NotContains(t, q.states, r1.account)
	})
}
