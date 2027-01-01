package reaper

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestObservationWindows(t *testing.T) {
	t.Parallel()
	f := newFixture()
	expired := f.clk.Now().Add(-time.Second)
	since := map[string]time.Time{}
	read := func(want ...string) {
		t.Helper()
		next, starts := f.inspect(t.Context(), since)
		require.Equal(t, want, next.order)
		since = starts
		f.clk.Advance(f.cfg.Interval)
	}
	f.reg.leases = []biz.Lease{
		{Node: "a", Expires: expired, Alive: true},
		{Node: "b", Expires: expired, Alive: true},
		{Node: "c", Expires: expired, Alive: true},
	}
	read()
	f.reg.leases[0].Err = errors.New("分片暂时不可读")
	f.reg.leases = f.reg.leases[:2]
	read()
	f.reg.leases = []biz.Lease{
		{Node: "a", Expires: expired},
		{Node: "b", Expires: expired},
		{Node: "c", Expires: expired},
	}
	read()
	read("b") // a 单键出错、c 从索引消失，均须重新观察。
	read("b")
	read("a", "b", "c")
	f.reg.failure = "observe"
	next, since := f.inspect(t.Context(), since)
	require.Nil(t, next)
	require.Empty(t, since)
	f.reg.failure = ""
	f.reg.leases = append(f.reg.leases,
		biz.Lease{Node: "d", Expires: expired, Reaped: true},
		biz.Lease{Node: "e", Expires: f.clk.Now().Add(15 * time.Second)},
		biz.Lease{Node: "f", Expires: expired, Alive: true})
	read("d")
	read("d")
	read("d")
	read("a", "b", "c", "d") // e 的到期分数等于当前时间。
	read("a", "b", "c", "d", "e")
}

func TestRunUsesFollowerObservation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture()
		activate := make(chan struct{})
		f.deps.Elector = election(func(ctx context.Context, lead func(context.Context) error) error {
			select {
			case <-ctx.Done():
				return nil
			case <-activate:
				return lead(ctx)
			}
		})
		expiry := f.clk.Now().Add(14 * time.Second)
		f.reg.leases = []biz.Lease{{Node: "a", Expires: expiry, Alive: true}, {Node: "b", Expires: expiry, Alive: true}}
		f.reg.pages["a"] = [][]string{{first}}
		f.own("a", first, 100)
		ack := make(chan error, 1)
		f.pub.futures[first] = ack
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		synctest.Wait()
		for i := range 3 {
			if i == 2 {
				f.reg.leases[0].Alive = false
				f.reg.leases[1].Alive = false
			}
			f.clk.Advance(f.cfg.Interval)
			synctest.Wait()
		}
		require.Equal(t, 4, f.reg.reads)
		require.Empty(t, f.reg.tombstones)
		close(activate)
		synctest.Wait()
		require.Equal(t, []string{"a"}, f.reg.tombstones)
		require.Equal(t, []time.Time{expiry}, f.pub.expired)
		require.Equal(t, 2.0, testutil.ToFloat64(f.deps.Metrics.ExpiredNodes))
		// 确认尚未到来时，下一轮观测仍会执行。b 的读取错误必须阻止之前排队的回收。
		f.reg.leases[1].Err = errors.New("b 租约读取失败")
		f.clk.Advance(f.cfg.Interval)
		synctest.Wait()
		require.Equal(t, 5, f.reg.reads)
		ack <- nil
		synctest.Wait()
		// 最新一轮观测仍含 a，重新确认它的墓碑。
		require.Equal(t, []string{"a", "a"}, f.reg.tombstones)
		require.Len(t, f.reg.released, 1)
		require.Equal(t, 1.0, testutil.ToFloat64(f.deps.Metrics.Reaped))
		cancel()
		require.NoError(t, <-done)
		require.Zero(t, f.clk.Waiters())
		require.Zero(t, testutil.ToFloat64(f.deps.Metrics.ExpiredNodes))
	})
}

func TestLeadershipCancellationPreservesSession(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture()
		expiry := f.clk.Now().Add(-time.Second)
		f.reg.leases = []biz.Lease{{Node: "a", Expires: expiry, Reaped: true}}
		f.reg.pages["a"] = [][]string{{first}}
		f.own("a", first, 99)
		f.pub.futures[first] = make(chan error, 1)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		synctest.Wait()
		require.Equal(t, []string{"a"}, f.reg.tombstones, "前任留下的墓碑也要重新确认")
		require.Len(t, f.pub.sent, 1)
		cancel()
		require.NoError(t, <-done)
		require.Empty(t, f.reg.released)
		require.Empty(t, f.reg.finished)
		delete(f.pub.futures, first)
		left, err := f.drain(t.Context(), f.reg.leases[0], new(allowance))
		require.NoError(t, err)
		require.Zero(t, left)
		require.Len(t, f.reg.released, 1)
		require.Equal(t, []time.Time{expiry, expiry}, f.pub.expired)
	})
}

// TestTombstoneConfirmation 覆盖副本未确认的各轮。无论观测到的是缺键还是上一轮留下的墓碑，
// 确认之前都不发离线、不动索引，确认之后只发一次。
func TestTombstoneConfirmation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := newFixture()
		expiry := f.clk.Now().Add(-time.Second)
		f.reg.leases = []biz.Lease{{Node: "a", Expires: expiry}}
		f.reg.pages["a"] = [][]string{{first}}
		f.own("a", first, 99)
		f.reg.failure = "tombstone"
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- f.Run(ctx) }()
		next := func() {
			synctest.Wait()
			f.clk.Advance(f.cfg.Interval)
			synctest.Wait()
		}
		for range 3 {
			next()
		}
		require.Equal(t, []string{"a"}, f.reg.tombstones)
		// 确认结果未知时墓碑可能已写入主节点，后续各轮都会观测到它。
		f.reg.leases[0].Reaped = true
		next()
		require.Equal(t, []string{"a", "a"}, f.reg.tombstones)
		require.Empty(t, f.reg.scanned)
		require.Empty(t, f.pub.sent)
		require.Empty(t, f.reg.released)
		require.Equal(t, 1.0, testutil.ToFloat64(f.deps.Metrics.ExpiredNodes))
		f.reg.failure = ""
		next()
		require.Equal(t, []string{"a", "a", "a"}, f.reg.tombstones)
		require.Len(t, f.pub.sent, 1)
		require.Len(t, f.reg.released, 1)
		require.Zero(t, testutil.ToFloat64(f.deps.Metrics.ExpiredNodes))
		cancel()
		require.NoError(t, <-done)
	})
}

func TestRunValidationAndElectionError(t *testing.T) {
	t.Parallel()
	f := newFixture()
	sentinel := errors.New("选举失败")
	f.deps.Elector = election(func(context.Context, func(context.Context) error) error { return sentinel })
	require.ErrorIs(t, f.Run(t.Context()), sentinel)
	require.Zero(t, f.clk.Waiters())
	f.cfg.Rate = 0
	require.ErrorContains(t, f.Run(t.Context()), "必须为正")
}
