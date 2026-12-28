package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestTarget(t *testing.T) {
	var ids []string
	for n := 1; n <= 17; n++ {
		ids = append(ids, fmt.Sprintf("node-%02d", n))
		unsorted := slices.Clone(ids)
		slices.Reverse(unsorted)
		total := 0
		for i, id := range ids {
			want := 16 / n
			if i < 16%n {
				want++
			}
			got := Target(id, unsorted)
			require.Equal(t, want, got)
			total += got
		}
		require.Equal(t, 16, total)
	}
	require.Equal(t, 16, Target("a", nil))
	require.Equal(t, 16, Target("a", []string{"b"}))
}

type leaseMock int

func (l leaseMock) Revision() uint64 { return uint64(l + 1) }

func (leaseMock) Verify(context.Context) error { return nil }

type relayMock struct{ f *balanceFixture }

func (r relayMock) Run(ctx context.Context) error {
	r.f.relay = true
	<-ctx.Done()
	r.f.relay = false
	return nil
}

type balanceFixture struct {
	ShardMetrics
	mu                                sync.Mutex
	clk                               *clock.Fake
	peers                             []string
	missing, available, broken, relay bool
	unsafeClock                       bool
	rejectAudit, failRelease          bool
	lost                              [ShardCount]chan struct{}
	runners                           [ShardCount]int
	watermarks                        [ShardCount]time.Time
	acquired                          []ShardTerm
	ended                             []ReleaseReason
	deliveries                        []ShardStats
	indexErr                          string
}

func newManagerFixture(t *testing.T) (*balanceFixture, context.CancelFunc, chan error) {
	f := &balanceFixture{clk: clock.NewFake(time.Unix(1700000000, 0))}
	for i := range f.lost {
		f.lost[i] = make(chan struct{}, 1)
	}
	m := NewManager(ManagerOptions{
		Instance: "a", Clock: f.clk, Logger: slog.New(slog.DiscardHandler),
		Metrics: f, Members: f, Probe: f, Leases: f, Relay: relayMock{f}, Runner: f, Auditor: f,
	})
	require.Equal(t, "scheduler-shards", m.Name())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	synctest.Wait()
	return f, cancel, done
}

func (f *balanceFixture) IndexError(op string) { f.indexErr = op }

func (f *balanceFixture) Watermark(shard int, t time.Time) { f.watermarks[shard] = t }

func (f *balanceFixture) Forget(shard int) { f.watermarks[shard] = time.Time{} }

func (f *balanceFixture) Refresh(_ context.Context, available bool) ([]string, error) {
	f.available = available
	if f.missing {
		return nil, errors.New("members")
	}
	if available {
		return append(slices.Clone(f.peers), "a"), nil
	}
	return f.peers, nil
}

func (f *balanceFixture) Check(context.Context) error {
	if f.unsafeClock {
		return ErrClockSkew
	}
	if f.broken {
		return errors.New("database")
	}
	return nil
}

func (f *balanceFixture) Contend(ctx context.Context, shard int, fn func(context.Context, Lease)) error {
	term, cancel := context.WithCancel(ctx)
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() {
		select {
		case <-term.Done():
		case <-f.lost[shard]:
			cancel()
		}
	})
	fn(term, leaseMock(shard))
	cancel()
	wg.Wait()
	return nil
}

func (f *balanceFixture) Run(ctx context.Context, shard int, _ Lease) ShardStats {
	f.runners[shard]++
	<-ctx.Done()
	f.runners[shard]--
	return ShardStats{Fired: 1}
}

func (f *balanceFixture) Acquired(_ context.Context, t ShardTerm) error {
	if f.rejectAudit {
		return errors.New("audit")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.acquired = append(f.acquired, t)
	return nil
}

func (f *balanceFixture) Released(_ context.Context, _ ShardTerm, reason ReleaseReason, s ShardStats) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ended = append(f.ended, reason)
	f.deliveries = append(f.deliveries, s)
	if f.failRelease {
		return errors.New("audit")
	}
	return nil
}

func (f *balanceFixture) tick(n int) {
	for range n {
		f.clk.Advance(2 * time.Second)
		synctest.Wait()
	}
}

func (f *balanceFixture) active() int {
	var held int
	for _, n := range f.runners {
		held += n
	}
	return held
}

func TestBalanceAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, cancel, done := newManagerFixture(t)
		require.Equal(t, 16, f.active())
		require.True(t, f.relay)
		f.peers = []string{"b"}
		f.tick(2)
		require.Equal(t, 16, f.active())
		f.tick(1)
		require.Equal(t, 14, f.active())
		f.tick(3)
		require.Equal(t, 8, f.active())
		require.Len(t, f.ended, 8)
		for _, reason := range f.ended {
			require.Equal(t, Rebalanced, reason)
		}
		f.tick(1)
		cancel()
		synctest.Wait()
		require.False(t, f.available)
		require.Equal(t, 8, f.active())
		f.clk.Advance(2999 * time.Millisecond)
		synctest.Wait()
		require.True(t, f.relay)
		require.Empty(t, done)
		f.clk.Advance(time.Millisecond)
		require.NoError(t, <-done)
		require.False(t, f.relay)
		require.Zero(t, f.active())
		require.Equal(t, len(f.acquired), len(f.ended))
		for _, reason := range f.ended[8:] {
			require.Equal(t, Shutdown, reason)
		}
		for _, stats := range f.deliveries {
			require.Equal(t, int64(1), stats.Fired)
		}
		require.Equal(t, [ShardCount]time.Time{}, f.watermarks)
	})
}

func TestBalanceDispatchFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, cancel, done := newManagerFixture(t)
		f.peers = []string{"b"}
		f.broken = true
		f.tick(2)
		require.Equal(t, 16, f.active())
		require.True(t, f.relay)
		f.tick(1)
		require.Zero(t, f.active())
		require.False(t, f.relay)
		require.Len(t, f.ended, 16)
		for _, reason := range f.ended {
			require.Equal(t, DispatchUnavailable, reason)
		}
		f.broken = false
		f.tick(1)
		require.Equal(t, 8, f.active())
		require.True(t, f.relay)
		f.missing = true
		f.tick(1)
		require.Equal(t, 16, f.active())
		require.Equal(t, "members", f.indexErr)
		f.broken = true
		f.tick(4)
		require.Equal(t, 16, f.active())
		require.True(t, f.relay)
		f.missing = false
		f.peers = nil
		f.tick(3)
		require.Equal(t, 16, f.active())
		f.missing = true
		cancel()
		require.NoError(t, <-done)
	})
}

func TestBalanceAuditAndLeaseLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, cancel, done := newManagerFixture(t)
		f.lost[0] <- struct{}{}
		synctest.Wait()
		require.Equal(t, 15, f.active())
		require.Equal(t, []ReleaseReason{LeaseLost}, f.ended)
		f.rejectAudit = true
		f.tick(1)
		require.Equal(t, 15, f.active())
		require.Equal(t, f.clk.Now(), f.watermarks[0])
		f.rejectAudit = false
		f.clk.Advance(300 * time.Millisecond)
		synctest.Wait()
		require.Equal(t, 16, f.active())
		f.failRelease = true
		cancel()
		require.NoError(t, <-done)
		require.Len(t, f.ended, 17)
	})
}

func TestUnsafeClockStopsAllShards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, cancel, done := newManagerFixture(t)
		require.Equal(t, 16, f.active())
		f.unsafeClock = true
		f.tick(1)
		require.Zero(t, f.active())
		require.False(t, f.relay)
		f.unsafeClock = false
		f.tick(1)
		require.Equal(t, 16, f.active())
		cancel()
		require.NoError(t, <-done)
	})
}
