package admission

import (
	"context"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type store struct {
	rules  Limits
	reject string
	seen   []string
	ip     netip.Addr
}

func (s *store) Limits() Limits                                { return s.rules }
func (s *store) note(name string) bool                         { s.seen = append(s.seen, name); return s.reject == name }
func (s *store) AllowIP(_ context.Context, ip netip.Addr) bool { s.ip = ip; return !s.note("ip") }
func (s *store) AllowDevice(context.Context, biz.Device) bool  { return !s.note("device") }
func (s *store) AllowTenant(context.Context, biz.Device) bool  { return !s.note("tenant") }
func (s *store) Banned(context.Context, biz.Device) bool       { return s.note("banned") }
func (s *store) Ban(context.Context, biz.Device)               { s.note("ban") }
func (s *store) Blocked(biz.Key, netip.Addr) bool              { return s.note("blocklist") }
func (s *store) Run(ctx context.Context, kick func()) error    { kick(); return ctx.Err() }

func setup() (*Gate, *store, *clock.Fake) {
	clk := clock.NewFake(time.Unix(1800000000, 0))
	repo := &store{rules: Limits{
		AuthFailures:       Limit{3, 3, time.Minute},
		Resolve:            Limit{2, 2, time.Second},
		ResolvePerProduct:  Limit{1, 1, time.Second},
		Uplink:             Limit{2, 3, time.Second},
		UplinkBytes:        Limit{10, 12, time.Second},
		GatewayUplink:      Limit{500, 1000, time.Second},
		GatewayUplinkBytes: Limit{2 << 20, 4 << 20, time.Second},
		Downlink:           Limit{50, 50, time.Second},
	}}
	return New(repo, clk), repo, clk
}

func TestPreflight(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		reject, remote string
		result         biz.Result
		want           []string
	}{
		{"blocklist", "[2001:db8::1]:5543", biz.Banned, []string{"blocklist"}},
		{"ip", "[2001:db8::1]:5543", biz.RateLimited, []string{"blocklist", "ip"}},
		{"", "[2001:db8::1]:5543", biz.Accepted, []string{"blocklist", "ip"}},
		{"", "bad", biz.BadProtocol, nil},
	} {
		gate, repo, _ := setup()
		repo.reject = tc.reject
		require.Equal(t, tc.result, gate.Preflight(t.Context(), biz.Key{}, tc.remote))
		require.Equal(t, tc.want, repo.seen)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	gate, _, _ := setup()
	require.Equal(t, biz.Aborted, gate.Preflight(ctx, biz.Key{}, "192.0.2.1:9999"))
	require.Equal(t, biz.Aborted, gate.Device(ctx, biz.Device{}))
	require.False(t, gate.Resolve(ctx, "product1"))
}

func TestFailuresDoNotBlockAnotherDeviceOrIP(t *testing.T) {
	t.Parallel()
	gate, repo, clk := setup()
	key := biz.Key{ProductKey: "product1", DeviceName: "device"}
	const first = "192.0.2.1:2345"
	ctx := t.Context()
	gate.Failure(key, "invalid")
	gate.Failure(key, first)
	clk.Advance(30 * time.Second)
	gate.Failure(key, first)
	require.Equal(t, biz.Accepted, gate.Preflight(ctx, key, first))
	gate.Failure(key, first)
	require.Equal(t, biz.RateLimited, gate.Preflight(ctx, key, "[::ffff:192.0.2.1]:4668"))
	require.Equal(t, netip.MustParseAddr("192.0.2.1"), repo.ip)
	require.Equal(t, biz.Accepted, gate.Preflight(ctx, key, "192.0.2.2:2345"))
	require.Equal(t, biz.Accepted, gate.Preflight(ctx, biz.Key{ProductKey: "product1", DeviceName: "other"}, first))
	clk.Advance(30*time.Second - time.Nanosecond)
	require.Equal(t, biz.RateLimited, gate.Preflight(ctx, key, first))
	clk.Advance(time.Nanosecond)
	require.Equal(t, biz.Accepted, gate.Preflight(ctx, key, first))
	require.Len(t, gate.failures.entries, 1)
	repo.reject = "blocklist"
	require.True(t, gate.Blocked(key, first))
	kicked := false
	require.NoError(t, gate.Run(ctx, func() { kicked = true }))
	require.True(t, kicked)
}

func TestDevice(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		reject string
		want   biz.Result
		calls  []string
	}{
		{"banned", biz.RateLimited, []string{"banned"}},
		{"device", biz.RateLimited, []string{"banned", "device", "ban"}},
		{"tenant", biz.RateLimited, []string{"banned", "device", "tenant"}},
		{"", biz.Accepted, []string{"banned", "device", "tenant"}},
	} {
		gate, repo, _ := setup()
		repo.reject = tc.reject
		require.Equal(t, tc.want, gate.Device(t.Context(), biz.Device{}))
		require.Equal(t, tc.calls, repo.seen)
	}
}

func awaitResolve(ctx context.Context, t *testing.T, gate *Gate, clk *clock.Fake, key string) <-chan bool {
	t.Helper()
	done := make(chan bool, 1)
	go func() { done <- gate.Resolve(ctx, key) }()
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, time.Second, time.Millisecond)
	return done
}

func resolved(t *testing.T, done <-chan bool) bool {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(2 * time.Second):
		t.Fatal("回源名额未释放")
	}
	return false
}

func TestResolveIsolation(t *testing.T) {
	t.Parallel()
	gate, _, clk := setup()
	ctx := t.Context()
	require.True(t, gate.Resolve(ctx, "product1"))
	pending := awaitResolve(ctx, t, gate, clk, "product1")
	// 产品一用尽名额时，另一产品可以立即取到节点剩余的最后一个令牌。
	require.True(t, gate.Resolve(ctx, "product2"))
	clk.Advance(time.Second - time.Nanosecond)
	require.Empty(t, pending)
	clk.Advance(time.Nanosecond)
	require.True(t, resolved(t, pending))
}

func TestResolveRollbackAndCancel(t *testing.T) {
	t.Parallel()
	gate, _, clk := setup()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.True(t, gate.Resolve(ctx, "product1"))
	require.True(t, gate.Resolve(ctx, "product2"))
	pending := awaitResolve(ctx, t, gate, clk, "product3")
	cancel()
	require.False(t, resolved(t, pending))
	require.Zero(t, clk.Waiters())
	// 节点名额不足不能扣掉 product3 的产品令牌，半秒后节点恢复即可回源。
	next := awaitResolve(t.Context(), t, gate, clk, "product3")
	clk.Advance(time.Second / 2)
	require.True(t, resolved(t, next))
}

func TestEviction(t *testing.T) {
	t.Parallel()
	r := newRecent[int, string](2)
	r.add(1, "one")
	r.add(2, "two")
	got, ok := r.get(1)
	require.True(t, ok)
	require.Equal(t, "one", got)
	r.add(3, "three")
	_, ok = r.get(2)
	require.False(t, ok)
	require.Len(t, r.entries, 2)
	require.Equal(t, 2, r.order.Len())
}

func TestUplinkOnlyFlowAllocations(t *testing.T) {
	gate, _, _ := setup()
	allocs := testing.AllocsPerRun(100, func() {
		flow := gate.NewFlow(false)
		if !flow.Uplink(1) {
			t.Fatal("新连接没有上行额度")
		}
	})
	// 仅需 Flow、上行条数桶和字节桶。
	require.LessOrEqual(t, allocs, 3.0)
}

func TestFlow(t *testing.T) {
	t.Parallel()
	gate, _, clk := setup()
	flow := gate.NewFlow(false)
	require.False(t, flow.Uplink(-1))
	require.False(t, flow.Uplink(13))
	require.True(t, flow.Uplink(10))
	require.True(t, flow.Uplink(1))
	require.True(t, flow.Uplink(1))
	require.False(t, flow.Uplink(0))
	clk.Advance(time.Second / 2)
	require.False(t, flow.Uplink(6))
	require.True(t, flow.Uplink(5))
	other := gate.NewFlow(false)
	require.True(t, other.Uplink(12))
	gateway := gate.NewFlow(true)
	for range 16 {
		require.True(t, gateway.Uplink(256<<10))
	}
	require.False(t, gateway.Uplink(1))
	for range 50 {
		require.True(t, flow.Downlink())
	}
	require.False(t, flow.Downlink())
	clk.Advance(time.Second / 50)
	require.True(t, flow.Downlink())
}

func TestRejectedSlidingWindows(t *testing.T) {
	t.Parallel()
	gate, _, clk := setup()
	flow := gate.NewFlow(false)
	for range 100 {
		require.False(t, flow.Rejected(true))
	}
	clk.Advance(30 * time.Second)
	for range 100 {
		require.False(t, flow.Rejected(false))
	}
	require.True(t, flow.Rejected(true))
	clk.Advance(30 * time.Second)
	require.False(t, flow.Rejected(true))
	require.True(t, flow.Rejected(false))
	clk.Advance(time.Minute)
	require.False(t, flow.Rejected(false))
}

func TestConcurrentConnectionFlow(t *testing.T) {
	t.Parallel()
	gate, _, _ := setup()
	flow := gate.NewFlow(false)
	var work sync.WaitGroup
	var up, down, disconnect atomic.Int32
	for range 128 {
		work.Go(func() {
			if flow.Uplink(1) {
				up.Add(1)
			}
			if flow.Downlink() {
				down.Add(1)
			}
			if flow.Rejected(true) {
				disconnect.Add(1)
			}
			gate.Failure(biz.Key{}, "192.0.2.5:6999")
		})
	}
	work.Wait()
	require.Equal(t, int32(3), up.Load())
	require.Equal(t, int32(50), down.Load())
	require.Equal(t, int32(28), disconnect.Load())
	require.Equal(t, biz.RateLimited, gate.Preflight(t.Context(), biz.Key{}, "192.0.2.5:7000"))
}

func TestResolveBurstUsesOneTimerPerProduct(t *testing.T) {
	t.Parallel()
	gate, _, clk := setup()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.True(t, gate.Resolve(ctx, "product1"))
	var work sync.WaitGroup
	var granted atomic.Int32
	for range 100 {
		work.Go(func() {
			if gate.Resolve(ctx, "product1") {
				granted.Add(1)
			}
		})
	}
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, time.Second, time.Millisecond)
	require.True(t, gate.Resolve(ctx, "another"))
	clk.Advance(time.Second)
	require.Eventually(t, func() bool { return granted.Load() == 1 && clk.Waiters() == 1 }, time.Second, time.Millisecond)
	cancel()
	work.Wait()
	require.Equal(t, int32(1), granted.Load())
	require.Zero(t, clk.Waiters())
}
