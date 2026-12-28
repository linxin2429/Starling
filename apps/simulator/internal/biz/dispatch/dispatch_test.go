package dispatch

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
)

type peer struct {
	mu     sync.Mutex
	sent   []Request
	at     int64
	change func()
}

func (p *peer) Send(_ context.Context, r Request) (string, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sent = append(p.sent, r)
	return r.DeviceID, "ok"
}

func (p *peer) ChangeTime(context.Context, string, string) (int64, error) {
	if p.change != nil {
		p.change()
	}
	return p.at, nil
}

func TestRotation(t *testing.T) {
	sc, err := scenario.Read("../../../../../configs/simulator/smoke.yaml")
	require.NoError(t, err)
	sc.Downlink.Rate = 100
	p := &peer{}
	devices := []Device{{TenantID: "a", DeviceID: "0"}, {TenantID: "b", DeviceID: "1"}, {TenantID: "a", DeviceID: "2"}}
	clk := clock.Real()
	var mu sync.Mutex
	var records []ledger.Command
	r := New(sc, devices, p, clk, func(_ int, c ledger.Command) { mu.Lock(); defer mu.Unlock(); records = append(records, c) })
	for i := range 400 {
		target, n := r.Step(t.Context(), 0, 10*time.Millisecond, .5)
		require.InDelta(t, .25, target, 1e-8)
		require.Equal(t, (i+1)%4 == 0, n == 1)
	}
	require.NoError(t, r.Wait())
	require.Len(t, records, 100)
	tenants, kinds := map[string]int{}, map[string]int{}
	for _, req := range p.sent {
		tenants[req.TenantID]++
		kinds[req.Kind]++
		require.Equal(t, 10*time.Minute, req.TTL)
	}
	require.Equal(t, map[string]int{"a": 50, "b": 50}, tenants)
	require.Equal(t, map[string]int{"property_set": 60, "service_async": 20, "service_sync": 20}, kinds)
	r.jobs.SetLimit(0)
	_, n := r.Step(t.Context(), 0, time.Second, 1)
	require.Zero(t, n)
	empty := New(sc, nil, p, clk, nil)
	_, n = empty.Step(t.Context(), 0, time.Second, 1)
	require.Zero(t, n)
}

func TestClockBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real()
		p := &peer{}
		devices := make([]Device, 201)
		for i := range devices {
			devices[i].AcceptedMS = func() int64 { return 2000 }
		}
		for _, offset := range []int64{-1000, -999, 999, 1000} {
			p.at = 2000 + offset
			require.Equal(t, offset > -1000 && offset < 1000, Clocks(t.Context(), devices, p, clk))
		}
		require.True(t, Clocks(t.Context(), nil, p, clk))
		require.False(t, SampleClocks(t.Context(), nil, p, clk))
		for _, offset := range []int64{-11, -10, 0, 10, 11} {
			p.at = 2000 + offset
			require.Equal(t, offset >= -10 && offset <= 10, SampleClocks(t.Context(), devices[:1], p, clk))
		}
		x := int64(3)
		devices[0].AcceptedMS = func() int64 { return x }
		p.change = func() { x++ }
		require.False(t, Clocks(t.Context(), devices[:1], p, clk))
		x = 0
		require.False(t, Clocks(t.Context(), devices[:1], p, clk))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.False(t, Clocks(ctx, devices, p, clk))
	})
}

func TestObserveClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real()
		ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
		defer cancel()
		got := ObserveClock(ctx, clk)
		require.Len(t, got, 4)
		for i, ms := range []int64{0, 30000, 60000, 65000} {
			require.Equal(t, ms, got[i].ElapsedMS)
			require.Equal(t, ms, got[i].AtMS-got[0].AtMS)
		}
	})
}
