package data

import (
	"context"
	"log/slog"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func breaker(t testing.TB, c clock.Clock, name string, policy CircuitPolicy) *Circuit {
	t.Helper()
	m, err := NewMetrics(nil, []string{"p0"})
	require.NoError(t, err)
	return NewCircuit(name, policy, c, slog.New(slog.DiscardHandler), m, new(biz.Gate))
}

func TestBackoffLimit(t *testing.T) {
	t.Parallel()
	c := Circuit{policy: CircuitPolicy{MaxProbeInterval: math.MaxInt64}}
	require.Equal(t, time.Duration(math.MaxInt64), c.backoff(math.MaxInt64-1))
}

func recordCall(t testing.TB, c *Circuit, err error) {
	t.Helper()
	complete, e := c.allow()
	require.NoError(t, e)
	complete(err)
}

func TestCircuitWatch(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		clk := clock.NewFake(time.Unix(50, 0))
		c := breaker(t, clk, "product", CircuitPolicy{
			Failures: 2, CloseSuccesses: 2, ProbeInterval: time.Second, MaxProbeInterval: 4 * time.Second, WatchPeriod: time.Minute,
		})
		gate := c.gates[0]
		recordCall(t, c, context.DeadlineExceeded)
		require.False(t, gate.Paused())
		recordCall(t, c, context.DeadlineExceeded)
		require.True(t, gate.Paused())
		_, err := c.allow()
		require.Error(t, err)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		attempts := 0
		go func() {
			done <- c.watch(ctx, func(context.Context) bool { attempts++; return attempts != 2 })
		}()
		synctest.Wait()
		advance := func(d time.Duration) { clk.Advance(d); synctest.Wait() }
		advance(time.Second)
		advance(time.Second)
		advance(time.Second)
		require.Equal(t, 2, attempts)
		advance(time.Second)
		require.True(t, gate.Paused())
		advance(time.Second)
		require.False(t, gate.Paused())
		for range 10 {
			recordCall(t, c, context.DeadlineExceeded)
			synctest.Wait()
			require.True(t, gate.Paused())
			advance(3 * time.Second)
			require.True(t, gate.Paused())
			advance(time.Second)
			require.True(t, gate.Paused())
			advance(time.Second)
			require.False(t, gate.Paused())
		}
		advance(time.Minute)
		recordCall(t, c, context.DeadlineExceeded)
		require.False(t, gate.Paused())
		recordCall(t, c, context.DeadlineExceeded)
		synctest.Wait()
		require.True(t, gate.Paused())
		cancel()
		require.NoError(t, <-done)
	})
}

type usageReader map[string]mq.StreamUsage

func (u usageReader) StreamUsage(_ context.Context, name string) (mq.StreamUsage, error) {
	if v, ok := u[name]; ok {
		return v, nil
	}
	return mq.StreamUsage{}, context.DeadlineExceeded
}

func TestStreamStall(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(50, 0))
	c := breaker(t, clk, "events", CircuitPolicy{
		Failures: 1, ProbeInterval: time.Second, MaxProbeInterval: time.Minute, WatchPeriod: time.Minute,
	})
	u := usageReader{"EVENTS_0": {HasLeader: true}}
	s := NewStreams(u, c, []string{"EVENTS_0", "EVENTS_1"}, 10*time.Second, .05)
	require.Equal(t, "processor-probe-events", s.Name())
	first := clk.Now()
	s.failed(1, first, false)
	clk.Advance(5 * time.Second)
	s.checkStalls()
	require.False(t, c.gates[0].Paused())
	s.ack(1)
	s.failed(1, first, false)
	clk.Advance(10 * time.Second)
	s.checkStalls()
	require.False(t, c.gates[0].Paused())
	s.failed(0, clk.Now(), false)
	clk.Advance(10 * time.Second)
	s.ack(1)
	s.checkStalls()
	require.True(t, c.gates[0].Paused())
	require.False(t, s.probe(t.Context()))
	u["EVENTS_1"] = mq.StreamUsage{MaxBytes: 100, Bytes: 96, HasLeader: true}
	require.False(t, s.probe(t.Context()))
	u["EVENTS_1"] = mq.StreamUsage{MaxBytes: 100, Bytes: 95, HasLeader: true}
	require.True(t, s.probe(t.Context()))
	c.restore(<-c.wake)
	require.False(t, c.gates[0].Paused())
	s.failed(1, clk.Now(), false)
	require.True(t, c.gates[0].Paused())
	c.restore(<-c.wake)
	clk.Advance(2 * time.Minute)
	s.failed(1, clk.Now(), true)
	require.True(t, c.gates[0].Paused())
}
