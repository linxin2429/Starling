package uplink

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type write struct {
	envelope *biz.Envelope
	finish   chan error
}

type publisher struct{ sent chan write }

func (*publisher) Partition(id uuid.UUID) int { return int(id[0]) }
func (p *publisher) Publish(_ context.Context, e *biz.Envelope) <-chan error {
	done := make(chan error, 1)
	p.sent <- write{envelope: e, finish: done}
	return done
}
func (*publisher) Trace(context.Context, *biz.Trace) <-chan error { return nil }

type env struct {
	*Service
	clk     *clock.Fake
	sent    chan write
	stream  *Stream
	results chan biz.Ack
}

func setup(t *testing.T) *env {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.Uplink.InflightPerNode = 8
	cfg.Uplink.InflightPerConnection = 8
	cfg.Uplink.QoS0Inflight = 4
	clk := clock.NewFake(time.Unix(1, 0))
	metrics := telemetry.New(prometheus.NewRegistry())
	parts := NewPartitions(4, cfg.ConnEvents, cfg.Uplink.StallAfter, clk, metrics)
	pub := &publisher{sent: make(chan write, 128)}
	tasks := biz.NewTasks()
	t.Cleanup(tasks.Stop)
	svc := New(cfg.Uplink, parts, pub, clk, tasks, metrics)
	return &env{Service: svc, clk: clk, sent: pub.sent, stream: svc.NewStream(), results: make(chan biz.Ack, 20)}
}

func (e *env) message(part byte) *biz.Envelope {
	event := biz.NewEnvelope(biz.Session{}, biz.PublishEvent, e.clk.Now())
	event.Session.DeviceID[0] = part
	event.Message.QoS = 1
	return event
}

func (e *env) done(a biz.Ack) { e.results <- a }

func TestOrderedAcks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		ctx := t.Context()
		for i := range 2 {
			require.Equal(t, biz.Queued, s.stream.Submit(ctx, s.message(byte(i)), s.done).Result)
		}
		first, second := <-s.sent, <-s.sent
		require.Equal(t, biz.Queued, s.stream.Immediate(ctx, biz.Ack{Result: biz.Denied}, s.done).Result)
		second.finish <- biz.ErrInvalidEnvelope
		synctest.Wait()
		require.Empty(t, s.results)
		require.Len(t, s.regular.node, 1)
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, s.stream.Drain(canceled), context.Canceled)
		first.finish <- nil
		require.NoError(t, s.stream.Drain(ctx))
		require.Equal(t, biz.Committed, (<-s.results).Result)
		require.Equal(t, biz.Invalid, (<-s.results).Result)
		require.Equal(t, biz.Denied, (<-s.results).Result)
		synctest.Wait()
		require.Empty(t, s.regular.node)
	})
}

func TestRetryKeepsMID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		ctx := t.Context()
		event := s.message(1)
		require.Equal(t, biz.Queued, s.stream.Submit(ctx, event, s.done).Result)
		for range 4 {
			w := <-s.sent
			require.Same(t, event, w.envelope)
			w.finish <- errors.New("stream full")
			synctest.Wait()
			require.Empty(t, s.results)
			require.Len(t, s.regular.node, 1)
			s.clk.Advance(s.cfg.RetryBackoff)
			synctest.Wait()
		}
		(<-s.sent).finish <- nil
		synctest.Wait()
		require.Equal(t, biz.Committed, (<-s.results).Result)
		require.Empty(t, s.results)
		require.Empty(t, s.regular.node)
	})
}

func TestDeadlinePreservesBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		require.Equal(t, biz.Queued, s.stream.Submit(t.Context(), s.message(0), s.done).Result)
		w := <-s.sent
		synctest.Wait()
		s.clk.Advance(s.cfg.CommitTimeout)
		synctest.Wait()
		require.Equal(t, biz.Unavailable, (<-s.results).Result)
		require.Len(t, s.regular.node, 1)
		w.finish <- nil
		synctest.Wait()
		require.Empty(t, s.regular.node)
		require.Empty(t, s.results)
	})
}

func TestPartitionIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		ctx := t.Context()
		require.Equal(t, biz.Queued, s.stream.Submit(ctx, s.message(0), s.done).Result)
		require.Equal(t, biz.Queued, s.stream.Submit(ctx, s.message(0), s.done).Result)
		first, second := <-s.sent, <-s.sent
		require.False(t, s.regular.Try(0))
		require.Equal(t, biz.Queued, s.FireAndForget(ctx, s.message(0)).Result)
		require.Equal(t, biz.Unavailable, s.FireAndForget(ctx, s.message(0)).Result)
		third := <-s.sent
		go func() { s.done(s.Commit(ctx, s.message(1))) }()
		(<-s.sent).finish <- nil
		synctest.Wait()
		require.Equal(t, biz.Committed, (<-s.results).Result)
		for _, w := range []write{first, second, third} {
			w.finish <- nil
		}
		synctest.Wait()
		require.Empty(t, s.unconfirmed.node)
		require.Empty(t, s.regular.node)
	})
}

func TestStallProbeAndBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		parts := s.parts
		parts.Observe(0, biz.ErrPending)
		parts.Observe(1, errors.New("timeout"))
		s.clk.Advance(5 * time.Second)
		parts.Tick()
		_, ok := parts.Reserve(0)
		require.True(t, ok)
		release, ok := parts.Reserve(1)
		require.True(t, ok)
		_, ok = parts.Reserve(1)
		require.False(t, ok)
		release()
		parts.Pending(1, 1)
		_, ok = parts.Reserve(1)
		require.False(t, ok)
		parts.Pending(1, -1)
		go func() { s.done(s.Commit(t.Context(), s.message(1))) }()
		(<-s.sent).finish <- errors.New("timeout")
		synctest.Wait()
		require.Equal(t, biz.Unavailable, (<-s.results).Result)
		parts.Observe(1, nil)
		_, ok = parts.Reserve(1)
		require.True(t, ok)
		parts.Pending(1, parts.high+1)
		_, ok = parts.Reserve(1)
		require.False(t, ok)
		parts.Pending(1, parts.low-parts.high-1)
		_, ok = parts.Reserve(1)
		require.False(t, ok)
		parts.Pending(1, -1)
		_, ok = parts.Reserve(1)
		require.True(t, ok)
	})
}

func TestDrainWhileReadingAndDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		ctx := t.Context()
		s.stream.BeginRead()
		finished := make(chan error, 1)
		go func() { finished <- s.stream.Drain(ctx) }()
		synctest.Wait()
		require.Empty(t, finished)
		s.stream.Submit(ctx, s.message(1), s.done)
		e := <-s.sent
		s.stream.EndRead()
		synctest.Wait()
		require.Empty(t, finished)
		e.finish <- nil
		require.NoError(t, <-finished)
		require.Equal(t, biz.Committed, (<-s.results).Result)
		require.NoError(t, s.stream.Drain(ctx))
		s.Delivered(ctx, s.message(0))
		(<-s.sent).finish <- nil
		synctest.Wait()
		require.Empty(t, s.regular.node)
	})
}
