package uplink

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"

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
	reg     *prometheus.Registry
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
	reg := prometheus.NewRegistry()
	metrics := telemetry.New(reg)
	parts := NewPartitions(4, cfg.ConnEvents, cfg.Uplink.StallAfter, clk, metrics)
	pub := &publisher{sent: make(chan write, 128)}
	tasks := biz.NewTasks()
	t.Cleanup(tasks.Stop)
	svc := New(cfg.Uplink, parts, pub, clk, tasks, metrics)
	return &env{Service: svc, reg: reg, clk: clk, sent: pub.sent, stream: svc.NewStream(), results: make(chan biz.Ack, 20)}
}

func (e *env) message(part byte) *biz.Envelope {
	event := biz.NewEnvelope(biz.Session{}, biz.PublishEvent, e.clk.Now())
	event.Session.DeviceID[0] = part
	event.Message.QoS = 1
	return event
}

func (e *env) done(a biz.Ack) { e.results <- a }

func TestInputIsolationAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		s.input[0] = semaphore.NewWeighted(10)
		first, err := s.ReserveInput(t.Context(), uuid.Nil, 9, time.Time{})
		require.NoError(t, err)
		wait, cancel := context.WithCancel(t.Context())
		blocked := make(chan error, 1)
		go func() {
			_, err := s.ReserveInput(wait, uuid.Nil, 2, time.Time{})
			blocked <- err
		}()
		synctest.Wait()
		require.Empty(t, blocked)
		other, err := s.ReserveInput(t.Context(), uuid.UUID{1}, 4, time.Time{})
		require.NoError(t, err)
		require.Equal(t, 13.0, testutil.ToFloat64(s.metrics.PublishBytes))
		cancel()
		require.ErrorIs(t, <-blocked, context.Canceled)
		_, err = s.ReserveInput(t.Context(), uuid.Nil, 2, time.Now().Add(time.Second))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		first()
		other()
		retry, err := s.ReserveInput(t.Context(), uuid.Nil, 10, time.Time{})
		require.NoError(t, err)
		retry()
		require.Zero(t, testutil.ToFloat64(s.metrics.PublishBytes))
	})
}

func TestPublishBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		cfg := conf.DefaultConfig()
		parts := NewPartitions(8, cfg.ConnEvents, cfg.Uplink.StallAfter, s.clk, s.metrics)
		svc := New(cfg.Uplink, parts, s.publisher, s.clk, s.tasks, s.metrics)
		const size, count = 64 << 10, 1024
		ready := make(chan func(), count)
		for range count {
			go func() {
				release, err := svc.ReserveInput(t.Context(), uuid.Nil, size, time.Time{})
				if err != nil {
					t.Error(err)
					return
				}
				ready <- release
			}()
		}
		synctest.Wait()
		require.Len(t, ready, count/2)
		require.Equal(t, float64(32<<20), testutil.ToFloat64(s.metrics.PublishBytes))
		for range count {
			(<-ready)()
		}
		require.Zero(t, testutil.ToFloat64(s.metrics.PublishBytes))
	})
}

func TestAdmissionDuration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := setup(t)
		for range cap(s.regular.parts[0]) {
			require.True(t, s.regular.Try(0))
		}
		event := s.message(0)
		go s.stream.Submit(t.Context(), event, s.done)
		synctest.Wait()
		s.clk.Advance(250 * time.Millisecond)
		require.Empty(t, s.sent)
		s.regular.Release(0)
		w := <-s.sent
		synctest.Wait()
		s.clk.Advance(5 * time.Millisecond)
		w.finish <- nil
		require.Equal(t, biz.Committed, (<-s.results).Result)
		s.regular.Release(0)
		families, err := s.reg.Gather()
		require.NoError(t, err)
		durations := make(map[string]float64)
		for _, family := range families {
			if family.GetType().String() == "HISTOGRAM" {
				durations[family.GetName()] = family.GetMetric()[0].GetHistogram().GetSampleSum()
			}
		}
		require.InDelta(t, 0.005, durations["iot_connector_uplink_commit_duration_seconds"], 1e-9)
		require.InDelta(t, 0.25, durations["iot_connector_uplink_admission_duration_seconds"], 1e-9)
	})
}

func TestOrderedAckWhileWriting(t *testing.T) {
	s := setup(t)
	ctx := t.Context()
	first := func(ack biz.Ack) {
		queued := s.stream.Immediate(ctx, biz.Ack{Result: biz.Invalid}, s.done)
		require.Equal(t, biz.Queued, queued.Result)
		require.Empty(t, s.results)
		s.done(ack)
	}
	queued := s.stream.Immediate(ctx, biz.Ack{Result: biz.Denied}, first)
	require.Equal(t, biz.Queued, queued.Result)
	require.NoError(t, s.stream.Drain(ctx))
	require.Len(t, s.results, 2)
	require.Equal(t, biz.Denied, (<-s.results).Result)
	require.Equal(t, biz.Invalid, (<-s.results).Result)
}

func TestSingleAckAllocations(t *testing.T) {
	s := setup(t)
	ctx := t.Context()
	allocs := testing.AllocsPerRun(100, func() {
		s.stream.Immediate(ctx, biz.Ack{Result: biz.Denied}, func(biz.Ack) {})
	})
	// 每次只为这条确认分配一个队列元素。
	require.LessOrEqual(t, allocs, 1.0)
}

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
