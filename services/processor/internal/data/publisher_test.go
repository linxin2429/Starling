package data

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// traceProbe 记录真正交给消息客户端的父链路。只核对消息头发现不了发布 span 与头部不一致。
type traceProbe struct {
	parents []trace.SpanContext
	headers []nats.Header
	bags    []int
	limits  []time.Time
}

func (p *traceProbe) capture(ctx context.Context) {
	p.parents = append(p.parents, trace.SpanContextFromContext(ctx))
	p.bags = append(p.bags, baggage.FromContext(ctx).Len())
	deadline, _ := ctx.Deadline()
	p.limits = append(p.limits, deadline)
}

func (p *traceProbe) PublishMsgAsync(ctx context.Context, m *nats.Msg, _ ...mq.PubOption) (*mq.PubFuture, error) {
	p.capture(ctx)
	p.headers = append(p.headers, m.Header)
	// 在提交前拒绝，无需伪造属于消息库的异步确认回调。
	return nil, mq.ErrInvalidEvent
}

func (p *traceProbe) PublishCore(ctx context.Context, _ mq.Event) error {
	p.capture(ctx)
	return nil
}

func (p *traceProbe) Reply(ctx context.Context, _ string, _ *eventv1.DownlinkMessage) error {
	p.capture(ctx)
	return nil
}

func TestPublicationUsesEnvelopeTrace(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	ctx = mq.ExtractTrace(ctx, nats.Header{
		mq.HeaderTraceparent: {"00-9b50637fdd9f4f1ba8222be9ccec1822-9c4efd1cb48876cf-01"},
		"baggage":            {"owner=batch"},
	})
	require.Equal(t, 1, baggage.FromContext(ctx).Len())
	deadline, _ := ctx.Deadline()
	probe := new(traceProbe)
	clk := clock.Real()
	c := breaker(t, clk, "events", CircuitPolicy{Failures: 1})
	streams := NewStreams(nil, c, mq.EventsStreamNames(1), time.Second, .05)
	pub := NewPublisher(probe, probe, clk, streams, streams, c.metrics)
	events := []biz.Event{sampleEvent(), sampleEvent()}
	retry := make([]biz.Envelope, len(events))
	parents := []string{
		"00-7f55eac7dddb454981f24503d66c3141-fc4efd1cb48876cf-00",
		"00-1555eac7dddb454981f24503d66c3141-bc4efd1cb48876cf-01",
	}
	states := []string{"route=blue", "route=green"}
	for i, parent := range parents {
		h := nats.Header{
			mq.HeaderTraceparent: {parent}, mq.HeaderTracestate: {states[i]},
			"baggage": {"owner=" + events[i].MID.String()},
		}
		sc := trace.SpanContextFromContext(mq.ExtractTrace(t.Context(), h))
		events[i].TraceParent = &sc
		retry[i] = biz.Envelope{TraceParent: &sc, Headers: h}
	}
	for _, result := range pub.PublishEvents(ctx, events) {
		require.ErrorIs(t, result.Err, mq.ErrInvalidEvent)
	}
	for _, err := range pub.Defer(ctx, retry, "p0") {
		require.ErrorIs(t, err, mq.ErrInvalidEvent)
	}
	for _, e := range events {
		pub.Trace(ctx, []biz.MessageTrace{{
			MID: e.MID, ReceiveTime: e.ReceiveTime, Identity: e.Identity, TraceParent: e.TraceParent,
		}})
	}
	for _, e := range events {
		pub.Realtime(ctx, e, nil)
	}
	for _, e := range events {
		pub.Reply(ctx, biz.Reply{Identity: e.Identity, TraceParent: e.TraceParent})
	}
	require.Len(t, probe.parents, 5*len(events))
	require.Len(t, probe.headers, 3*len(events))
	for i, sc := range probe.parents {
		n := i % len(events)
		want := trace.SpanContextFromContext(mq.ExtractTrace(t.Context(), retry[n].Headers))
		require.Truef(t, sc.Equal(want), "调用 %d 期望 %s，得到 %s", i, want.TraceID(), sc.TraceID())
		require.Zero(t, probe.bags[i])
		require.Equal(t, deadline, probe.limits[i])
	}
	for i, h := range probe.headers {
		n := i % len(events)
		require.Equal(t, parents[n], h.Get(mq.HeaderTraceparent))
		require.Equal(t, states[n], h.Get(mq.HeaderTracestate))
		if i/len(events) == 1 {
			require.Equal(t, "owner="+events[n].MID.String(), h.Get("baggage"))
		} else {
			require.Empty(t, h.Get("baggage"))
		}
	}
	require.Empty(t, pub.pending)
	require.Empty(t, pub.trace)
	child, fallback := messageContext(ctx, events[0].TraceParent), messageContext(ctx, nil)
	require.Zero(t, baggage.FromContext(fallback).Len())
	cancel()
	require.ErrorIs(t, child.Err(), context.Canceled)
	require.ErrorIs(t, fallback.Err(), context.Canceled)
}

func TestPublisherDrainBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		probe := new(traceProbe)
		clk := clock.Real()
		c := breaker(t, clk, "events", CircuitPolicy{Failures: 1})
		streams := NewStreams(nil, c, mq.EventsStreamNames(1), time.Second, .05)
		pub := NewPublisher(probe, probe, clk, streams, streams, c.metrics)
		pub.pending <- struct{}{}
		pub.trace <- struct{}{}
		start := clk.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
		defer cancel()
		require.ErrorIs(t, pub.Drain(ctx), context.DeadlineExceeded)
		require.Equal(t, 30*time.Millisecond, clk.Since(start))
		// 退出超时不得伪造确认或借出在途名额。收尾期间不接受新的发布。
		require.ErrorIs(t, pub.PublishEvents(t.Context(), []biz.Event{sampleEvent()})[0].Err, biz.ErrProcessing)
		require.ErrorIs(t, pub.Defer(t.Context(), []biz.Envelope{{}}, "p0")[0], biz.ErrProcessing)
		pub.Trace(t.Context(), []biz.MessageTrace{{}})
		require.Empty(t, probe.parents)
		require.Len(t, pub.pending, 1)
		require.Len(t, pub.trace, 1)
		pub.release(pub.pending)
		require.ErrorIs(t, pub.Drain(ctx), context.DeadlineExceeded)
		pub.release(pub.trace)
		require.NoError(t, pub.Drain(ctx))
	})
}

func TestPublisherDrainConcurrentCompletion(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for range 32 {
			p := NewPublisher(nil, nil, clock.Real(), nil, nil, nil)
			p.pending <- struct{}{}
			p.trace <- struct{}{}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			var g sync.WaitGroup
			g.Go(func() { p.release(p.pending) })
			g.Go(func() { p.release(p.trace) })
			err := p.Drain(ctx)
			cancel()
			g.Wait()
			require.NoError(t, err)
			require.NoError(t, p.Drain(ctx))
			require.Empty(t, p.pending)
			require.Empty(t, p.trace)
		}
	})
}
