//go:build integration

package data

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type rejectReply struct{}

func (rejectReply) Reply(context.Context, string, *eventv1.DownlinkMessage) error {
	return context.DeadlineExceeded
}

func pressurePublisher(t *testing.T) (*Publisher, *mq.Conn) {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.StartNATS(t)}
	cfg.AsyncMaxPending = 4096
	conn, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	clk := clock.Real()
	c := breaker(t, clk, "events", CircuitPolicy{
		Failures: 1, ProbeInterval: time.Second, MaxProbeInterval: 30 * time.Second, WatchPeriod: time.Minute,
	})
	streams := NewStreams(conn, c, mq.EventsStreamNames(1), 10*time.Second, .05)
	// 只有 core 订阅而没有流时服务端不会返回无响应者，模拟整段时间没有 PubAck。
	for _, subj := range []string{"iot.evt.>", "iot.trace.>"} {
		_, err = conn.NATS().Subscribe(subj, func(*nats.Msg) {})
		require.NoError(t, err)
	}
	require.NoError(t, conn.Flush(t.Context()))
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"})
	return NewPublisher(pub, rejectReply{}, clk, streams, streams, c.metrics), conn
}

func saturate(t *testing.T, p *Publisher, conn *mq.Conn, n int) {
	t.Helper()
	ev := sampleEvent()
	ctx := t.Context()
	stream := mq.EventsStream(0, mq.StreamOptions{})
	_, err := conn.JetStream().CreateStream(ctx, stream)
	require.NoError(t, err)
	tr := biz.MessageTrace{Identity: ev.Identity, ReceiveTime: ev.EventTime, Code: 200, Topic: "test", Protocol: 1}
	for range min(n, traceCapacity) + 1 {
		tr.MID = idgen.New()
		p.Trace(ctx, []biz.MessageTrace{tr})
	}
	require.Len(t, p.trace, min(n+1, traceCapacity))
	require.NoError(t, p.PublishEvents(ctx, []biz.Event{ev})[0].Err)
	require.NoError(t, conn.JetStream().DeleteStream(ctx, stream.Name))
	messages := make([]biz.Event, n)
	for i := range messages {
		messages[i] = ev
		messages[i].MID = idgen.New()
	}
	// 明确等到全部异步发布都已交给 JetStream，再让批次提前结束。
	// 固定等待两秒在竞态检查与覆盖率同时启用时可能打断消息构造。
	wait, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var results []biz.Published
	go func() {
		defer close(done)
		results = p.PublishEvents(wait, messages)
	}()
	defer func() {
		cancel()
		<-done
	}()
	require.Eventually(t, func() bool {
		return conn.JetStream().PublishAsyncPending() == n+min(n+1, traceCapacity)
	}, 5*time.Second, time.Millisecond)
	cancel()
	<-done
	require.Len(t, results, n)
	for _, result := range results {
		require.ErrorIs(t, result.Err, context.Canceled)
	}
	// 外层等待到期不能把尚未结束的名额借出去给新批次。
	require.Len(t, p.pending, n)
	require.Eventually(t, func() bool { return len(p.pending) == 0 && len(p.trace) == 0 },
		10*time.Second, 50*time.Millisecond)
	require.Equal(t, eventCapacity, cap(p.pending)-len(p.pending))
	require.Equal(t, traceCapacity, cap(p.trace)-len(p.trace))
}

func TestPressureRecovery(t *testing.T) {
	p, conn := pressurePublisher(t)
	saturate(t, p, conn, eventCapacity)
	for range 9 {
		saturate(t, p, conn, 1)
	}
	ctx := t.Context()
	res := p.PublishEvents(ctx, []biz.Event{{}})
	require.ErrorIs(t, res[0].Err, biz.ErrEventInvalid)
	require.ErrorIs(t, p.Defer(ctx, []biz.Envelope{{}}, "p0")[0], biz.ErrEventInvalid)
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, p.PublishEvents(ctx, []biz.Event{sampleEvent()})[0].Err, biz.ErrProcessing)
	p.Trace(ctx, []biz.MessageTrace{{MID: idgen.New()}})
	p.Reply(ctx, biz.Reply{})
	p.Realtime(ctx, sampleEvent(), nil)
}
