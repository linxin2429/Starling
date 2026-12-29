//go:build integration

package pipeline

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// 多个过滤器与不相干的流尾共存。重投推进消费者序号时，最后一条的真实 ACK 仍不可省略。
func writerWatermarks(t *testing.T, b bus) {
	ctx := t.Context()
	t.Run("ScriptQueue", func(t *testing.T) { scriptRetryWatermark(t, b) })
	const name = "WATERMARK_TEST"
	stream, err := b.js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{"mark.>"}, Replicas: 3, MaxBytes: 1 << 20})
	require.NoError(t, err)
	cfg := jetstream.ConsumerConfig{
		Durable: "writer", AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 1,
		FilterSubjects: []string{"mark.*.x.>", "mark.*.y.>"},
	}
	consumer, err := b.js.CreateConsumer(ctx, name, cfg)
	require.NoError(t, err)
	for _, subject := range []string{"mark.0.x.p", "mark.0.z.p", "mark.0.y.p", "mark.0.z.q"} {
		_, err = b.js.Publish(ctx, subject, []byte{1})
		require.NoError(t, err)
	}
	_, err = consumer.Info(ctx)
	require.NoError(t, err)
	target, err := writerTarget(ctx, stream, consumer)
	require.NoError(t, err)
	require.EqualValues(t, 3, target)
	goals := []floor{{name, cfg.Durable, target}}
	next := func() jetstream.Msg {
		t.Helper()
		m, err := consumer.Next(jetstream.FetchMaxWait(5 * time.Second))
		require.NoError(t, err)
		return m
	}
	for range 2 {
		require.NoError(t, next().Nak())
	}
	m := next()
	require.Equal(t, "mark.0.x.p", m.Subject())
	require.NoError(t, m.DoubleAck(ctx))
	info, err := consumer.Info(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, info.AckFloor.Consumer, target)
	ok, err := b.caughtUp(ctx, goals)
	require.NoError(t, err)
	require.False(t, ok)
	e, _ := timedFault(t, outage)
	e.bus = b
	// 真实 NATS 连接与受控时钟，恢复发起后只剩 2 秒可用，未确认的写入必须报超时。
	resume := e.clk.Now().Add(-15*time.Minute + 2*time.Second)
	require.ErrorIs(t, e.awaitFloors(ctx, "unacked", resume, goals), errFailed)
	require.NotContains(t, e.r.Metrics, "unacked")
	m = next()
	require.Equal(t, "mark.0.y.p", m.Subject())
	ok, err = b.caughtUp(ctx, goals)
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, m.DoubleAck(ctx))
	ok, err = b.caughtUp(ctx, goals)
	require.NoError(t, err)
	require.True(t, ok)
	// 三副本的过滤消费者跳过不匹配的消息时只推进投递位置，确认水位停在最后一条匹配的消息上。
	for range 3 {
		_, err = b.js.Publish(ctx, "mark.0.z.p", []byte{1})
		require.NoError(t, err)
	}
	_, err = consumer.Next(jetstream.FetchMaxWait(time.Second))
	require.ErrorIs(t, err, nats.ErrTimeout)
	idle, err := consumer.Info(ctx)
	require.NoError(t, err)
	require.Greater(t, idle.Delivered.Stream, idle.AckFloor.Stream)
	target, err = writerTarget(ctx, stream, consumer)
	require.NoError(t, err)
	require.Equal(t, idle.Delivered.Stream, target)
	goals[0].sequence = target
	ok, err = b.caughtUp(ctx, goals)
	require.NoError(t, err)
	require.True(t, ok)
	ack, err := b.js.Publish(ctx, "mark.0.x.p", []byte{1})
	require.NoError(t, err)
	goals[0].sequence = ack.Sequence
	m = next()
	ok, err = b.caughtUp(ctx, goals)
	require.NoError(t, err)
	require.False(t, ok)
	require.NoError(t, m.DoubleAck(ctx))
}

// 复用前一个 NAK 通告测试留下的待投递消息，验证旧水位必须等待 ACK，而新增消息不延长等待。
func scriptRetryWatermark(t *testing.T, b bus) {
	ctx := t.Context()
	s, err := b.js.Stream(ctx, mq.StreamScriptRetry)
	require.NoError(t, err)
	info := s.CachedInfo()
	require.EqualValues(t, 1, info.State.Msgs)
	require.ErrorIs(t, b.checkRetry(ctx, "p0"), errFailed)
	clk := stepClock{clock.NewFake(time.Unix(1000, 0))}
	require.ErrorIs(t, b.retryWindow(ctx, clk, "p0", clk.Now().Add(time.Second), (&layout{}).record()), errInvalid)
	targets := []floor{{mq.StreamScriptRetry, "workqueue", info.State.LastSeq}}
	ok, err := b.caughtUp(ctx, targets)
	require.NoError(t, err)
	require.False(t, ok)
	c, err := b.js.Consumer(ctx, mq.StreamScriptRetry, "processor-script-p0")
	require.NoError(t, err)
	m, err := c.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	_, err = b.js.Publish(ctx, mq.ScriptRetrySubject("p0", false), []byte{2})
	require.NoError(t, err)
	require.NoError(t, m.DoubleAck(ctx))
	require.Eventually(t, func() bool {
		ready, err := b.caughtUp(ctx, targets)
		return err == nil && ready
	}, 5*time.Second, 20*time.Millisecond)
	require.ErrorIs(t, b.checkRetry(ctx, "p0"), errFailed)
	m, err = c.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	require.NoError(t, m.DoubleAck(ctx))
	require.Eventually(t, func() bool { return b.checkRetry(ctx, "p0") == nil }, 5*time.Second, 20*time.Millisecond)
}

// 消费者快照到取数之间发生 ACK 时，兴趣保留会移除最后一条消息。仍须采纳真实的新投递序号。
func TestWatermarkAfterConcurrentAck(t *testing.T) {
	ctx := t.Context()
	conn, err := nats.Connect(mqtest.RunServer(t))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	b := bus{conn, js}
	_, err = b.uplinkFloors(ctx)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	_, err = b.writerFloors(ctx, outage)
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	_, err = b.caughtUp(ctx, []floor{{mq.StreamScriptRetry, "workqueue", 1}})
	require.ErrorIs(t, err, jetstream.ErrStreamNotFound)
	const stream = "EVENTS_0"
	opts := mq.StreamOptions{Replicas: 1, MaxBytes: 1 << 20}
	s, err := js.CreateStream(ctx, mq.EventsStream(0, opts))
	require.NoError(t, err)
	_, err = b.writerFloors(ctx, outage)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
	c, err := js.CreateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable: "data-writer-tdengine", FilterSubject: "iot.evt.0.>", AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	ack, err := js.Publish(ctx, "iot.evt.0.prop.sample", []byte{1})
	require.NoError(t, err)
	mqtest.WaitPending(t, c, 1)
	msg, err := c.Next(jetstream.FetchMaxWait(2 * time.Second))
	require.NoError(t, err)
	require.NoError(t, msg.DoubleAck(ctx))
	require.Eventually(t, func() bool {
		snapshot, err := s.Info(ctx)
		return err == nil && snapshot.State.Msgs == 0
	}, 3*time.Second, 20*time.Millisecond)
	require.EqualValues(t, 1, c.CachedInfo().NumPending)
	want, err := writerTarget(ctx, s, c)
	require.NoError(t, err)
	require.Equal(t, ack.Sequence, want)
	all, err := js.CreateConsumer(ctx, stream, jetstream.ConsumerConfig{Durable: "unfiltered", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	want, err = writerTarget(ctx, s, all)
	require.NoError(t, err)
	require.Equal(t, ack.Sequence, want)
	require.NoError(t, js.DeleteStream(ctx, stream))
	_, err = writerTarget(ctx, s, c)
	require.Error(t, err)
}

// 保留一条尚未确认的上行。只有先处理完上游、脚本转存和后生成的写入，才能报告追平。
func TestAdapterCatchUpOrdering(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	var wg sync.WaitGroup
	defer func() { cancel(); wg.Wait() }()
	conn, err := nats.Connect(mqtest.RunServer(t))
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	e, _ := timedFault(t, outage)
	e.bus = bus{conn, js}
	createStreams(t, e.bus, 1)
	clk := clock.NewFake(e.clk.Now())
	e.clk, e.containers.clk = clk, clk
	_, err = js.CreateConsumer(ctx, mq.StreamScriptRetry, jetstream.ConsumerConfig{
		Durable: "processor-script-p0", AckPolicy: jetstream.AckExplicitPolicy, FilterSubject: mq.ScriptRetrySubject("p0", false),
	})
	require.NoError(t, err)
	next := func(subject, durable string) jetstream.Msg {
		t.Helper()
		ack, err := js.Publish(ctx, subject, []byte{1})
		require.NoError(t, err)
		c, err := js.Consumer(ctx, ack.Stream, durable)
		require.NoError(t, err)
		m, err := c.Next(jetstream.FetchMaxWait(3 * time.Second))
		require.NoError(t, err)
		return m
	}
	input := next(mq.UplinkSubject(0), "processor-uplink")
	done := make(chan error, 1)
	wg.Go(func() { done <- e.adapterCatchUp(ctx) })
	wait := func() {
		t.Helper()
		require.Eventually(t, func() bool { return clk.Waiters() == 1 }, 3*time.Second, 10*time.Millisecond)
	}
	wait()
	clk.Advance(30 * time.Minute)
	wait()
	script := next(mq.ScriptRetrySubject("p0", false), "processor-script-p0")
	require.NoError(t, input.DoubleAck(ctx))
	clk.Advance(time.Second)
	wait()
	output := next(mq.EventSubject(0, mq.EventTypeProp, idgen.New(), idgen.New()), "data-writer-tdengine")
	require.NoError(t, script.DoubleAck(ctx))
	clk.Advance(time.Second)
	wait()
	require.NoError(t, output.DoubleAck(ctx))
	clk.Advance(time.Second)
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case err := <-done:
		require.NoError(t, err)
	}
	require.Equal(t, 1.0, e.r.Metrics["uplink_catch_up_seconds"])
	require.Equal(t, 2.0, e.r.Metrics["script_catch_up_seconds"])
	require.Equal(t, 3.0, e.r.Metrics["catch_up_seconds"])
	require.Equal(t, 1.0, e.r.Metrics["outage.EVENTS_0.data-writer-tdengine.stream_seq"])
}

// 真实三节点路由。data-writer 从第二个节点拉取并确认，iotctl 在第一个节点只读采集。
// 用独立 TRACE 分区保留真实用户 ACL、WorkQueue 与三副本存储配置，不改服务权限。
func writerObservation(t *testing.T, b bus, endpoint, password string) {
	t.Helper()
	ctx := t.Context()
	conn, err := nats.Connect(endpoint, nats.UserInfo("data-writer", password), nats.NoReconnect(), nats.IgnoreDiscoveredServers())
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	require.NotEqual(t, b.conn.ConnectedServerId(), conn.ConnectedServerId())
	js, err := jetstream.New(conn)
	require.NoError(t, err)
	cfg := mq.TraceStream(0, mq.StreamOptions{MaxBytes: 2048, Replicas: 3})
	stream, err := b.js.CreateStream(ctx, cfg)
	require.NoError(t, err)
	_, err = stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: traceWriter, AckPolicy: jetstream.AckExplicitPolicy, MaxDeliver: writerLimits()[traceWriter],
	})
	require.NoError(t, err)
	c, err := js.Consumer(ctx, cfg.Name, traceWriter)
	require.NoError(t, err)
	w, err := b.watchWriters(clock.Real())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unsubscribe(w.subs)) })
	publish := func(size int) {
		t.Helper()
		_, err := b.js.Publish(ctx, mq.TraceSubject(0), make([]byte, size))
		require.NoError(t, err)
	}
	publish(1100)
	require.NoError(t, nextWriterMsg(t, c).DoubleAck(ctx))
	publish(1100)
	require.NoError(t, nextWriterMsg(t, c).NakWithDelay(time.Minute))
	// 收到第 3 条的重投，说明延迟 NAK 触发的检查已经结束，原因见 TestWriterTraceEviction。
	publish(1)
	require.NoError(t, nextWriterMsg(t, c).NakWithDelay(time.Millisecond))
	require.NoError(t, nextWriterMsg(t, c).DoubleAck(ctx))
	require.EventuallyWithT(t, func(tt *assert.CollectT) {
		events, err := w.collect(ctx, b.conn)
		nak, ack := events.NAK, events.ACK
		require.NoError(tt, err)
		require.Len(tt, nak, 2)
		require.Len(tt, ack, 1)
		require.EqualValues(tt, 2, nak[0].Sequence)
		require.EqualValues(tt, 3, ack[0].Sequence)
		require.EqualValues(tt, 4, ack[0].Delivered)
		require.EqualValues(tt, 3, nak[1].Sequence)
	}, 5*time.Second, 20*time.Millisecond)
	publish(1100)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 4, info.State.FirstSeq, "未确认的第 2 条 TRACE 被 MaxBytes 淘汰")
	checkTraceEviction(t, w, b, 2)
	require.NoError(t, nextWriterMsg(t, c).DoubleAck(ctx))
}
