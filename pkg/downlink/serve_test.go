package downlink

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func serve(t *testing.T, conn *mq.Conn, node string, h Handler, opts ServeOptions) *Subscription {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel() // 启动后取消启动上下文，不应中断订阅。
	sub, err := Serve(ctx, conn, node, h, opts)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, sub.Unsubscribe()); receive(t, sub.Closed()) })
	return sub
}

func block(ctx context.Context, release <-chan struct{}) {
	select {
	case <-release:
	case <-ctx.Done():
	}
}

func TestServeDeviceOrderAndParallelism(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command"})
	first, second, other := message(systemReply), message(systemReply), message(command)
	other.DeviceName = "device1"
	require.NotEqual(t, shard(first, 2), shard(other, 2))
	entered := make(chan string, 3)
	hold := make(chan struct{})
	sub := serve(t, conn, testNode, func(ctx context.Context, msg *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck {
		assert.Equal(t, msg.Mid == other.Mid, wantAck)
		entered <- msg.Mid
		if msg.Mid == first.Mid {
			block(ctx, hold)
		}
		return &eventv1.DeliveryAck{Result: written}
	}, ServeOptions{Workers: 2})

	require.NoError(t, client.Reply(t.Context(), testNode, first))
	require.Equal(t, first.Mid, receive(t, entered))
	require.NoError(t, client.Reply(t.Context(), testNode, second))
	ack, err := client.Send(t.Context(), testNode, other)
	require.NoError(t, err)
	require.Equal(t, other.Mid, ack.Mid)
	require.Equal(t, testNode, ack.Node)
	require.Equal(t, other.Mid, receive(t, entered))
	close(hold)
	require.NoError(t, sub.Drain(t.Context()))
	require.Equal(t, second.Mid, receive(t, entered))
	require.NoError(t, sub.Drain(t.Context()))
}

func TestServeAckAndTrace(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	defer provider.Shutdown(t.Context())
	conn := connect(t, mqtest.RunServer(t), mq.WithTracerProvider(provider))
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "command"})
	ctx, root := provider.Tracer("test").Start(t.Context(), "command")
	defer root.End()
	msg := message(command)
	seen := make(chan trace.SpanContext, 1)
	serve(t, conn, testNode, func(ctx context.Context, m *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck {
		assert.True(t, wantAck)
		assert.True(t, proto.Equal(msg, m))
		seen <- trace.SpanContextFromContext(ctx)
		return &eventv1.DeliveryAck{Result: written, Detail: "qos0_or_downgraded"}
	}, ServeOptions{})
	resp, err := pub.Request(ctx, request(msg))
	require.NoError(t, err)
	require.True(t, validHeaders(resp, mq.CETypeDownlinkAcknowledged, "connector"))
	require.Equal(t, uuid.Version(7), uuid.MustParse(resp.ID()).Version())
	require.NotEqual(t, msg.Mid, resp.ID())
	require.Equal(t, msg.TenantId, resp.Tenant().String())
	require.True(t, conn.Clock().Now().Equal(resp.Time()))
	var ack eventv1.DeliveryAck
	require.NoError(t, resp.Unmarshal(&ack))
	require.Equal(t, written, ack.Result)
	require.Equal(t, msg.Mid, ack.Mid)
	require.Equal(t, "qos0_or_downgraded", ack.Detail)
	call := receive(t, seen)
	require.Equal(t, root.SpanContext().TraceID(), call.TraceID())
	require.NotEqual(t, root.SpanContext().SpanID(), call.SpanID())
	replyCtx := mq.ExtractTrace(t.Context(), resp.Header)
	require.Equal(t, call.SpanID(), trace.SpanContextFromContext(replyCtx).SpanID())
}

func request(msg *eventv1.DownlinkMessage) mq.Event {
	return mq.Event{
		Subject: mq.DownSubject(testNode), Type: mq.CETypeDownlinkRequested,
		ID: uuid.MustParse(msg.Mid), Tenant: uuid.MustParse(msg.TenantId), Payload: msg,
	}
}

func TestBroadcastQueueIsolated(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command"})
	entered, release := make(chan struct{}, 1), make(chan struct{})
	var calls, rejections atomic.Int64
	sub := serve(t, conn, testNode, func(ctx context.Context, m *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck {
		assert.True(t, wantAck)
		if m.DeviceId == "" {
			if calls.Add(1) == 1 {
				entered <- struct{}{}
			}
			block(ctx, release)
			return &eventv1.DeliveryAck{Result: written, RecipientCount: 1}
		}
		return &eventv1.DeliveryAck{Result: written}
	}, ServeOptions{BroadcastWorkers: 1, OnRejected: func() { rejections.Add(1) }})
	// 经同一连接连续发布，首条占住唯一广播协程，后续恰好填满广播队列。
	builder := mq.NewBuilder("command", conn.Clock(), nil)
	for i := range queueSize + 1 {
		ev := request(message(broadcast))
		raw, err := builder.Build(t.Context(), &ev)
		require.NoError(t, err)
		raw.Reply = "_INBOX.broadcast"
		require.NoError(t, conn.NATS().PublishMsg(raw))
		if i == 0 {
			receive(t, entered)
		}
	}
	result := client.Broadcast(t.Context(), []string{testNode}, message(broadcast))[0]
	require.NoError(t, result.Err)
	require.Equal(t, failed, result.Ack.Result)
	require.Equal(t, "publish_failed", result.Ack.Detail)
	require.EqualValues(t, 1, rejections.Load())
	ack, err := client.Send(t.Context(), testNode, message(command))
	require.NoError(t, err)
	require.Equal(t, written, ack.Result)
	close(release)
	require.NoError(t, sub.Drain(t.Context()))
	require.EqualValues(t, queueSize+1, calls.Load())
}

func TestBroadcastParallelOutcomes(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command"})
	msg := message(broadcast)
	first, second := make(chan struct{}), make(chan struct{})
	for i, node := range []string{testNode, "connector-2"} {
		serve(t, conn, node, func(ctx context.Context, m *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck {
			assert.True(t, proto.Equal(msg, m))
			assert.True(t, wantAck)
			if i == 0 {
				close(first)
				block(ctx, second)
			} else {
				close(second)
				block(ctx, first)
			}
			return &eventv1.DeliveryAck{Result: written, RecipientCount: int32(i)}
		}, ServeOptions{})
	}
	nodes := []string{"connector-2", "absent", testNode}
	results := client.Broadcast(t.Context(), nodes, msg)
	for i, r := range results {
		require.Equal(t, nodes[i], r.Node)
		if r.Node == "absent" {
			require.ErrorIs(t, r.Err, ErrNoResponders)
			continue
		}
		require.NoError(t, r.Err)
		require.Equal(t, msg.Mid, r.Ack.Mid)
		require.Equal(t, nodes[i], r.Ack.Node)
		require.Equal(t, written, r.Ack.Result)
	}
	require.EqualValues(t, 1, results[0].Ack.RecipientCount)
	require.Zero(t, results[2].Ack.RecipientCount)
}

func TestOrderedQueueBackpressure(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command"})
	reg := prometheus.NewRegistry()
	const pending = queueSize + 4
	const burst = 100
	var delivered atomic.Int64
	entered, release := make(chan struct{}), make(chan struct{})
	sub := serve(t, conn, testNode, func(ctx context.Context, _ *eventv1.DownlinkMessage, wantAck bool) *eventv1.DeliveryAck {
		if wantAck {
			return &eventv1.DeliveryAck{Result: written}
		}
		if delivered.Add(1) == 1 {
			close(entered)
		}
		block(ctx, release)
		return nil
	}, ServeOptions{Workers: 1, PendingMsgs: pending, Registerer: reg})
	require.NoError(t, client.Reply(t.Context(), testNode, message(systemReply)))
	receive(t, entered)
	for range queueSize {
		require.NoError(t, client.Reply(t.Context(), testNode, message(systemReply)))
	}
	// 广播回执证明上述有序队列已填满，并已从 NATS 回调返回。
	barrier := client.Broadcast(t.Context(), []string{testNode}, message(broadcast))[0]
	require.NoError(t, barrier.Err)
	for range burst {
		require.NoError(t, client.Reply(t.Context(), testNode, message(systemReply)))
	}
	require.NoError(t, conn.Flush(t.Context()))
	dropped, err := sub.Dropped()
	require.NoError(t, err)
	require.Equal(t, burst-pending, dropped)
	all, err := reg.Gather()
	require.NoError(t, err)
	require.Len(t, all, 1)
	require.Equal(t, "iot_downlink_dropped_total", all[0].GetName())
	require.Equal(t, float64(dropped), all[0].Metric[0].Counter.GetValue())

	close(release)
	require.NoError(t, sub.Drain(t.Context()))
	require.EqualValues(t, queueSize+1+burst-dropped, delivered.Load())
	all, err = reg.Gather()
	require.NoError(t, err)
	require.Empty(t, all)
}

func TestServeStopCancelsWorker(t *testing.T) {
	for _, method := range []string{"unsubscribe", "timeout", "closed"} {
		t.Run(method, func(t *testing.T) {
			conn := connect(t, mqtest.RunServer(t))
			client := NewClient(conn, ClientOptions{Service: "command"})
			entered, returned := make(chan struct{}), make(chan struct{})
			sub := serve(t, conn, testNode, func(ctx context.Context, _ *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
				close(entered)
				<-ctx.Done()
				close(returned)
				return nil
			}, ServeOptions{Workers: 1})
			require.NoError(t, client.Reply(t.Context(), testNode, message(systemReply)))
			receive(t, entered)
			for range queueSize + 1 {
				require.NoError(t, client.Reply(t.Context(), testNode, message(systemReply)))
			}
			require.NoError(t, conn.Flush(t.Context()))
			switch method {
			case "unsubscribe":
				require.NoError(t, sub.Unsubscribe())
			case "timeout":
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				require.ErrorIs(t, sub.Drain(ctx), context.Canceled)
			case "closed":
				conn.NATS().Close()
			}
			receive(t, sub.Closed())
			receive(t, returned)
		})
	}
}
