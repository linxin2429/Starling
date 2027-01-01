package downlink

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

const (
	testNode = "connector-1"
	written  = eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN
	failed   = eventv1.DeliveryResult_DELIVERY_RESULT_ERROR
)

func message(kind route) *eventv1.DownlinkMessage {
	msg := &eventv1.DownlinkMessage{
		Mid: idgen.NewString(), TenantId: idgen.NewString(), DeviceId: idgen.NewString(),
		ProductKey: "ABCD1234", DeviceName: "device0", Qos: 1,
		Topic: "/sys/ABCD1234/device0/thing/property/set", Payload: []byte("payload"),
		Kind:       eventv1.DownlinkKind_DOWNLINK_KIND_PROPERTY_SET,
		ExpireTime: timestamppb.New(time.Unix(1_900_000_030, 0)),
	}
	switch kind {
	case systemReply:
		msg.Kind = eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY
		msg.Topic = "/sys/ABCD1234/device0/thing/property/post_reply"
		msg.ConnectionId, msg.Qos = "connector-1-4", 0
		msg.ExpireTime.Seconds -= 20
	case broadcast:
		msg.Kind = eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM
		msg.Topic = "/broadcast/" + msg.ProductKey + "/commands"
		msg.DeviceId, msg.DeviceName = "", ""
	case command:
	}
	return msg
}

func receive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatal("未收到预期消息")
		var zero T
		return zero
	}
}

func connect(t *testing.T, url string, options ...mq.Option) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	options = append(options, mq.WithLogger(slog.New(slog.DiscardHandler)), mq.WithClock(clock.NewFake(time.Unix(1_900_000_000, 0))))
	conn, err := mq.Connect(t.Context(), cfg, options...)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		assert.NoError(t, conn.Close(ctx))
	})
	return conn
}

func subscribe(t *testing.T, conn *mq.Conn, h mq.CoreHandler) {
	t.Helper()
	sub, err := conn.Subscribe(t.Context(), mq.DownSubject(testNode), mq.SubscribeOptions{}, h)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, sub.Unsubscribe()); receive(t, sub.Closed()) })
	require.NoError(t, conn.Flush(t.Context()))
}

func TestClientSendAndReply(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command"})
	processor := NewClient(conn, ClientOptions{Service: "processor"})
	require.Equal(t, 2*time.Second, client.timeout)
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"})
	seen := make(chan *mq.Message, 2)
	subscribe(t, conn, func(ctx context.Context, req *mq.Message) {
		seen <- req
		if req.Reply != "" {
			assert.NoError(t, pub.Reply(ctx, req, mq.Event{
				Type: mq.CETypeDownlinkAcknowledged, Tenant: req.Tenant(),
				Payload: &eventv1.DeliveryAck{Mid: req.ID(), Node: testNode, Result: written},
			}))
		}
	})
	for _, kind := range []route{command, systemReply} {
		msg := message(kind)
		if kind == command {
			ack, err := client.Send(t.Context(), testNode, msg)
			require.NoError(t, err)
			require.Equal(t, written, ack.Result)
		} else {
			require.NoError(t, processor.Reply(t.Context(), testNode, msg))
		}
		req := receive(t, seen)
		require.Equal(t, mq.DownSubject(testNode), req.Subject)
		require.Equal(t, msg.Mid, req.ID())
		require.Equal(t, msg.Mid, req.Header.Get(mq.HeaderMsgID))
		require.Equal(t, msg.TenantId, req.Tenant().String())
		require.Equal(t, mq.CETypeDownlinkRequested, req.Type())
		require.True(t, req.Time().Equal(conn.Clock().Now()))
		if kind == command {
			require.NotEmpty(t, req.Reply)
			require.Equal(t, "/iot/command", req.Source())
		} else {
			require.Empty(t, req.Reply)
			require.Equal(t, "/iot/processor", req.Source())
		}
		var got eventv1.DownlinkMessage
		require.NoError(t, req.Unmarshal(&got))
		require.True(t, proto.Equal(msg, &got))
	}
}

func TestClientRequestErrors(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command", Timeout: 100 * time.Millisecond})
	msg := message(command)
	ack, err := client.Send(t.Context(), testNode, msg)
	require.Nil(t, ack)
	require.ErrorIs(t, err, ErrNoResponders)
	require.NotErrorIs(t, err, ErrAckTimeout)
	seen := make(chan struct{}, 1)
	subscribe(t, conn, func(context.Context, *mq.Message) { seen <- struct{}{} })
	ack, err = client.Send(t.Context(), testNode, msg)
	require.Nil(t, ack)
	require.ErrorIs(t, err, ErrAckTimeout)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotErrorIs(t, err, ErrNoResponders)
	receive(t, seen)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = client.Send(ctx, testNode, msg)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, client.Reply(ctx, testNode, message(systemReply)), context.Canceled)
	_, err = client.Send(t.Context(), "*", msg)
	require.ErrorIs(t, err, ErrInvalidMessage)
	_, err = client.Send(t.Context(), testNode, message(broadcast))
	require.ErrorIs(t, err, ErrInvalidMessage)
	require.ErrorIs(t, client.Reply(t.Context(), "*", message(systemReply)), ErrInvalidMessage)
	require.ErrorIs(t, client.Reply(t.Context(), testNode, msg), ErrInvalidMessage)
	require.Empty(t, client.Broadcast(t.Context(), nil, msg))
	require.ErrorIs(t, client.Broadcast(t.Context(), []string{testNode}, msg)[0].Err, ErrInvalidMessage)
}

// NATS 客户端在断线期间缓存发布内容，重连后仍会发出。未连接时拒绝发送，恢复后节点不会再收到该请求。
func TestClientNotConnected(t *testing.T) {
	url := mqtest.RunServer(t)
	seen := make(chan string, 2)
	subscribe(t, connect(t, url), func(_ context.Context, req *mq.Message) { seen <- req.ID() })
	proxy := mqtest.NewProxy(t, strings.TrimPrefix(url, "nats://"))
	conn := connect(t, "nats://"+proxy.Addr())
	client := NewClient(conn, ClientOptions{Service: "command", Timeout: 100 * time.Millisecond})
	proxy.Cut()
	require.Eventually(t, func() bool { return !conn.NATS().IsConnected() }, 5*time.Second, time.Millisecond)
	_, rejected := client.Send(t.Context(), testNode, message(command))
	proxy.Restore()
	require.Eventually(t, conn.NATS().IsConnected, 15*time.Second, time.Millisecond)
	// 同一连接按序发出缓存与新请求，节点首先收到的必须是恢复后的请求。
	next := message(command)
	_, err := client.Send(t.Context(), testNode, next)
	require.ErrorIs(t, err, ErrAckTimeout)
	require.Equal(t, next.Mid, receive(t, seen))
	require.Empty(t, seen)
	require.ErrorIs(t, rejected, ErrNotConnected)
	require.NotErrorIs(t, rejected, ErrAckTimeout)
}

func TestClientRejectsUnrelatedAcks(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command"})
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"})
	type mutate func(*mq.Event, *eventv1.DeliveryAck)
	next := make(chan mutate, 1)
	subscribe(t, conn, func(ctx context.Context, req *mq.Message) {
		ack := &eventv1.DeliveryAck{Mid: req.ID(), Node: testNode, Result: written}
		ev := mq.Event{Tenant: req.Tenant(), Type: mq.CETypeDownlinkAcknowledged, Payload: ack}
		(<-next)(&ev, ack)
		assert.NoError(t, pub.Reply(ctx, req, ev))
	})
	for name, change := range map[string]mutate{
		"tenant":    func(ev *mq.Event, _ *eventv1.DeliveryAck) { ev.Tenant = idgen.New() },
		"type":      func(ev *mq.Event, _ *eventv1.DeliveryAck) { ev.Type = mq.CETypeDownlinkRequested },
		"source":    func(ev *mq.Event, _ *eventv1.DeliveryAck) { ev.Source = mq.SourceOf("command") },
		"eventID":   func(ev *mq.Event, a *eventv1.DeliveryAck) { ev.ID = uuid.MustParse(a.Mid) },
		"wire":      func(ev *mq.Event, _ *eventv1.DeliveryAck) { ev.Payload = nil; ev.Data = []byte{0xff} },
		"node":      func(_ *mq.Event, a *eventv1.DeliveryAck) { a.Node = "connector-2" },
		"mid":       func(_ *mq.Event, a *eventv1.DeliveryAck) { a.Mid = idgen.NewString() },
		"result":    func(_ *mq.Event, a *eventv1.DeliveryAck) { a.Result = 999 },
		"detail":    func(_ *mq.Event, a *eventv1.DeliveryAck) { a.Detail = "publish_failed" },
		"recipient": func(_ *mq.Event, a *eventv1.DeliveryAck) { a.RecipientCount = 2 },
	} {
		t.Run(name, func(t *testing.T) {
			next <- change
			ack, err := client.Send(t.Context(), testNode, message(command))
			require.ErrorIs(t, err, ErrInvalidAck)
			require.Nil(t, ack)
		})
	}
}

func TestClosedConnection(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	client := NewClient(conn, ClientOptions{Service: "command"})
	require.NoError(t, conn.Close(t.Context()))
	require.Error(t, client.Reply(t.Context(), testNode, message(systemReply)))
	_, err := Serve(t.Context(), conn, testNode, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck { return nil }, ServeOptions{})
	require.Error(t, err)
}
