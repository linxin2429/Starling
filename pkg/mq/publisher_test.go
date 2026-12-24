package mq

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func domainEvent(id uuid.UUID) Event {
	return Event{
		Subject: DomainSubject("device", "device", "deleted"), Type: "iot.device.device.deleted.v1",
		ID: id, Tenant: tenantA, Payload: payload("dev-1"),
	}
}

func TestPublishDeduplicates(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "device"})
	id := uuid.Must(uuid.NewV7())

	ack, err := pub.Publish(t.Context(), domainEvent(id))
	require.NoError(t, err)
	assert.Equal(t, StreamDomain, ack.Stream)
	assert.False(t, ack.Duplicate)

	ack2, err := pub.Publish(t.Context(), domainEvent(id))
	require.NoError(t, err)
	assert.True(t, ack2.Duplicate, "相同 mid 在去重窗口内只写入一次")
	assert.Equal(t, ack.Sequence, ack2.Sequence)
	assert.Equal(t, uint64(1), streamCount(t, env.conn.js, StreamDomain))

	msgs := streamMsgs(t, env.conn.js, StreamDomain)
	require.Len(t, msgs, 1)
	assert.Equal(t, id.String(), msgs[0].Header.Get(HeaderID))
	var v wrapperspb.StringValue
	require.NoError(t, (&Message{Data: msgs[0].Data}).Unmarshal(&v))
	assert.Equal(t, "dev-1", v.GetValue())
	assert.Equal(t, 1, testutil.CollectAndCount(env.conn.metrics.publishSeconds), "按 stream 族记录发布耗时")
}

func TestPublishErrors(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "device"})

	_, err := pub.Publish(t.Context(), Event{Subject: "dom.>", Type: "iot.a.b.c.v1", Payload: payload("x")})
	require.ErrorIs(t, err, ErrInvalidEvent)
	assert.InDelta(t, 1, testutil.ToFloat64(env.conn.metrics.publishErrors.WithLabelValues(StreamDomain, errKindInvalid)), 0)

	// 没有 stream 承接该 subject：返回错误（MQ-54：调用方必须把背压传回上游）。
	_, err = pub.Publish(t.Context(), domainEvent(uuid.Nil))
	require.Error(t, err)
	assert.Equal(t, errKindNoResponder, errorKind(err))

	_, err = pub.PublishMsg(t.Context(), &nats.Msg{Subject: "dom.a.b.c", Header: nats.Header{}})
	require.ErrorIs(t, err, ErrInvalidEvent)
	_, err = pub.PublishMsg(t.Context(), &nats.Msg{Subject: "Bad"})
	require.ErrorIs(t, err, ErrInvalidEvent)
}

func TestErrorKind(t *testing.T) {
	t.Parallel()
	tests := []struct {
		err  error
		want string
	}{
		{ErrInvalidEvent, errKindInvalid},
		{context.DeadlineExceeded, errKindTimeout},
		{nats.ErrTimeout, errKindTimeout},
		{nats.ErrNoResponders, errKindNoResponder},
		{jetstream.ErrNoStreamResponse, errKindNoResponder},
		{&jetstream.APIError{Code: 503, ErrorCode: jetstream.JSErrCodeStreamNotFound}, errKindRejected},
		{errors.New("x"), errKindOther},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, errorKind(tt.err), tt.err.Error())
	}
}

func TestPublishBatch(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "device"})
	dup := uuid.Must(uuid.NewV7())
	evs := []Event{
		domainEvent(dup),
		domainEvent(uuid.Nil),
		domainEvent(dup), // 批内重复
		{Subject: "dom.x", Type: "bad", Payload: payload("x")},
		{Subject: "nostream.x", Type: "iot.a.b.c.v1", Payload: payload("x")},
	}
	res, err := pub.PublishBatch(t.Context(), evs)
	require.Error(t, err)
	require.Len(t, res, 5)
	require.NoError(t, res[0].Err)
	require.NoError(t, res[1].Err)
	assert.NotEqual(t, uuid.Nil, res[1].ID, "未设置的 mid 由发布器生成")
	require.NoError(t, res[2].Err)
	assert.True(t, res[2].Ack.Duplicate)
	require.ErrorIs(t, res[3].Err, ErrInvalidEvent)
	require.Error(t, res[4].Err)
	assert.Equal(t, uint64(2), streamCount(t, env.conn.js, StreamDomain))

	// PublishMsgs 对缺少必填头的消息逐条报错。
	out := pub.PublishMsgs(t.Context(), []*nats.Msg{{Subject: "dom.a.b.c"}})
	require.ErrorIs(t, out[0].Err, ErrInvalidEvent)

	// ctx 已过期：不发布，逐条返回 ctx 错误。
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	res, err = pub.PublishBatch(ctx, []Event{domainEvent(uuid.Nil)})
	require.Error(t, err)
	require.ErrorIs(t, res[0].Err, context.DeadlineExceeded)
	assert.Equal(t, uint64(2), streamCount(t, env.conn.js, StreamDomain), "ctx 已结束时不发布")
}

func TestCorePublishSubscribeAndRequest(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "command"})
	responder := NewPublisher(env.conn, PublisherOptions{Service: "connector"})

	got := make(chan *Message, 1)
	sub, err := env.conn.Subscribe(t.Context(), "rt.*.>", SubscribeOptions{}, func(_ context.Context, m *Message) {
		got <- m
	})
	require.NoError(t, err)
	defer func() { _ = sub.Unsubscribe() }()
	ev := Event{Subject: RealtimeSubject(tenantA, "prop"), Type: "iot.device.property.reported.v1", Payload: payload("p")}
	require.NoError(t, pub.PublishCore(t.Context(), ev))
	select {
	case m := <-got:
		assert.Equal(t, "iot.device.property.reported.v1", m.Type())
		assert.Equal(t, "/iot/command", m.Source())
	case <-time.After(5 * time.Second):
		t.Fatal("未收到 core 消息")
	}
	require.ErrorIs(t, pub.PublishCore(t.Context(), Event{Subject: "rt.>", Type: "x"}), ErrInvalidEvent)

	down := DownSubject("mqtt-1")
	rsub, err := env.conn.Subscribe(t.Context(), down, SubscribeOptions{Queue: "connector", PendingMsgs: 10, PendingBytes: 1 << 20},
		func(ctx context.Context, m *Message) {
			_ = responder.Reply(ctx, m, Event{
				Type: "iot.connector.delivery.acked.v1", ID: uuid.Must(uuid.Parse(m.ID())),
				Payload: wrapperspb.String("WRITTEN"),
			})
		})
	require.NoError(t, err)
	defer func() { _ = rsub.Drain() }()

	reqID := uuid.Must(uuid.NewV7())
	resp, err := pub.Request(t.Context(), Event{
		Subject: down, Type: "iot.command.downlink.requested.v1", ID: reqID,
		Payload: payload("cmd"),
	})
	require.NoError(t, err)
	assert.Equal(t, reqID.String(), resp.ID())
	var v wrapperspb.StringValue
	require.NoError(t, resp.Unmarshal(&v))
	assert.Equal(t, "WRITTEN", v.GetValue())

	_, err = pub.Request(t.Context(), Event{
		Subject: DownSubject("nobody"), Type: "iot.command.downlink.requested.v1",
		Payload: payload("cmd"),
	})
	require.Error(t, err)
	_, err = pub.Request(t.Context(), Event{Subject: "x.>", Type: "x"})
	require.ErrorIs(t, err, ErrInvalidEvent)

	require.ErrorIs(t, responder.Reply(t.Context(), &Message{}, Event{}), ErrInvalidEvent)
	require.ErrorIs(t, responder.Reply(t.Context(), &Message{Reply: "_INBOX.x"}, Event{Type: "bad"}), ErrInvalidEvent)

	_, err = env.conn.Subscribe(t.Context(), "bad subject", SubscribeOptions{}, nil)
	require.ErrorIs(t, err, ErrInvalidSubject)

	// 连接关闭后的错误路径。
	require.NoError(t, env.conn.Close(t.Context()))
	require.Error(t, pub.PublishCore(t.Context(), ev))
	require.Error(t, responder.Reply(t.Context(), &Message{Reply: "_INBOX.x"}, Event{Type: "iot.a.b.c.v1", Payload: payload("x")}))
	_, err = env.conn.Subscribe(t.Context(), "rt.>", SubscribeOptions{}, nil)
	require.Error(t, err)
	require.Error(t, sub.Unsubscribe())
	require.Error(t, rsub.Drain())
}

func TestPublishTracePropagation(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	env.ensureStandard(t)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "device"})
	ctx, parent := env.tp.Tracer("test").Start(t.Context(), "request")
	_, err := pub.Publish(ctx, domainEvent(uuid.Nil))
	parent.End()
	require.NoError(t, err)
	msgs := streamMsgs(t, env.conn.js, StreamDomain)
	require.Len(t, msgs, 1)
	tp := msgs[0].Header.Get(HeaderTraceparent)
	require.NotEmpty(t, tp)
	assert.Contains(t, tp, parent.SpanContext().TraceID().String())

	var producer bool
	for _, s := range env.spans.Ended() {
		if s.Name() == "publish DOMAIN" {
			producer = true
			assert.Equal(t, parent.SpanContext().TraceID(), s.SpanContext().TraceID())
		}
	}
	assert.True(t, producer, "发布时创建 producer span")
}

func TestForwardCore(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	ctx := t.Context()
	dest := RPCReplySubject(tenantA)
	pub := NewPublisher(env.conn, PublisherOptions{Service: "command"})
	sub, err := env.conn.nc.SubscribeSync(dest)
	require.NoError(t, err)
	require.NoError(t, env.conn.Flush(ctx))
	require.ErrorIs(t, pub.ForwardCore(ctx, dest, nil), ErrInvalidEvent)
	require.ErrorIs(t, pub.ForwardCore(ctx, ">", &Message{}), ErrInvalidEvent)
	src, parent := env.tp.Tracer("test").Start(ctx, "upstream")
	ev := domainEvent(uuid.Must(uuid.NewV7()))
	msg, err := NewBuilder("processor", nil, nil).Build(src, &ev)
	parent.End()
	require.NoError(t, err)
	msg.Reply = "old"
	m := messageFrom(msg)
	require.NoError(t, pub.ForwardCore(ctx, dest, m))
	got, err := sub.NextMsg(time.Second)
	require.NoError(t, err)
	assert.Equal(t, dest, got.Subject)
	assert.Equal(t, msg.Subject, m.Subject)
	assert.Empty(t, got.Reply)
	assert.Equal(t, msg.Header, got.Header)
	assert.NotEmpty(t, got.Header.Get(HeaderTraceparent))
	assert.Equal(t, msg.Data, got.Data)
	env.conn.nc.Close()
	require.ErrorIs(t, pub.ForwardCore(ctx, dest, m), nats.ErrConnectionClosed)
}
