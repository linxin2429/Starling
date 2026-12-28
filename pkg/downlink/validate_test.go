package downlink

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestRequestRules(t *testing.T) {
	require.False(t, validRequest(nil, command))
	require.Equal(t, uuid.Nil, parseID("bad"))
	for _, tt := range []struct {
		name   string
		kind   route
		change func(*eventv1.DownlinkMessage)
	}{
		{"zero tenant", command, func(m *eventv1.DownlinkMessage) { m.TenantId = uuid.Nil.String() }},
		{"zero device", command, func(m *eventv1.DownlinkMessage) { m.DeviceId = uuid.Nil.String() }},
		{"zero gateway", command, func(m *eventv1.DownlinkMessage) { m.GatewayId = uuid.Nil.String() }},
		{"zero mid", command, func(m *eventv1.DownlinkMessage) { m.Mid = uuid.Nil.String() }},
		{"missing expiry", command, func(m *eventv1.DownlinkMessage) { m.ExpireTime = nil }},
		{"invalid expiry", command, func(m *eventv1.DownlinkMessage) { m.ExpireTime.Nanos = -1 }},
		{"invalid QoS", command, func(m *eventv1.DownlinkMessage) { m.Qos = 2 }},
		{"missing name", command, func(m *eventv1.DownlinkMessage) { m.DeviceName = "" }},
		{"unexpected connection", command, func(m *eventv1.DownlinkMessage) { m.ConnectionId = "a" }},
		{"broadcast topic", command, func(m *eventv1.DownlinkMessage) { m.Topic = "/broadcast/ABCD1234/cmd" }},
		{"missing connection", systemReply, func(m *eventv1.DownlinkMessage) { m.ConnectionId = "" }},
		{"reply QoS", systemReply, func(m *eventv1.DownlinkMessage) { m.Qos = 1 }},
		{"product mismatch", broadcast, func(m *eventv1.DownlinkMessage) { m.Topic = "/broadcast/ZZZZ0000/path" }},
		{"empty path", broadcast, func(m *eventv1.DownlinkMessage) { m.Topic = "/broadcast/ABCD1234/" }},
		{"unexpected name", broadcast, func(m *eventv1.DownlinkMessage) { m.DeviceName = "device0" }},
		{"unexpected gateway", broadcast, func(m *eventv1.DownlinkMessage) { m.GatewayId = idgen.NewString() }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			m := message(tt.kind)
			tt.change(m)
			require.False(t, validRequest(m, tt.kind))
		})
	}
}

func TestAckDetails(t *testing.T) {
	for result, details := range map[eventv1.DeliveryResult][]string{
		written: {"", "qos0_or_downgraded", "written_without_receipt"},
		failed:  {"topic_not_allowed", "request_invalid", "send_quota_exhausted", "publish_failed", "node_draining"},
		eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION:     {""},
		eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED:        {""},
		eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED: {""},
		eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED:   {""},
	} {
		ack := &eventv1.DeliveryAck{Node: testNode, Mid: idgen.NewString(), Result: result}
		for _, detail := range details {
			ack.Detail = detail
			require.True(t, validAck(ack, false))
		}
		ack.RecipientCount = 1
		require.Equal(t, result == written, validAck(ack, true))
		ack.RecipientCount = 0
		ack.Detail = "other_cause"
		require.False(t, validAck(ack, false))
	}
}

func TestInvalidRequestRejectedBeforeDelivery(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "command"})
	var rejects, calls atomic.Int64
	sub := serve(t, conn, testNode, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return &eventv1.DeliveryAck{Result: written}
	}, ServeOptions{OnRejected: func() { rejects.Add(1) }})
	for name, change := range map[string]func(*mq.Event, *eventv1.DownlinkMessage){
		"type":      func(ev *mq.Event, _ *eventv1.DownlinkMessage) { ev.Type = mq.CETypeDownlinkAcknowledged },
		"mid":       func(ev *mq.Event, _ *eventv1.DownlinkMessage) { ev.ID = idgen.New() },
		"tenant":    func(ev *mq.Event, _ *eventv1.DownlinkMessage) { ev.Tenant = idgen.New() },
		"malformed": func(ev *mq.Event, _ *eventv1.DownlinkMessage) { ev.Payload = nil; ev.Data = []byte{0xff} },
		"QoS":       func(_ *mq.Event, msg *eventv1.DownlinkMessage) { msg.Qos = 3 },
	} {
		t.Run(name, func(t *testing.T) {
			msg := message(command)
			ev := request(msg)
			change(&ev, msg)
			res, err := pub.Request(t.Context(), ev)
			require.NoError(t, err)
			var ack eventv1.DeliveryAck
			require.NoError(t, res.Unmarshal(&ack))
			require.Equal(t, failed, ack.Result)
			require.Equal(t, "request_invalid", ack.Detail)
			require.Equal(t, ev.ID.String(), ack.Mid)
			require.Equal(t, ev.Tenant, res.Tenant())
		})
	}

	// 即使误把 SYSTEM_REPLY 作为请求发出，服务端也不得发送回执。
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	ev := request(message(systemReply))
	ev.Source = mq.SourceOf("processor")
	_, err := pub.Request(ctx, ev)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, pub.PublishCore(t.Context(), request(message(command))))
	require.NoError(t, sub.Drain(t.Context()))
	require.EqualValues(t, 0, calls.Load())
	require.EqualValues(t, 7, rejects.Load())
}

func TestUncertainHandlerResultIsNeverReportedAsFailure(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	var calls atomic.Int64
	serve(t, conn, testNode, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		switch calls.Add(1) {
		case 1:
			panic("写出后意外异常")
		case 2:
			return nil
		default:
			return &eventv1.DeliveryAck{Result: written}
		}
	}, ServeOptions{Workers: 1})
	client := NewClient(conn, ClientOptions{Service: "command", Timeout: 100 * time.Millisecond})
	for range 2 {
		_, err := client.Send(t.Context(), testNode, message(command))
		require.ErrorIs(t, err, ErrAckTimeout)
	}
	ack, err := NewClient(conn, ClientOptions{Service: "command"}).Send(t.Context(), testNode, message(command))
	require.NoError(t, err)
	require.Equal(t, written, ack.Result)
}

func TestServeStartupErrors(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	h := func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck { return nil }
	for _, opts := range []ServeOptions{
		{Workers: 65}, {Workers: -1}, {BroadcastWorkers: 17}, {PendingMsgs: mq.DefaultPendingMsgs + 1}, {PendingBytes: -1},
	} {
		sub, err := Serve(t.Context(), conn, testNode, h, opts)
		require.Nil(t, sub)
		require.Error(t, err)
	}
	_, err := Serve(t.Context(), conn, "*", h, ServeOptions{})
	require.Error(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = Serve(ctx, conn, testNode, h, ServeOptions{})
	require.ErrorIs(t, err, context.Canceled)
	reg := prometheus.NewRegistry()
	sub := serve(t, conn, testNode, h, ServeOptions{Registerer: reg})
	_, err = Serve(t.Context(), conn, "other", h, ServeOptions{Registerer: reg})
	require.Error(t, err)
	_, err = NewClient(conn, ClientOptions{Service: "command"}).Send(t.Context(), "other", message(command))
	require.ErrorIs(t, err, ErrNoResponders)
	counter := sub.dropCounter()
	require.NoError(t, sub.Drain(t.Context()))
	require.NoError(t, reg.Register(counter))
	all, err := reg.Gather()
	require.NoError(t, err)
	require.Zero(t, all[0].Metric[0].Counter.GetValue())
}

func FuzzRequest(f *testing.F) {
	for _, kind := range []route{command, broadcast, systemReply} {
		data, err := proto.Marshal(message(kind))
		require.NoError(f, err)
		f.Add(data)
	}
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		msg := &eventv1.DownlinkMessage{}
		if proto.Unmarshal(data, msg) != nil {
			return
		}
		kind := routeOf(msg)
		if !validRequest(msg, kind) {
			return
		}
		require.NotEqual(t, uuid.Nil, parseID(msg.Mid))
		require.NotEqual(t, uuid.Nil, parseID(msg.TenantId))
		require.Equal(t, kind == broadcast, msg.DeviceId == "")
		require.Equal(t, kind == systemReply, msg.ConnectionId != "")
	})
}
