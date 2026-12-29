package downlink

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestDownlinkSources(t *testing.T) {
	require.Empty(t, Source(t.Context()))
	conn := connect(t, mqtest.RunServer(t))
	seen := make(chan string, 1)
	serve(t, conn, testNode, func(ctx context.Context, _ *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		seen <- Source(ctx)
		return &eventv1.DeliveryAck{Result: written}
	}, ServeOptions{})
	for kind, allowed := range map[eventv1.DownlinkKind][]string{
		eventv1.DownlinkKind_DOWNLINK_KIND_PROPERTY_SET:   {"command"},
		eventv1.DownlinkKind_DOWNLINK_KIND_PROPERTY_GET:   {"command"},
		eventv1.DownlinkKind_DOWNLINK_KIND_SERVICE_INVOKE: {"command"},
		eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM:         {"command"},
		eventv1.DownlinkKind_DOWNLINK_KIND_RAW:            {"command"},
		eventv1.DownlinkKind_DOWNLINK_KIND_NOTIFY:         {"command", "device"},
		eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY:   {"processor", "device", "command", "ota", "pki"},
		eventv1.DownlinkKind_DOWNLINK_KIND_UNSPECIFIED:    nil,
		999: nil,
	} {
		for _, service := range []string{"command", "device", "processor", "ota", "pki", "alarm", "/iot/device", ""} {
			t.Run(kind.String()+"/"+service, func(t *testing.T) {
				client := NewClient(conn, ClientOptions{Service: service})
				var err error
				if kind == eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY {
					err = client.Reply(t.Context(), testNode, message(systemReply))
				} else {
					msg := message(command)
					msg.Kind = kind
					_, err = client.Send(t.Context(), testNode, msg)
				}
				if !slices.Contains(allowed, service) {
					require.ErrorIs(t, err, ErrInvalidMessage)
					return
				}
				require.NoError(t, err)
				require.Equal(t, service, receive(t, seen))
			})
		}
	}
}

func TestRejectUncheckedSource(t *testing.T) {
	conn := connect(t, mqtest.RunServer(t))
	rejected := make(chan struct{}, 1)
	serve(t, conn, testNode, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		t.Error("错误来源进入了下行处理器")
		return &eventv1.DeliveryAck{Result: written}
	}, ServeOptions{OnRejected: func() { rejected <- struct{}{} }})
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "device"})
	res, err := pub.Request(t.Context(), request(message(command)))
	require.NoError(t, err)
	var ack eventv1.DeliveryAck
	require.NoError(t, res.Unmarshal(&ack))
	require.Equal(t, failed, ack.Result)
	require.Equal(t, "request_invalid", ack.Detail)
	receive(t, rejected)

	for _, source := range []string{"processor", "/iot/other", "/iot/device/"} {
		ev := request(message(systemReply))
		ev.Source = source
		require.NoError(t, pub.PublishCore(t.Context(), ev))
		receive(t, rejected)
	}

	msg := message(command)
	ev := request(msg)
	raw, err := mq.NewBuilder("command", conn.Clock(), nil).Build(t.Context(), &ev)
	require.NoError(t, err)
	req := &mq.Message{Header: raw.Header, Reply: "_INBOX.device"}
	require.True(t, validEnvelope(req, msg, command, "command"))
	req.Header.Add(mq.HeaderSource, mq.SourceOf("device"))
	require.False(t, validEnvelope(req, msg, command, "command"))
}

func TestNotificationQoS(t *testing.T) {
	msg := message(command)
	msg.Qos = 0
	require.False(t, validRequest(msg, command))
	msg.Kind = eventv1.DownlinkKind_DOWNLINK_KIND_NOTIFY
	require.False(t, validRequest(msg, command))
	msg.Kind = eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM
	require.True(t, validRequest(msg, command))
}
