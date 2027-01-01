//go:build integration

package server

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/chunk"
	"github.com/linxin2429/Starling/protocol/topic"
)

// 真实订阅三个 durable，并在原连接上接收系统应答。事件生产者只在测试进程中运行。
func TestRequestConsumers(t *testing.T) {
	e := newConsumerEnv(t)
	nc, err := nats.Connect(natsURL)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	node := "request-" + idgen.Compact(idgen.New())
	sub, err := nc.SubscribeSync(mq.DownSubject(node))
	require.NoError(t, err)
	require.NoError(t, nc.Flush())

	tenant, product, device, gateway := idgen.New(), idgen.New(), idgen.New(), idgen.New()
	partition := mq.Partition(device, e.cfg.Partitions())
	for _, tc := range []struct {
		class string
		kind  topic.Kind
	}{
		{"config", topic.KindConfigGet},
		{"shadow", topic.KindShadowUpdate},
		{"file", topic.KindFileDownload},
	} {
		t.Run(tc.class, func(t *testing.T) {
			name := topic.Build(tc.kind, "abc12345", "dev-0001", "")
			info, err := topic.Classify(name)
			require.NoError(t, err)
			method := info.Method
			if tc.kind == topic.KindShadowUpdate {
				method = "get"
			}
			now, mid := time.Now(), idgen.New()
			req := &eventv1.DeviceRequest{
				Topic: name, Method: method, DeviceMessageId: "17", Params: []byte("{}"), WantAck: true,
				Node: node, ConnectionId: "connection-1", Epoch: 12,
			}
			ev := &eventv1.DeviceEvent{
				Mid: mid.String(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REQUEST,
				TenantId: tenant.String(), ProductId: product.String(), DeviceId: device.String(), GatewayId: gateway.String(),
				EventTime: timestamppb.New(now), ReceiveTime: timestamppb.New(now),
				Payload: &eventv1.DeviceEvent_Request{Request: req},
			}
			e.publish(t, mq.Event{
				Subject: mq.EventSubject(partition, mq.RequestEventType(tc.class), tenant, product),
				Type:    mq.CETypeRequestReceived, ID: mid, Tenant: tenant, Time: now, Payload: ev,
			})
			raw, err := sub.NextMsg(20 * time.Second)
			require.NoError(t, err)
			require.Empty(t, raw.Reply)
			require.Equal(t, mq.SourceOf("device"), raw.Header.Get(mq.HeaderSource))
			var msg eventv1.DownlinkMessage
			require.NoError(t, proto.Unmarshal(raw.Data, &msg))
			require.Equal(t, eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY, msg.GetKind())
			require.Equal(t, device.String(), msg.GetDeviceId())
			require.Equal(t, gateway.String(), msg.GetGatewayId())
			require.Equal(t, tenant.String(), msg.GetTenantId())
			require.Equal(t, req.ConnectionId, msg.GetConnectionId())
			require.Zero(t, msg.GetQos())
			require.Equal(t, info.ReplyTopic(), msg.GetTopic())
			if tc.kind == topic.KindFileDownload {
				r, err := chunk.Decode(msg.GetPayload())
				require.NoError(t, err)
				require.Equal(t, alink.CodeUnsupported, r.Code)
				require.Equal(t, "17", r.ID)
				return
			}
			r, err := alink.ParseReply(msg.GetPayload())
			require.NoError(t, err)
			require.Equal(t, alink.CodeUnsupported, r.Code)
			require.Equal(t, "17", r.ID)
			if tc.kind == topic.KindShadowUpdate {
				require.Equal(t, "reply", r.Method)
			}
		})
	}
}
