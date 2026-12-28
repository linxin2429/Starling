package service

import (
	"bytes"
	"context"
	"encoding/base64"
	"log/slog"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	delivery "github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/downlink"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

type deliveryNode struct {
	session biz.Session
	metrics *telemetry.Metrics
	log     bytes.Buffer
	clk     *clock.Fake
	handle  delivery.Handler
	deliver func(*biz.Outbound, bool) biz.Receipt
}

func (n *deliveryNode) Session() biz.Session   { return n.session }
func (*deliveryNode) Closing() biz.Reason      { return "" }
func (*deliveryNode) CanSubscribe(string) bool { return true }
func (n *deliveryNode) Deliver(m *biz.Outbound, limited bool) biz.Receipt {
	return n.deliver(m, limited)
}

func (n *deliveryNode) Current(k biz.Key) downlink.Target {
	if k == n.session.Key {
		return n
	}
	return nil
}

func (n *deliveryNode) Connection(id string) downlink.Target {
	if id == n.session.ConnectionID() {
		return n
	}
	return nil
}

func (n *deliveryNode) Subscribers(string) []string {
	return []string{"gone", n.session.ConnectionID()}
}

func newDeliveryNode() *deliveryNode {
	n := &deliveryNode{
		clk: clock.NewFake(time.Unix(1_900_000_000, 0)),
		session: biz.Session{
			Device: biz.Device{
				Key:      biz.Key{ProductKey: "Star1234", DeviceName: "sensor1"},
				TenantID: idgen.New(), DeviceID: idgen.New(),
			},
			Epoch: 20, Node: "node-1",
		},
		metrics: telemetry.New(prometheus.NewRegistry()),
	}
	logger := telemetry.NewLogger(slog.New(slog.NewJSONHandler(&n.log, nil)), n.clk)
	n.handle = NewDownlink(n, n, n.clk, n.metrics, logger)
	return n
}

func (n *deliveryNode) message() *eventv1.DownlinkMessage {
	return &eventv1.DownlinkMessage{
		Mid: idgen.NewString(), Kind: eventv1.DownlinkKind_DOWNLINK_KIND_PROPERTY_SET,
		TenantId: n.session.TenantID.String(), DeviceId: n.session.DeviceID.String(),
		ProductKey: n.session.ProductKey, DeviceName: n.session.DeviceName,
		Topic: "/sys/Star1234/sensor1/thing/property/set", Payload: []byte("payload"), Qos: 1,
		ExpireTime: timestamppb.New(n.clk.Now().Add(30 * time.Second)),
	}
}

func (n *deliveryNode) broadcast() *eventv1.DownlinkMessage {
	m := n.message()
	m.DeviceId, m.DeviceName = "", ""
	m.Topic, m.Kind = "/broadcast/Star1234/updates", eventv1.DownlinkKind_DOWNLINK_KIND_CUSTOM
	return m
}

func (n *deliveryNode) reply() *eventv1.DownlinkMessage {
	m := n.message()
	m.Qos, m.ConnectionId = 0, n.session.ConnectionID()
	m.Topic, m.Kind = "/sys/Star1234/sensor1/thing/property/post_reply", eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY
	return m
}

func TestDownlinkAttributes(t *testing.T) {
	t.Parallel()
	n := newDeliveryNode()
	m := n.message()
	m.Properties = map[string]string{
		"mqtt.content_type": "application/octet-stream", "mqtt.response_topic": "/resp",
		"mqtt.correlation_data": "AP+qAQ==", "mqtt.user.region": "cn",
		"mqtt.test": "secret_1", "opaque": "secret_2",
	}
	raw := proto.CloneOf(m)
	n.deliver = func(pkt *biz.Outbound, limited bool) biz.Receipt {
		assert.True(t, limited)
		assert.Equal(t, m.Mid, pkt.MID.String())
		assert.Equal(t, m.Payload, pkt.Payload)
		assert.Equal(t, m.Topic, pkt.Topic)
		assert.Equal(t, byte(1), pkt.QoS)
		assert.Equal(t, m.ExpireTime.AsTime(), pkt.Expires)
		assert.Equal(t, []byte{0, 255, 170, 1}, pkt.Correlation)
		assert.Len(t, pkt.Properties, 4)
		assert.Equal(t, "cn", pkt.Properties["mqtt.user.region"])
		assert.Equal(t, "/resp", pkt.Properties["mqtt.response_topic"])
		assert.NotContains(t, pkt.Properties, "opaque")
		assert.NotContains(t, pkt.Properties, "mqtt.test")
		return biz.Receipt{Result: biz.Written, Detail: "qos0_or_downgraded"}
	}
	for range 2 {
		ack := n.handle(t.Context(), m, true)
		require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult())
		assert.Equal(t, "qos0_or_downgraded", ack.Detail)
		assert.True(t, proto.Equal(raw, m))
	}
	assert.Equal(t, 1, strings.Count(n.log.String(), "unknown_downlink_property"))
	assert.NotContains(t, n.log.String(), "secret_")
	assert.Contains(t, n.log.String(), "WARN")
	assert.Equal(t, 2.0, testutil.ToFloat64(n.metrics.Downlink.WithLabelValues(biz.Written)))
}

func TestDownlinkInvalid(t *testing.T) {
	t.Parallel()
	n := newDeliveryNode()
	for _, tc := range []struct {
		name   string
		mutate func(*eventv1.DownlinkMessage)
	}{
		{"timestamp", func(m *eventv1.DownlinkMessage) { m.ExpireTime = nil }},
		{"qos", func(m *eventv1.DownlinkMessage) { m.Qos = 2 }},
		{"topic", func(m *eventv1.DownlinkMessage) { m.Topic = "/one/#" }},
		{"invalid_shape", func(m *eventv1.DownlinkMessage) { m.Topic = "topic" }},
		{"device", func(m *eventv1.DownlinkMessage) { m.DeviceId = "invalid" }},
		{"tenant", func(m *eventv1.DownlinkMessage) { m.TenantId = uuid.Nil.String() }},
		{"mid", func(m *eventv1.DownlinkMessage) { m.Mid = "" }},
		{"broadcast", func(m *eventv1.DownlinkMessage) { m.DeviceId = "" }},
		{"unbound_reply", func(m *eventv1.DownlinkMessage) {
			m.Kind = eventv1.DownlinkKind_DOWNLINK_KIND_SYSTEM_REPLY
		}},
		{"invalid_correlation_before_expiry", func(m *eventv1.DownlinkMessage) {
			m.ExpireTime = timestamppb.New(n.clk.Now())
			m.Properties["mqtt.correlation_data"] = "not_base64"
		}},
		{"nonzero_unused_bits", func(m *eventv1.DownlinkMessage) {
			m.Properties["mqtt.correlation_data"] = "BB=="
		}},
		{"whitespace", func(m *eventv1.DownlinkMessage) { m.Properties["mqtt.correlation_data"] = "AA==\n" }},
		{"long_binary", func(m *eventv1.DownlinkMessage) {
			m.Properties["mqtt.correlation_data"] = base64.StdEncoding.EncodeToString(make([]byte, math.MaxUint16+1))
		}},
		{"long_string", func(m *eventv1.DownlinkMessage) {
			m.Properties["mqtt.content_type"] = strings.Repeat("a", math.MaxUint16+1)
		}},
		{"null", func(m *eventv1.DownlinkMessage) { m.Properties["mqtt.user.value"] = "\x00" }},
		{"wildcard", func(m *eventv1.DownlinkMessage) { m.Properties["mqtt.response_topic"] = "/test/+" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := n.message()
			m.Properties = map[string]string{}
			tc.mutate(m)
			ack := n.handle(t.Context(), m, true)
			assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, ack.GetResult())
			assert.Equal(t, "request_invalid", ack.GetDetail())
		})
	}
}

func TestDownlinkReceiptMetrics(t *testing.T) {
	t.Parallel()
	n := newDeliveryNode()
	verify := func(m *eventv1.DownlinkMessage, result eventv1.DeliveryResult) {
		t.Helper()
		require.Equal(t, result, n.handle(t.Context(), m, true).GetResult())
	}
	msg := n.message()
	msg.DeviceId = idgen.NewString()
	verify(msg, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION)
	assert.Equal(t, 1.0, testutil.ToFloat64(n.metrics.Mismatch))
	msg = n.message()
	msg.GatewayId = idgen.NewString()
	verify(msg, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION)
	msg.ExpireTime = timestamppb.New(n.clk.Now())
	verify(msg, eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED)
	reply := n.reply()
	reply.ConnectionId += "-old"
	assert.Nil(t, n.handle(t.Context(), reply, false))
	assert.Equal(t, 3.0, testutil.ToFloat64(n.metrics.Downlink.WithLabelValues(biz.NoSession)))
	assert.Equal(t, 1.0, testutil.ToFloat64(n.metrics.Mismatch))
	n.deliver = func(*biz.Outbound, bool) biz.Receipt { return biz.Receipt{Result: biz.Limited} }
	verify(n.message(), eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED)
	n.deliver = func(*biz.Outbound, bool) biz.Receipt { return biz.Receipt{Result: biz.NotSubscribed} }
	verify(n.message(), eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED)
	ack := n.handle(t.Context(), n.broadcast(), true)
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult())
	assert.Zero(t, ack.RecipientCount)
	assert.Equal(t, 2.0, testutil.ToFloat64(n.metrics.BroadcastSkipped))
}

func FuzzCorrelationData(f *testing.F) {
	for _, value := range []string{"", "AA==", "AA==\r\n", "AP+qAQ==", "not_base64"} {
		f.Add(value)
	}
	f.Fuzz(func(t *testing.T, value string) {
		m := &biz.Outbound{Properties: map[string]string{"mqtt.correlation_data": value}}
		decoded, err := base64.StdEncoding.DecodeString(value)
		valid := err == nil && len(decoded) <= math.MaxUint16 && base64.StdEncoding.EncodeToString(decoded) == value
		if decodeProperties(m) != valid || valid && !bytes.Equal(m.Correlation, decoded) {
			t.Fatal("Correlation Data 解析与标准形式不符")
		}
	})
}

func (n *deliveryNode) serve(t *testing.T, service string) (*delivery.Client, *delivery.Subscription) {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{mqtest.RunServer(t)}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithClock(n.clk), mq.WithLogger(slog.New(slog.DiscardHandler)))
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		assert.NoError(t, conn.Close(ctx))
	})
	sub, err := delivery.Serve(t.Context(), conn, n.session.Node, n.handle, delivery.ServeOptions{Workers: 1, BroadcastWorkers: 1})
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, sub.Unsubscribe())
		<-sub.Closed()
	})
	return delivery.NewClient(conn, delivery.ClientOptions{Service: service, Timeout: 5 * time.Second}), sub
}

func TestDownlinkDuringBroadcast(t *testing.T) {
	t.Parallel()
	n := newDeliveryNode()
	command, reply, broadcast := n.message(), n.reply(), n.broadcast()
	started, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	n.deliver = func(m *biz.Outbound, limited bool) biz.Receipt {
		switch m.Topic {
		case command.Topic:
			assert.True(t, limited)
			assert.Equal(t, command.Mid, m.MID.String())
		case reply.Topic:
			assert.False(t, limited)
			assert.Zero(t, m.QoS)
			assert.Empty(t, m.MID)
		case broadcast.Topic:
			assert.False(t, limited)
			assert.Empty(t, m.MID)
			close(started)
			select {
			case <-ctx.Done():
				return biz.Receipt{Result: biz.DeliveryError, Detail: "publish_failed"}
			case <-release:
			}
		default:
			t.Errorf("非预期 Topic %s", m.Topic)
		}
		return biz.Receipt{Result: biz.Written}
	}
	client, sub := n.serve(t, "command")
	node := n.session.Node
	var wg sync.WaitGroup
	var results []delivery.BroadcastResult
	wg.Go(func() { results = client.Broadcast(ctx, []string{node}, broadcast) })
	defer func() { cancel(); wg.Wait() }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("没有进入广播处理")
	}
	require.NoError(t, client.Reply(ctx, node, reply))
	ack, err := client.Send(ctx, node, command)
	require.NoError(t, err)
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.Result)
	assert.Equal(t, command.Mid, ack.Mid)
	assert.Equal(t, node, ack.Node)
	assert.Equal(t, 2.0, testutil.ToFloat64(n.metrics.Downlink.WithLabelValues(biz.Written)))
	close(release)
	wg.Wait()
	require.Len(t, results, 1)
	require.NoError(t, results[0].Err)
	assert.Equal(t, broadcast.Mid, results[0].Ack.Mid)
	assert.Equal(t, int32(1), results[0].Ack.RecipientCount)
	require.NoError(t, sub.Drain(ctx))
	assert.Equal(t, 3.0, testutil.ToFloat64(n.metrics.Downlink.WithLabelValues(biz.Written)))
	assert.Equal(t, 1.0, testutil.ToFloat64(n.metrics.BroadcastSkipped))
}

func TestNotificationSource(t *testing.T) {
	t.Parallel()
	for _, service := range []string{"command", "device"} {
		t.Run(service, func(t *testing.T) {
			n := newDeliveryNode()
			written := make(chan uuid.UUID, 1)
			n.deliver = func(pkt *biz.Outbound, _ bool) biz.Receipt {
				written <- pkt.MID
				return biz.Receipt{Result: biz.Written}
			}
			client, _ := n.serve(t, service)
			send := func(path string) {
				t.Helper()
				msg := n.message()
				msg.Kind = eventv1.DownlinkKind_DOWNLINK_KIND_NOTIFY
				msg.Topic = "/sys/Star1234/sensor1/thing/" + path
				ack, err := client.Send(t.Context(), n.session.Node, msg)
				require.NoError(t, err)
				if service == "command" && path != "job/notify" {
					require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, ack.GetResult())
					require.Equal(t, "topic_not_allowed", ack.GetDetail())
					require.Empty(t, written)
				} else {
					require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult())
					require.Equal(t, msg.Mid, ack.GetMid())
					require.Len(t, written, 1)
					if service == "command" {
						require.Equal(t, msg.Mid, (<-written).String())
					} else {
						require.Equal(t, uuid.Nil, <-written)
					}
				}
			}
			for _, path := range []string{"job/notify", "disable", "enable", "credential_reset", "delete"} {
				send(path)
			}
		})
	}
}
