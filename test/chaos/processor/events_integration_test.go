//go:build integration

package processor

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

func connector(t *testing.T, c *natscluster.Cluster) *mq.Publisher {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{c.Conn.ConnectedUrl()}
	cfg.Name, cfg.User, cfg.Password = "connector", "connector", c.Password("connector")
	cfg.Partitions = partitions
	bus, err := mq.Connect(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.WithoutCancel(t.Context()))) })
	return mq.NewPublisher(bus, mq.PublisherOptions{Service: "connector"})
}

type traffic struct {
	part                    int
	tenant, product, device uuid.UUID
	expected                []*eventv1.UplinkEnvelope
}

func newTraffic(part int) *traffic {
	id := idgen.New()
	for mq.Partition(id, partitions) != part {
		id = idgen.New()
	}
	return &traffic{part: part, tenant: idgen.New(), product: idgen.New(), device: id}
}

func (p *traffic) publish(t *testing.T, pub *mq.Publisher) {
	t.Helper()
	mid := idgen.New()
	uplink := &eventv1.UplinkEnvelope{
		Mid: mid.String(), TenantId: p.tenant.String(), ProductId: p.product.String(), DeviceId: p.device.String(),
		Kind: eventv1.UplinkKind_UPLINK_KIND_DELIVERED, DownlinkMid: idgen.NewString(), Epoch: 3, Qos: 1,
		ProductKey: "Product1", DeviceName: "meter1", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		Node: "connector-1", ConnectionId: "meter1#3", ReceiveTime: timestamppb.Now(),
	}
	ack, err := pub.Publish(t.Context(), mq.Event{
		Type: mq.CETypeUplinkReceived, ID: mid, Tenant: p.tenant, Subject: mq.UplinkSubject(p.part),
		Time: uplink.ReceiveTime.AsTime(), Payload: uplink,
	})
	require.NoError(t, err)
	p.expected = append(p.expected, uplink)
	require.EqualValues(t, len(p.expected), ack.Sequence)
}

// 两次取样之间此分区只有一条新消息，因此 consumer 序号增量就是它的总投递次数。
func (p *traffic) deliveries(t *testing.T, js jetstream.JetStream, previous uint64) uint64 {
	t.Helper()
	name := mq.PartitionStreamName(mq.StreamUplink, p.part)
	var seq uint64
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		consumer, err := js.Consumer(ctx, name, uplinkConsumer)
		if err != nil {
			return false
		}
		info := consumer.CachedInfo()
		if info.NumAckPending != 0 || info.AckFloor.Stream != uint64(len(p.expected)) {
			return false
		}
		seq = info.Delivered.Consumer
		return true
	}, 45*time.Second, 100*time.Millisecond, "等待 %s 上的 processor 完成确认", name)
	require.Greater(t, seq, previous)
	count := seq - previous
	if p.part == 0 {
		require.LessOrEqual(t, count, uint64(6))
	} else {
		require.EqualValues(t, 1, count)
	}
	t.Logf("%s 消息 %d 投递 %d 次", name, len(p.expected), count)
	return seq
}

func (p *traffic) verify(t *testing.T, js jetstream.JetStream) {
	t.Helper()
	name := mq.PartitionStreamName(mq.StreamEvents, p.part)
	stream, err := js.Stream(t.Context(), name)
	require.NoError(t, err)
	require.EqualValues(t, len(p.expected), stream.CachedInfo().State.Msgs)
	for i, expected := range p.expected {
		msg, err := stream.GetMsg(t.Context(), uint64(i+1))
		require.NoError(t, err)
		require.Equal(t, expected.Mid, msg.Header.Get(mq.HeaderID))
		require.Equal(t, mq.EventSubject(p.part, mq.EventTypeDelivery, p.tenant, p.product), msg.Subject)
		var actual eventv1.DeviceEvent
		require.NoError(t, proto.Unmarshal(msg.Data, &actual))
		require.Equal(t, expected.Mid, actual.Mid)
		require.Equal(t, expected.TenantId, actual.TenantId)
		require.Equal(t, expected.DeviceId, actual.DeviceId)
		require.Equal(t, expected.DownlinkMid, actual.GetDelivery().GetCommandMid())
		require.Equal(t, expected.Epoch, actual.GetDelivery().GetEpoch())
		require.True(t, proto.Equal(expected.ReceiveTime, actual.ReceiveTime))
	}
}

func eventsAvailable(t *testing.T, a *app.App) {
	t.Helper()
	metrics, err := a.Metrics().Gather()
	require.NoError(t, err)
	for _, family := range metrics {
		if family.GetName() != "iot_processor_circuit_open" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "dependency" && label.GetValue() == "events" {
					require.Zero(t, metric.GetGauge().GetValue(), "短暂失主期间不应暂停其他分区")
					return
				}
			}
		}
	}
	t.Fatal("没有找到 EVENTS 熔断指标")
}

func TestEventsLeaderLoss(t *testing.T) {
	if !slices.Contains(strings.Split(os.Getenv("IOT_TEST_SUITE"), ","), "chaos") {
		t.Skip("TEST-46 要求显式选择 IOT_TEST_SUITE=chaos")
	}
	c := natscluster.Start(t)
	prepare(t, c)
	a := startProcessor(t, c)
	pub := connector(t, c)
	victim := isolateEventsLeader(t, c)
	affected, control := newTraffic(0), newTraffic(1)
	affected.publish(t, pub)
	control.publish(t, pub)
	before := affected.deliveries(t, c.JS, 0)
	other := control.deliveries(t, c.JS, 0)
	target := group{stream: mq.PartitionStreamName(mq.StreamEvents, 0)}
	leader, err := c.KillLeader(t.Context(), target.stream)
	require.NoError(t, err)
	require.Equal(t, victim, leader)
	start := time.Now()
	affected.publish(t, pub)
	control.publish(t, pub)
	other = control.deliveries(t, c.JS, other)
	healthy := time.Since(start)
	eventsAvailable(t, a)
	after := affected.deliveries(t, c.JS, before)
	recovery := time.Since(start)
	eventsAvailable(t, a)
	info, err := target.state(t.Context(), c.JS)
	require.NoError(t, err)
	require.NotNil(t, info)
	require.NotEmpty(t, info.Leader)
	require.NotEqual(t, leader, info.Leader)
	t.Logf("%s 主节点 %s 宕机，新主节点 %s，正常分区完成用时 %s，受影响分区 %s",
		target.stream, leader, info.Leader, healthy, recovery)
	require.NoError(t, c.Restart(t.Context(), leader))
	target.synchronized(t, c.JS, "")
	affected.publish(t, pub)
	control.publish(t, pub)
	affected.deliveries(t, c.JS, after)
	control.deliveries(t, c.JS, other)
	affected.verify(t, c.JS)
	control.verify(t, c.JS)
	dlq, err := c.JS.Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	require.Zero(t, dlq.CachedInfo().State.Msgs)
	eventsAvailable(t, a)
}
