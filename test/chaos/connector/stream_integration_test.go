//go:build integration

package connector_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
	"github.com/linxin2429/Starling/test/load/connector"
)

// 在新的三副本集群先验证故障范围、恢复与观察方式，保护长期压测项目中的积压。
func TestPartitionScope(t *testing.T) {
	c := natscluster.Start(t)
	ctx := t.Context()
	opts := mq.StreamOptions{Replicas: 3}
	require.NoError(t, mq.EnsureStreams(ctx, c.JS, mq.UplinkStream(0, opts), mq.UplinkStream(1, opts)))
	s, err := c.JS.Stream(ctx, mq.PartitionStreamName(mq.StreamUplink, 0))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		info, e := s.Info(ctx)
		if e != nil || info.Cluster == nil || len(info.Cluster.Replicas) != 2 {
			return false
		}
		for _, r := range info.Cluster.Replicas {
			if r.Offline || !r.Current {
				return false
			}
		}
		return true
	}, 30*time.Second, 100*time.Millisecond)
	device := connector.Device{ProductKey: "a1B2c3D4e5F", Name: "partition-test"}
	disconnects, err := connector.WatchDisconnects(ctx, c.Conn, "node-1", "node_down", []connector.Device{device})
	require.NoError(t, err)
	builder := mq.NewBuilder("connector", clock.Real(), nil)
	publish := func(part int, kind eventv1.UplinkKind) (*jetstream.PubAck, error) {
		mid := idgen.New()
		body := &eventv1.UplinkEnvelope{
			Kind: kind, Mid: mid.String(), Node: "node-1", ProductKey: device.ProductKey, DeviceName: device.Name,
			Epoch: 1, DeviceId: idgen.New().String(), Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		}
		if kind == eventv1.UplinkKind_UPLINK_KIND_DISCONNECT {
			body.Reason = "node_down"
		}
		msg, err := builder.Build(ctx, &mq.Event{
			ID: mid, Tenant: idgen.New(), Subject: mq.UplinkSubject(part), Type: mq.CETypeUplinkReceived, Payload: body,
		})
		if err != nil {
			return nil, err
		}
		return c.JS.PublishMsg(ctx, msg)
	}
	first, err := publish(0, eventv1.UplinkKind_UPLINK_KIND_CONNECT)
	require.NoError(t, err)
	withBlockedPartition(t, c.JS, 0, func() {
		_, err := publish(0, eventv1.UplinkKind_UPLINK_KIND_PUBLISH)
		require.Error(t, err)
		_, err = publish(1, eventv1.UplinkKind_UPLINK_KIND_PUBLISH)
		require.NoError(t, err)
		_, err = s.GetMsg(ctx, first.Sequence)
		require.NoError(t, err)
	})
	_, err = publish(0, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return disconnects.Check() == nil }, 5*time.Second, 25*time.Millisecond)
	info, err := s.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(2), info.State.Msgs)
}
