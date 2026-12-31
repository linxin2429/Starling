//go:build integration

package server

import (
	"encoding/json/v2"
	"strconv"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	framelog "github.com/linxin2429/Starling/pkg/mq/telemetry"
)

const testReport = "/sys/" + nodeProduct + "/" + nodeDevice + "/thing/property/post"

func (p *platform) partition(t *testing.T) int {
	t.Helper()
	id, err := idgen.Parse(p.id.deviceID)
	require.NoError(t, err)
	return mq.Partition(id, p.cfg.NATS.Partitions)
}

// toggle 直接写入开关。登记与就绪的核对属于 iotctl，不在接入节点内。
func (p *platform) toggle(t *testing.T, node *running, partitions ...int) {
	t.Helper()
	body, err := json.Marshal(framelog.Switch{Partitions: append([]int{}, partitions...)})
	require.NoError(t, err)
	_, err = p.bus.JetStream().Publish(t.Context(), "$KV."+mq.BucketTelemetry+".switch", body)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		return testutil.ToFloat64(node.node.in.metrics.FramingPartitions) == float64(len(partitions))
	}, 10*time.Second, 50*time.Millisecond)
}

func send(t *testing.T, c *mqtt.Client, id uint16, body string) byte {
	t.Helper()
	require.NoError(t, c.WritePacket(packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1}, PacketID: id, TopicName: testReport,
		Payload: []byte(body),
	}))
	ack := readPacket(t, c, packets.Puback)
	require.Equal(t, id, ack.PacketID)
	return ack.ReasonCode
}

// TestTelemetryLogSwitch 用真实设备连接核对开关的打开、写满与关闭。连接在切换期间保持不断。
func TestTelemetryLogSwitch(t *testing.T) {
	p := launchPlatform(t)
	ctx, js := t.Context(), p.bus.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, telemetryStreams(p.cfg.NATS.Partitions)...))
	p.cfg.Telemetry.Enabled = true
	p.cfg.Uplink.CommitTimeout = 1500 * time.Millisecond
	node := startNode(t, p.cfg)
	device := login(t, node, p.id.secret, 5, 0)
	p.event(t, eventv1.UplinkKind_UPLINK_KIND_CONNECT)

	require.Zero(t, send(t, device, 1, "closed"))
	require.Equal(t, []byte("closed"), p.event(t, eventv1.UplinkKind_UPLINK_KIND_PUBLISH).GetPayload())

	part := p.partition(t)
	p.toggle(t, node, part)
	for i := range 3 {
		require.Zero(t, send(t, device, uint16(i+2), "framed-"+strconv.Itoa(i)))
	}
	raw, err := js.Stream(ctx, mq.PartitionStreamName(mq.StreamTelemetryRaw, part))
	require.NoError(t, err)
	info, err := raw.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 3, info.State.Msgs, "逐条等待确认的设备每条一帧")
	for i := range 3 {
		stored, err := raw.GetMsg(ctx, uint64(i+1))
		require.NoError(t, err)
		f, err := framelog.DecodeUplink(&mq.Message{Subject: stored.Subject, Header: stored.Header, Data: stored.Data})
		require.NoError(t, err)
		require.Len(t, f.GetEntries(), 1)
		var e eventv1.UplinkEnvelope
		require.NoError(t, proto.Unmarshal(f.GetEntries()[0].GetEnvelope(), &e))
		require.Equal(t, "framed-"+strconv.Itoa(i), string(e.GetPayload()))
		require.Equal(t, p.id.deviceID, e.GetDeviceId())
	}

	full := raw.CachedInfo().Config
	full.MaxBytes = 1
	_, err = js.UpdateStream(ctx, full)
	require.NoError(t, err)
	require.Equal(t, byte(0x83), send(t, device, 5, "rejected"), "写满时把背压传给设备")

	p.toggle(t, node)
	require.Zero(t, send(t, device, 6, "reopened"))
	require.Equal(t, []byte("reopened"), p.event(t, eventv1.UplinkKind_UPLINK_KIND_PUBLISH).GetPayload(),
		"帧和被拒绝的上报都没有写入 UPLINK")
	node.stop(t)
}
