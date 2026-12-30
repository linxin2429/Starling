package engine

import (
	"bytes"
	"testing"
	"testing/synctest"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestSubscriptionMatchSnapshot(t *testing.T) {
	p := &peer{client: &mqtt.Client{}}
	subs := mqtt.NewSubscriptions()
	p.client.State.Subscriptions = subs
	name := own + "alarm"
	_, found := p.match(name)
	require.False(t, found)
	first := packets.Subscription{Filter: own + "+", Qos: 1, NoLocal: true, RetainAsPublished: true}
	subs.Add(first.Filter, first)
	got, found := p.match(name)
	require.True(t, found)
	require.True(t, got.NoLocal)
	require.Equal(t, byte(1), got.Qos)
	require.False(t, got.RetainAsPublished)
	require.Empty(t, got.Identifiers)
	_, found = p.match(name + "/other")
	require.False(t, found)
	first.Identifier = 17
	subs.Add(first.Filter, first)
	got, found = p.match(name)
	require.True(t, found)
	require.Equal(t, map[string]int{first.Filter: 17}, got.Identifiers)
	second := packets.Subscription{Filter: name, Qos: 2, Identifier: 19}
	subs.Add(name, second)
	merged, found := p.match(name)
	require.True(t, found)
	require.Equal(t, byte(2), merged.Qos)
	require.Equal(t, map[string]int{first.Filter: 17, name: 19}, merged.Identifiers)
	subs.Delete(first.Filter)
	gotAgain, found := p.match(name)
	require.True(t, found)
	require.Equal(t, map[string]int{name: 19}, gotAgain.Identifiers)
	require.Equal(t, map[string]int{first.Filter: 17}, got.Identifiers)
}

func BenchmarkMatchOneSubscription(b *testing.B) {
	p := &peer{client: &mqtt.Client{}}
	p.client.State.Subscriptions = mqtt.NewSubscriptions()
	p.client.State.Subscriptions.Add(own+"+", packets.Subscription{Filter: own + "+", Qos: 1})
	b.ReportAllocs()
	for b.Loop() {
		if sub, ok := p.match(own + "alarm"); !ok || sub.Qos != 1 {
			b.Fatal("单订阅匹配失败")
		}
	}
}

func TestOutboundPacketSize(t *testing.T) {
	for _, n := range []int{127, 128, 1024, 1025, 16384, 64 << 10} {
		pk := packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
			TopicName:   own + "alarm", ProtocolVersion: 5, PacketID: 42, Payload: make([]byte, n),
			Properties: packets.Properties{SubscriptionIdentifier: []int{12345}, CorrelationData: []byte("id")},
		}
		pk.Mods.AllowResponseInfo = true
		var wire bytes.Buffer
		require.NoError(t, pk.PublishEncode(&wire))
		pk.PacketID = 0
		require.True(t, fits(&pk, uint32(wire.Len())))
		require.False(t, fits(&pk, uint32(wire.Len()-1)))
		require.Zero(t, pk.PacketID)
	}
}

func BenchmarkOutboundPacketSize(b *testing.B) {
	pk := packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: 1},
		TopicName:   own + "alarm", ProtocolVersion: 5, Payload: make([]byte, 64<<10),
	}
	b.ReportAllocs()
	for b.Loop() {
		if !fits(&pk, 128<<10) {
			b.Fatal("报文应当满足上限")
		}
	}
}

func TestOutboundOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := harnessWithTransport(t, 5, true)
		h.establish(connectPacket())
		require.Equal(t, []byte{1}, h.subscribe(3, packets.Subscription{Filter: own + "#", Qos: 1}))
		m := &biz.Outbound{
			Topic: own + "alarm", QoS: 1, Payload: []byte("data"), Correlation: []byte("id"),
			Properties: map[string]string{"mqtt.user.area": "east"},
		}
		allow := func(byte) biz.Receipt { return biz.Receipt{} }
		gauge := h.engine.metrics.OutboundBytes
		used := func() float64 { return testutil.ToFloat64(gauge) }
		// 仅用计费项占满节点，不分配等量内存。拒绝后能够立即重试。
		_, release, ok := h.engine.outbound.Retain(&biz.Outbound{}, 192<<20-2<<10, gauge.Add)
		require.True(t, ok)
		require.Equal(t, biz.Receipt{Result: biz.DeliveryError, Detail: "publish_failed"}, h.wire.Deliver(m, allow))
		require.Equal(t, 1.0, testutil.ToFloat64(h.engine.metrics.OutboundRejected))
		release()
		require.Zero(t, used())
		require.Equal(t, biz.Written, h.wire.Deliver(m, allow).Result)
		m.Payload[0], m.Correlation[0] = '!', '!'
		msg := h.read(packets.Publish)
		require.Equal(t, "data", string(msg.Payload))
		require.Equal(t, "id", string(msg.Properties.CorrelationData))
		synctest.Wait()
		require.Greater(t, used(), float64(2<<10+len(m.Topic)+len(m.Payload)))
		h.confirm(msg.PacketID, 0x80)
		require.Zero(t, used())
		// QoS 0 直到写完才退，未确认的 QoS 1 在断连时退。
		m.QoS = 0
		require.Equal(t, biz.Written, h.wire.Deliver(m, allow).Result)
		synctest.Wait()
		require.Positive(t, used())
		h.read(packets.Publish)
		synctest.Wait()
		require.Zero(t, used())
		m.QoS = 1
		require.Equal(t, biz.Written, h.wire.Deliver(m, allow).Result)
		h.read(packets.Publish)
		synctest.Wait()
		require.Positive(t, used())
		h.client.Stop(nil)
		<-h.finished
		require.Zero(t, used())
	})
}
