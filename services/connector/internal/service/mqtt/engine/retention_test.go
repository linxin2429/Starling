package engine

import (
	"bytes"
	"log/slog"
	"net"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"
	"weak"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/connevent"
)

// 用独占大块内存的真实帧验证引用关系，避免依赖进程堆占用的波动。
func decodedFrame(t *testing.T, src packets.Packet, encode func(*packets.Packet, *bytes.Buffer) error,
	decode func(*packets.Packet, []byte) error,
) (packets.Packet, weak.Pointer[byte]) {
	t.Helper()
	src.ProtocolVersion = 5
	var buf bytes.Buffer
	require.NoError(t, encode(&src, &buf))
	body := buf.Bytes()[buf.Len()-src.FixedHeader.Remaining:]
	require.Greater(t, len(body), 32<<10)
	dst := packets.Packet{FixedHeader: src.FixedHeader, ProtocolVersion: 5}
	require.NoError(t, decode(&dst, body))
	return dst, weak.Make(&body[0])
}

func TestConnectFrameReleased(t *testing.T) {
	h := &harness{}
	server := mqtt.New(&mqtt.Options{Logger: slog.New(slog.DiscardHandler)})
	defer func() { require.NoError(t, server.Close()) }()
	e := &Engine{handler: h, cfg: conf.DefaultConfig().MQTT, clock: clock.Real(), broker: server}
	conn, remote := net.Pipe()
	defer func() { require.NoError(t, remote.Close()) }()
	p := &peer{Conn: conn, engine: e, deadline: time.Now().Add(time.Minute)}
	p.connect = func(s *biz.SessionSpec) biz.Handshake { return h.Connect(t.Context(), s, p) }
	cl := server.NewClient(p, "tcp", "", false)
	defer cl.Stop(nil)

	src := connectPacket()
	src.Properties.User = []packets.UserProperty{{Key: "k", Val: strings.Repeat("v", 60<<10)}}
	src.Properties.ReceiveMaximum = 3
	src.Properties.MaximumPacketSize = 4096
	pk, frame := decodedFrame(t, src, (*packets.Packet).ConnectEncode, (*packets.Packet).ConnectDecode)
	pk, err := p.first(cl, pk)
	require.NoError(t, err)
	cl.ParseConnect("tcp", pk)
	require.NoError(t, e.OnConnect(cl, pk))

	runtime.GC()
	require.Nil(t, frame.Value(), "会话仍引用 CONNECT 帧")
	require.Equal(t, testID, h.spec.Identity.ClientID())
	require.Equal(t, uint16(3), cl.Properties.Props.ReceiveMaximum)
	require.Equal(t, uint32(4096), cl.Properties.Props.MaximumPacketSize)
}

func TestSubscribeFrameReleased(t *testing.T) {
	e := &Engine{cfg: conf.DefaultConfig().MQTT}
	p := &peer{link: &harness{}}
	cl := &mqtt.Client{}
	cl.Net.Conn = p
	cl.State.Subscriptions = mqtt.NewSubscriptions()
	src := packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Subscribe, Qos: 1}, PacketID: 1,
		Filters: packets.Subscriptions{{Filter: own + "+"}},
	}
	src.Properties.User = []packets.UserProperty{{Key: "k", Val: strings.Repeat("v", 60<<10)}}
	pk, frame := decodedFrame(t, src, (*packets.Packet).SubscribeEncode, (*packets.Packet).SubscribeDecode)
	filters := e.OnSubscribe(cl, pk).Filters
	runtime.GC()
	require.Nil(t, frame.Value(), "订阅过滤器仍引用 SUBSCRIBE 帧")
	require.Equal(t, src.Filters, filters)
}

func TestAliasFrameReleased(t *testing.T) {
	p := &peer{engine: &Engine{clock: clock.Real()}, client: &mqtt.Client{}}
	p.client.State.TopicAliases = mqtt.NewTopicAliases(aliasMaximum)
	for _, topic := range []string{own + "a", own + "b"} {
		src := publish(topic, 1, 1)
		src.Payload = make([]byte, 64<<10)
		src.Properties = packets.Properties{TopicAlias: 1, TopicAliasFlag: true}
		pk, frame := decodedFrame(t, src, (*packets.Packet).PublishEncode, (*packets.Packet).PublishDecode)
		_, err := p.readPublish(pk)
		require.NoError(t, err)
		p.AfterPublish()
		runtime.GC()
		require.Nil(t, frame.Value(), "主题别名仍引用 PUBLISH 帧")
		require.Equal(t, topic, p.client.State.TopicAliases.Inbound.Set(1, ""))
	}
}

func TestRejectedFrameReleased(t *testing.T) {
	traces := connevent.NewTraces(conf.DefaultConfig().Trace, nil, clock.Real(), nil, nil)
	src := publish("/other/topic", 1, 1)
	src.Payload = make([]byte, 64<<10)
	pk, frame := decodedFrame(t, src, (*packets.Packet).PublishEncode, (*packets.Packet).PublishDecode)
	traces.Reject(t.Context(), biz.Session{Epoch: 1}, biz.PublishRejected, biz.ACLDenied, pk.TopicName)
	runtime.GC()
	require.Nil(t, frame.Value(), "拒绝窗口仍引用 PUBLISH 帧")
	runtime.KeepAlive(traces)
}

func TestOversizeAlias(t *testing.T) {
	h := newHarness(t, 5)
	h.establish(connectPacket())
	p, ok := h.wire.(*peer)
	require.True(t, ok)
	send := func(name string, code byte) string {
		t.Helper()
		pk := publish(name, 1, 1)
		pk.Properties = packets.Properties{TopicAlias: 1, TopicAliasFlag: true}
		h.send(pk)
		require.Equal(t, code, h.read(packets.Puback).ReasonCode)
		return (<-h.messages).Topic
	}
	require.Equal(t, own+"old", send(own+"old", 0))
	head := own + strings.Repeat("x", topic.MaxTopicBytes-len(own)-1) + "界"
	for _, name := range []string{
		head + strings.Repeat("x", 65535-len(head)),
		"$share/" + strings.Repeat("g", 1024) + "/topic",
	} {
		require.Equal(t, name, send(name, 0x90))
		stored := p.client.State.TopicAliases.Inbound.Set(1, "")
		require.LessOrEqual(t, len(stored), topic.MaxTopicBytes+utf8.UTFMax+1)
		require.True(t, utf8.ValidString(stored))
		for range 2 {
			repeated := send("", 0x90)
			require.True(t, strings.HasPrefix(repeated, name[:topic.MaxTopicBytes]))
		}
	}
	next := own + strings.Repeat("b", topic.MaxTopicBytes-len(own))
	require.Equal(t, next, send(next, 0))
	require.Equal(t, next, send("", 0))
}

func TestOversizeAliasValidatesFullTopic(t *testing.T) {
	h := newHarness(t, 5)
	h.establish(connectPacket())
	pk := publish(own+strings.Repeat("x", 1024)+"#", 1, 1)
	pk.Properties = packets.Properties{TopicAlias: 1, TopicAliasFlag: true}
	h.send(pk)
	require.Equal(t, byte(0x82), h.read(packets.Disconnect).ReasonCode)
}

func TestDiscardedQoS0ReleasesFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := harnessWithTransport(t, 5, true)
		h.establish(connectPacket())
		p, ok := h.wire.(*peer)
		require.True(t, ok)
		for _, name := range []string{"$SHARE", "$share/" + strings.Repeat("g", 1024), ""} {
			pk := publish(name, 0, 0)
			pk.Properties = packets.Properties{TopicAlias: 1, TopicAliasFlag: true}
			pk.Payload = make([]byte, 64<<10)
			h.send(pk)
			h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
			h.read(packets.Pingresp)
			synctest.Wait()
			require.Zero(t, h.processed.Load())
			require.True(t, p.inbound == nil, "mochi 丢弃的 QoS0 帧仍留在连接上")
		}
	})
}
