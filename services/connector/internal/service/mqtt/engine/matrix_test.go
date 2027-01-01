package engine

import (
	"bytes"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// TestMalformedConnect 用原始 CONNECT 验证保留位、清理标记与协议级别，逐字节校验 CONNACK。
func TestMalformedConnect(t *testing.T) {
	for _, tc := range []struct {
		name          string
		version, want byte
		protocol      string
		result        biz.Result
	}{
		{"MQIsdp", 3, 0x01, "MQIsdp", biz.BadProtocol},
		{"MQTT3", 3, 0x01, "MQTT", biz.BadProtocol},
		{"MQTT6", 6, 0x84, "MQTT", biz.BadProtocol},
		{"reserved311", 4, 0x01, "MQTT", biz.BadProtocol},
		{"reserved5", 5, 0x84, "MQTT", biz.BadProtocol},
		{"empty311", 4, 0x02, "MQTT", biz.BadClientID},
		{"empty5", 5, 0x85, "MQTT", biz.BadClientID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, tc.version)
			pk := connectPacket()
			pk.ProtocolVersion = tc.version
			pk.Connect.ProtocolName = []byte(tc.protocol)
			if tc.result == biz.BadClientID {
				pk.Connect.Clean = false
				pk.Connect.ClientIdentifier = ""
			}
			var encoded bytes.Buffer
			require.NoError(t, pk.ConnectEncode(&encoded))
			wire := encoded.Bytes()
			if strings.HasPrefix(tc.name, "reserved") {
				position := bytes.Index(wire, []byte(tc.protocol)) + len(tc.protocol) + 1
				wire[position] |= 1
			}
			_, err := h.client.Net.Conn.Write(wire)
			require.NoError(t, err)
			want := []byte{0x20, 2, 0, tc.want}
			if tc.version >= 5 {
				want = []byte{0x20, 3, 0, tc.want, 0}
			}
			raw, err := io.ReadAll(h.client.Net.Conn)
			require.NoError(t, err)
			require.Equal(t, want, raw)
			<-h.finished
			metric := h.engine.metrics.Connects.WithLabelValues(string(tc.result))
			require.Equal(t, float64(1), testutil.ToFloat64(metric))
		})
	}
}

func TestBoundKeepaliveAndCertificateIdentity(t *testing.T) {
	for _, tt := range []struct{ requested, effective uint16 }{
		{0, 1200}, {10, 30}, {60, 60}, {3600, 1200},
	} {
		t.Run(fmt.Sprint(tt.requested), func(t *testing.T) {
			now := time.Now()
			leaf := &x509.Certificate{
				Subject: pkix.Name{CommonName: testID}, Raw: []byte(idgen.NewString()),
				NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
			}
			h := newHarness(t, 5, leaf)
			pk := connectPacket()
			pk.Connect.Password = nil
			pk.Connect.Keepalive = tt.requested
			ack := h.establish(pk)
			require.Equal(t, tt.effective, h.spec.KeepAlive)
			require.Len(t, h.spec.Identity.Fingerprint, 64)
			if tt.requested == tt.effective {
				require.Zero(t, ack.Properties.ServerKeepAlive)
			} else {
				require.Equal(t, tt.effective, ack.Properties.ServerKeepAlive)
			}
			// 让已建立的 TCP 连接现在进入读写超时，不等待实际的心跳周期。
			peer, ok := h.wire.(*peer)
			require.True(t, ok)
			require.Eventually(t, func() bool {
				_ = peer.SetReadDeadline(now)
				return h.closed.Load()
			}, time.Second, time.Millisecond)
			require.Equal(t, byte(0x8d), h.read(packets.Disconnect).ReasonCode)
			<-h.finished
			require.Equal(t, biz.KeepaliveTimeout, h.reason)
			require.True(t, h.withWill)
		})
	}
}

func TestServerInitiatedDisconnect(t *testing.T) {
	for _, tt := range []struct {
		reason biz.Reason
		code   byte
	}{
		{biz.SessionTakenOver, 0x8e},
		{biz.NodeDrain, 0x8b},
		{biz.UplinkFailed, 0x89},
		{biz.TooFrequent, 0x96},
		{biz.Disabled, 0x98},
		{biz.AccessReset, 0x98},
		{biz.Deleted, 0x98},
		{biz.TopoRemoved, 0x98},
		{biz.CertificateRevoked, 0x98},
		{biz.Suspended, 0x98},
		{biz.Kicked, 0x98},
		{biz.ProtocolError, 0x87},
	} {
		for _, version := range []byte{4, 5} {
			t.Run(fmt.Sprintf("%s/v%d", tt.reason, version), func(t *testing.T) {
				h := newHarness(t, version)
				h.establish(connectPacket())
				h.wire.Disconnect(tt.reason)
				if version == 5 {
					require.Equal(t, tt.code, h.read(packets.Disconnect).ReasonCode)
				}
				raw, err := io.ReadAll(h.client.Net.Conn)
				require.NoError(t, err)
				require.Empty(t, raw)
				<-h.finished
				require.Equal(t, tt.reason, h.reason)
			})
		}
	}
}

type rejectCase struct {
	topic                 string
	code                  byte
	problem, legacyReason biz.Reason
}

func TestPublishResponseMatrix(t *testing.T) {
	for _, tt := range []rejectCase{
		{"$SYS/x", 0x87, biz.ACLDenied, biz.ProtocolError},
		{"$sysx", 0x87, biz.ACLDenied, biz.ProtocolError},
		{own + "limited", 0x97, "", biz.TooFrequent},
		{own + strings.Repeat("x", 256), 0x90, biz.TopicTooLong, biz.ProtocolError},
		{own + strings.Repeat("x/", 12), 0x90, biz.TopicTooLong, biz.ProtocolError},
		{own + "user", 0x99, biz.UserPropertyTooLarge, biz.ProtocolError},
		{own + "unavailable", 0x83, "", biz.UplinkFailed},
		{own + "invalid", 0x83, "", biz.UplinkFailed},
		{own + "unsupported", 0, "", ""},
		{own + "accepted", 0, "", ""},
	} {
		for _, version := range []byte{4, 5} {
			if tt.code == 0x99 && version == 4 {
				continue
			}
			for qos := byte(0); qos <= 2; qos++ {
				t.Run(fmt.Sprintf("0x%x/v%d/qos%d", tt.code, version, qos), func(t *testing.T) {
					h := newHarness(t, version)
					h.establish(connectPacket())
					pk := publish(tt.topic, qos, 1)
					if tt.code == 0x99 {
						pk.Properties.User = []packets.UserProperty{{Key: "x", Val: strings.Repeat("z", 4096)}}
					}
					h.send(pk)
					h.expectPublish(tt, version, qos)
					if qos == 2 {
						require.EqualValues(t, 1, h.qos2Finished.Load())
					} else {
						require.Zero(t, h.qos2Finished.Load())
					}
					m := <-h.messages
					require.Equal(t, tt.topic, m.Topic)
					require.Equal(t, tt.problem, m.Problem)
					require.Empty(t, h.messages)
				})
			}
		}
	}
}

func (h *harness) expectPublish(tc rejectCase, version, qos byte) {
	t := h.t
	t.Helper()
	if qos > 0 && version == 4 && tc.code != 0 {
		wire, err := io.ReadAll(h.client.Net.Conn)
		require.NoError(t, err)
		require.Empty(t, wire)
		<-h.finished
		require.Equal(t, tc.legacyReason, h.reason)
		return
	}
	switch qos {
	case 1:
		require.Equal(t, tc.code, h.read(packets.Puback).ReasonCode)
	case 2:
		require.Equal(t, tc.code, h.read(packets.Pubrec).ReasonCode)
		if tc.code == 0 {
			h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pubrel, Qos: 1}, PacketID: 1})
			require.Equal(t, uint16(1), h.read(packets.Pubcomp).PacketID)
		}
	}
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	h.read(packets.Pingresp)
}

func TestTimeoutReason(t *testing.T) {
	for _, tc := range []struct {
		op   string
		want biz.Reason
	}{
		{"read", biz.KeepaliveTimeout}, {"write", biz.ConnectionLost},
	} {
		err := fmt.Errorf("报文处理失败: %w", &net.OpError{Op: tc.op, Net: "tcp", Err: os.ErrDeadlineExceeded})
		reason, will := closeReason(err)
		require.Equal(t, tc.want, reason)
		require.True(t, will)
	}
}

func TestBroadcastUsesReceiveQuota(t *testing.T) {
	h := newHarness(t, 5)
	pk := connectPacket()
	pk.Properties.ReceiveMaximum = 2
	h.establish(pk)
	topic := own + "alarm"
	for i, filter := range []string{own + "#", own + "+", topic} {
		reasons := h.subscribe(10+i, packets.Subscription{Filter: filter, Qos: 1})
		require.Equal(t, []byte{1}, reasons)
	}
	allow := func(byte) biz.Receipt { return biz.Receipt{} }
	broadcast := &biz.Outbound{Topic: topic, QoS: 1, Payload: []byte("all")}
	command := &biz.Outbound{Topic: topic, QoS: 1, MID: idgen.New(), Payload: []byte("set")}
	for _, out := range []*biz.Outbound{broadcast, command} {
		require.Equal(t, biz.Written, h.wire.Deliver(out, allow).Result)
	}
	first := h.read(packets.Publish)
	second := h.read(packets.Publish)
	require.Equal(t, []int{10, 11, 12}, first.Properties.SubscriptionIdentifier)
	require.Equal(t, []int{10, 11, 12}, second.Properties.SubscriptionIdentifier)
	require.Equal(t, broadcast.Payload, first.Payload)
	require.Equal(t, command.Payload, second.Payload)
	require.NotEqual(t, first.PacketID, second.PacketID)
	require.Equal(t, biz.Limited, h.wire.Deliver(broadcast, allow).Result)
	require.Equal(t, biz.Limited, h.wire.Deliver(command, allow).Result)
	h.confirm(first.PacketID, 0)
	require.Empty(t, h.delivered)
	newCommand := *command
	newCommand.MID = idgen.New()
	newCommand.Payload = []byte("other")
	require.Equal(t, biz.Written, h.wire.Deliver(&newCommand, allow).Result)
	third := h.read(packets.Publish)
	require.Equal(t, newCommand.Payload, third.Payload)
	h.confirm(second.PacketID, 0x80)
	require.Empty(t, h.delivered)
	h.confirm(third.PacketID, 0)
	require.Len(t, h.delivered, 1)
	require.Equal(t, newCommand.MID, <-h.delivered)
}

func (h *harness) confirm(id uint16, code byte) {
	h.t.Helper()
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: id, ReasonCode: code})
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	h.read(packets.Pingresp)
}

func TestSlowReaderIsolation(t *testing.T) {
	h := newHarness(t, 5)
	h.establish(connectPacket())
	h.discard.Store(true)
	server, ok := h.wire.(*peer)
	require.True(t, ok)
	socket, ok := server.Conn.(*net.TCPConn)
	require.True(t, ok)
	require.NoError(t, socket.SetWriteBuffer(4096))
	client, ok := h.client.Net.Conn.(*net.TCPConn)
	require.True(t, ok)
	require.NoError(t, client.SetReadBuffer(4096))
	require.Equal(t, []byte{0}, h.subscribe(0, packets.Subscription{Filter: own + "#"}))

	// 设备完全不读下行。填满写队列后持续上报 QoS0，反复刷新正常读写截止时间。
	allow := func(byte) biz.Receipt { return biz.Receipt{} }
	out := &biz.Outbound{Topic: own + "slow", Payload: make([]byte, 128*1024)}
	var blocked bool
	for range 100 {
		got := h.wire.Deliver(out, allow)
		if got.Result == biz.DeliveryError {
			require.Equal(t, "publish_failed", got.Detail)
			blocked = true
			break
		}
		require.Equal(t, biz.Written, got.Result)
	}
	require.True(t, blocked)
	done := make(chan error, 1)
	go func() {
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-t.Context().Done():
				done <- t.Context().Err()
				return
			case <-tick.C:
			}
			if err := h.client.WritePacket(publish(own+"fast", 0, 0)); err != nil {
				done <- err
				return
			}
		}
	}()
	require.Eventually(t, func() bool { return h.processed.Load() > 100 }, time.Second, time.Millisecond)
	begin := time.Now()
	h.wire.Disconnect(biz.Kicked)
	select {
	case <-h.finished:
	case <-time.After(time.Second):
		t.Fatal("连接处理器尚未回收")
	}
	require.Less(t, time.Since(begin), 2*time.Second)
	require.Equal(t, biz.Kicked, h.reason)
	require.Error(t, <-done)
}
