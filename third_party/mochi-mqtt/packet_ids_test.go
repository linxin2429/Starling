// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"net"
	"testing"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

// recordingConn 在内存中保留服务端写出的字节，无须依赖两个协程的调度次序。
type recordingConn struct {
	net.Conn
	sent bytes.Buffer
}

func (c *recordingConn) Write(p []byte) (int, error) { return c.sent.Write(p) }

type directionHook struct {
	HookBase
	completed []packets.Packet
}

func (h *directionHook) Provides(code byte) bool { return code == OnQosComplete }

func (h *directionHook) OnQosComplete(_ *Client, pk packets.Packet) {
	h.completed = append(h.completed, pk)
}

func TestBidirectionalPacketIDs(t *testing.T) {
	for _, finishInboundFirst := range []bool{true, false} {
		name := "先确认下行"
		if finishInboundFirst {
			name = "先完成上行"
		}
		t.Run(name, func(t *testing.T) {
			s := newServer()
			r, w := net.Pipe()
			defer r.Close()
			defer w.Close()
			sink := &recordingConn{Conn: w}
			cl := s.NewClient(sink, "test", "test", false)
			h := new(directionHook)
			require.NoError(t, s.AddHook(h, nil))
			cl.State.Inflight.ResetReceiveQuota(1)
			cl.State.Inflight.ResetSendQuota(1)
			in := *packets.TPacketData[packets.Publish].Get(packets.TPublishQos2).Packet
			require.NoError(t, s.processPacket(cl, in))
			require.Equal(t, packets.TPacketData[packets.Pubrec].Get(packets.TPubrec).RawBytes, sink.sent.Bytes())
			require.Equal(t, 1, cl.State.Inbound.Len())
			stored, ok := cl.State.Inbound.Get(in.PacketID)
			require.True(t, ok)
			require.Zero(t, stored.Expiry)
			require.Empty(t, cl.ClearExpiredInflights(stored.Created+60, 0))
			// 让下一条出站消息与正在等 PUBREL 的入站消息同号。
			cl.State.packetID = uint32(in.PacketID - 1)
			out, err := s.publishToClient(cl, packets.Subscription{Qos: 1}, in)
			require.NoError(t, err)
			require.Equal(t, in.PacketID, out.PacketID)
			require.Equal(t, out.PacketID, (<-cl.State.outbound).PacketID)
			require.Equal(t, 1, cl.State.Inflight.Len())
			require.Zero(t, cl.State.Inflight.sendQuota)
			require.Zero(t, cl.State.Inflight.receiveQuota)
			for i, inbound := range []bool{finishInboundFirst, !finishInboundFirst} {
				if inbound {
					sink.sent.Reset()
					require.NoError(t, s.processPacket(cl, *packets.TPacketData[packets.Pubrel].Get(packets.TPubrel).Packet))
					require.Equal(t, packets.TPacketData[packets.Pubcomp].Get(packets.TPubcomp).RawBytes, sink.sent.Bytes())
					require.Zero(t, cl.State.Inbound.Len())
					require.Equal(t, int32(1), cl.State.Inflight.receiveQuota)
					require.Equal(t, 1-i, cl.State.Inflight.Len())
					require.Equal(t, int32(i), cl.State.Inflight.sendQuota)
				} else {
					ack := *packets.TPacketData[packets.Puback].Get(packets.TPuback).Packet
					require.NoError(t, s.processPacket(cl, ack))
					require.NoError(t, s.processPacket(cl, ack)) // 重复确认不改变入站流程
					require.Zero(t, cl.State.Inflight.Len())
					require.Equal(t, int32(1), cl.State.Inflight.sendQuota)
					require.Equal(t, 1-i, cl.State.Inbound.Len())
					require.Equal(t, int32(i), cl.State.Inflight.receiveQuota)
				}
				require.Len(t, h.completed, i+1)
				require.Equal(t, inbound, h.completed[i].InboundPublish)
				require.Equal(t, int64(1-i), s.Info.Inflight)
			}
		})
	}
}

func TestInboundAckExpiry(t *testing.T) {
	s := newServer()
	s.Options.Capabilities.MaximumMessageExpiryInterval = 90
	ack := s.buildAck(1, packets.Pubrec, 0, packets.Properties{}, packets.CodeSuccess)
	require.True(t, ack.InboundPublish)
	require.Equal(t, ack.Created+90, ack.Expiry)
}
