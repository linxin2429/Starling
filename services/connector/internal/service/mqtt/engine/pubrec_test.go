package engine

import (
	"sync"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

// pubrecGate 在真实读循环写第一个 PUBREC 前停住，记录写成功时业务层已收到的完成次数。
type pubrecGate struct {
	mqtt.HookBase
	h             *harness
	once          sync.Once
	ready, resume chan struct{}
	sent          chan uint64
}

// ID 返回测试钩子的名称。
func (*pubrecGate) ID() string { return "test-pubrec" }

// Provides 仅观察编码和写成功这两个时机。
func (*pubrecGate) Provides(b byte) bool { return b == mqtt.OnPacketEncode || b == mqtt.OnPacketSent }

// OnPacketEncode 等待测试决定对端继续读取还是断开。
func (g *pubrecGate) OnPacketEncode(_ *mqtt.Client, pk packets.Packet) packets.Packet {
	if pk.FixedHeader.Type == packets.Pubrec {
		g.once.Do(func() {
			close(g.ready)
			<-g.resume
		})
	}
	return pk
}

// OnPacketSent 在网络写成功之后、当前 PUBLISH 处理返回之前取样。
func (g *pubrecGate) OnPacketSent(_ *mqtt.Client, pk packets.Packet, _ []byte) {
	if pk.FixedHeader.Type == packets.Pubrec {
		g.sent <- g.h.qos2Finished.Load()
	}
}

func TestQoS2ProcessingAfterPUBREC(t *testing.T) {
	for _, tc := range []struct {
		name      string
		topic     string
		code      byte
		failWrite bool
	}{
		{"accepted", own + "accepted", 0, false},
		{"negative", own + "unavailable", 0x83, false},
		{"acl", "/other", 0x87, false},
		{"accepted_write_failure", own + "accepted", 0, true},
		{"negative_write_failure", own + "unavailable", 0x83, true},
		{"acl_write_failure", "/other", 0x87, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := harnessWithTransport(t, 5, true)
			g := &pubrecGate{h: h, ready: make(chan struct{}), resume: make(chan struct{}), sent: make(chan uint64, 2)}
			resume := sync.OnceFunc(func() { close(g.resume) })
			t.Cleanup(resume)
			require.NoError(t, h.engine.broker.AddHook(g, nil))
			h.establish(connectPacket())
			pk := publish(tc.topic, 2, 1)
			h.send(pk)
			select {
			case <-g.ready:
			case <-h.finished:
				t.Fatal("PUBREC 编码前连接已关闭")
			case <-time.After(2 * time.Second):
				t.Fatal("未进入 PUBREC 编码")
			}
			require.Zero(t, h.qos2Finished.Load())
			if tc.failWrite {
				h.client.Stop(nil)
				resume()
				select {
				case <-h.finished:
				case <-time.After(2 * time.Second):
					t.Fatal("PUBREC 写失败后连接未退出")
				}
				require.Empty(t, g.sent)
			} else {
				resume()
				ack := h.read(packets.Pubrec)
				require.Equal(t, pk.PacketID, ack.PacketID)
				require.Equal(t, tc.code, ack.ReasonCode)
				// 在同一读循环中处理下一条报文，证明无需等待 PUBREL。
				h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
				h.read(packets.Pingresp)
				require.Len(t, g.sent, 1)
				require.Zero(t, <-g.sent)
			}
			require.EqualValues(t, 1, h.qos2Finished.Load())
			if !tc.failWrite && tc.code == 0 {
				// 同一标识符仍在等待 PUBREL。引擎自行回复重复包，不得再结束前次业务读取。
				pk.FixedHeader.Dup = true
				h.send(pk)
				require.Equal(t, byte(0x91), h.read(packets.Pubrec).ReasonCode)
				h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
				h.read(packets.Pingresp)
				require.EqualValues(t, 1, h.processed.Load())
				require.EqualValues(t, 1, h.qos2Finished.Load())
			}
		})
	}
}

// 已取代的连接即使有提交成功的结果也不能再发送肯定确认，但要释放本次读取。
func TestQoS2SuppressedAfterTakeover(t *testing.T) {
	h := newHarness(t, 5)
	h.establish(connectPacket())
	h.closed.Store(true)
	h.send(publish(own+"accepted", 2, 1))
	h.send(packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Pingreq}})
	h.read(packets.Pingresp)
	require.EqualValues(t, 1, h.processed.Load())
	require.EqualValues(t, 1, h.qos2Finished.Load())
}
