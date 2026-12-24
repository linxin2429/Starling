package mqttspike

import (
	"context"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

// TestDownlinkResults 验证 Deliver 的各类回执：NO_SESSION、NOT_SUBSCRIBED、ERROR（Topic 越权）、EXPIRED、WRITTEN。
func TestDownlinkResults(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	n := e.startNode(t, Config{Node: "a"}, "", nil)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)

	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, n.Deliver(downlink("m0", "pk.none", 1)).GetResult())
	// 服务端发出 CONNACK 之后才把会话标记为已建立，客户端连接成功时不一定已完成。
	require.Eventually(t, func() bool { return n.sessions.latest("pk.dn") != nil }, waitFor, tick)
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED, n.Deliver(downlink("m1", "pk.dn", 1)).GetResult())

	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
	require.NoError(t, err)

	other := downlink("m2", "pk.dn", 1)
	other.Topic = serviceTopic("pk.other")
	ack := n.Deliver(other)
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, ack.GetResult())
	assert.Equal(t, DetailTopicNotAllowed, ack.GetDetail())

	expired := downlink("m3", "pk.dn", 1)
	expired.ExpireTime = timestamppb.New(time.Now().Add(-time.Second))
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_EXPIRED, n.Deliver(expired).GetResult())

	ack = n.Deliver(downlink("m4", "pk.dn", 0))
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult())
	assert.Equal(t, DetailNoPacketIDAssigned, ack.GetDetail(), "QoS0 没有回执")
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 1 }, waitFor, tick)
	assert.Equal(t, "a", ack.GetNode())
	assert.Equal(t, "m4", ack.GetMid())
}

// TestDownlinkReceiptViaNATS 验证 iot.down.{node} 请求-应答与 OnQosComplete 回执：WRITTEN 在设备确认之前返回，
// 「已送达」回执只在设备回 PUBACK 之后产生。
func TestDownlinkReceiptViaNATS(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	var got receipts
	n := e.startNode(t, Config{Node: "a"}, "", got.add)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{manualAck: true})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
	require.NoError(t, err)

	pub := mq.NewPublisher(e.connect(t, e.natsURL), mq.PublisherOptions{Service: "command"})
	resp, err := pub.Request(ctx, mq.Event{
		Subject: mq.DownSubject("a"), Type: typeDownlink,
		Payload: downlink("cmd-1", "pk.dn", 1),
	})
	require.NoError(t, err)
	var ack eventv1.DeliveryAck
	require.NoError(t, resp.Unmarshal(&ack))
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult())

	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 1 }, waitFor, tick)
	assert.Empty(t, got.mids(), "设备确认之前没有回执")
	require.NoError(t, vc.Ack(vc.receivedCopy()[0]))
	require.Eventually(t, func() bool { return len(got.mids()) == 1 }, waitFor, tick)
	assert.Equal(t, []string{"cmd-1"}, got.mids())
	got.mu.Lock()
	rc := got.list[0]
	got.mu.Unlock()
	assert.Equal(t, Receipt{Mid: "cmd-1", ClientID: "pk.dn", Epoch: 1, Node: "a", PacketID: 1}, rc)

	resp, err = pub.Request(ctx, mq.Event{Subject: mq.DownSubject("a"), Type: typeDownlink, Data: []byte{0xff}})
	require.NoError(t, err)
	require.NoError(t, resp.Unmarshal(&ack))
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, ack.GetResult(), "无法解码的下行")
}

// TestPacketIDCollision 复现 mochi v2.7.9 入站 / 出站报文标识符共用 inflight 表的问题，并验证钩子规避：
// 设备未确认下行（报文标识符 2）时发布 QoS1 上行，客户端分配的报文标识符同样是 2。
//   - 不规避：mochi 删除在途下行，入站完成被误当作下行确认（错误回执），设备随后真正的 PUBACK 被忽略，
//     发送配额泄漏；客户端 Receive Maximum 为 1 时之后的下行再也写不出去。
//   - 规避：回执只在设备确认后产生，配额正常归还。
func TestPacketIDCollision(t *testing.T) {
	t.Parallel()
	for _, guard := range []bool{true, false} {
		name := "规避"
		if !guard {
			name = "不规避"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newUnitEnv(t)
			var got receipts
			n := e.startNode(t, Config{Node: "a", DisableCollisionGuard: !guard}, "", got.add)
			vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{manualAck: true, receiveMaximum: 1})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), waitFor)
			defer cancel()
			_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
			require.NoError(t, err)

			// SUBSCRIBE 用掉了客户端的报文标识符 1，先完成一条下行（服务端标识符 1），使下一条下行与上行都用 2。
			require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink("d0", "pk.dn", 1)).GetResult())
			require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 1 }, waitFor, tick)
			require.NoError(t, vc.Ack(vc.receivedCopy()[0]))
			require.Eventually(t, func() bool { return len(got.mids()) == 1 }, waitFor, tick)

			require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink("d1", "pk.dn", 1)).GetResult())
			require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 2 }, waitFor, tick)
			require.Equal(t, uint16(2), vc.receivedCopy()[1].PacketID)
			_, err = vc.Publish(ctx, &paho.Publish{Topic: postTopic("pk.dn"), QoS: 1, Payload: payload("u1", 0)})
			require.NoError(t, err)
			// 客户端收到 PUBACK 时，服务端的碰撞计数与回执回调可能尚未执行完，先等待再断言。
			require.Eventually(t, func() bool { return n.Stats().Collisions == 1 }, waitFor, tick)
			if guard {
				assert.Equal(t, []string{"d0"}, got.mids(), "入站完成不产生回执")
			} else {
				require.Eventually(t, func() bool { return len(got.mids()) == 2 }, waitFor, tick, "错误回执：设备尚未确认 d1")
				assert.Equal(t, []string{"d0", "d1"}, got.mids())
			}

			require.NoError(t, vc.Ack(vc.receivedCopy()[1]))
			if guard {
				require.Eventually(t, func() bool { return len(got.mids()) == 2 }, waitFor, tick)
				ack := n.Deliver(downlink("d2", "pk.dn", 1))
				assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult(), "配额已归还")
				require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 3 }, waitFor, tick)
				return
			}
			ack := n.Deliver(downlink("d2", "pk.dn", 1))
			assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, ack.GetResult())
			assert.Equal(t, DetailSendQuotaExhausted, ack.GetDetail(), "发送配额泄漏后下行停滞")
			assert.Equal(t, int64(1), n.Stats().QuotaStalls, "预检认为有余量，mochi 仍暂存：撤回")
			assert.Zero(t, n.Stats().QuotaRejected)
			assert.Zero(t, sessionClient(t, n, "pk.dn").State.Inflight.Len(), "暂存的下行已从 inflight 删除，之后不会被写出")
		})
	}
}

// TestDownlinkQuotaRecovers 验证设备 Receive Maximum 正常用尽（未泄漏）时的处理：回 RATE_LIMITED 的下行不交给 mochi，
// 设备确认之前的下行后配额恢复，回 RATE_LIMITED 的下行之后也不会被写出（否则命令服务据此重试会让设备执行两次）。
// mochi v2.7.9 若暂存了这条下行，会在设备的下一个 PUBACK 之后经 NextImmediate 写出并从 inflight 删除，
// 设备对它的确认被忽略，配额永久泄漏 1。
func TestDownlinkQuotaRecovers(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	var got receipts
	n := e.startNode(t, Config{Node: "a"}, "", got.add)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{manualAck: true, receiveMaximum: 2})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
	require.NoError(t, err)

	for _, mid := range []string{"d1", "d2"} {
		require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink(mid, "pk.dn", 1)).GetResult())
	}
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 2 }, waitFor, tick)
	ack := n.Deliver(downlink("d3", "pk.dn", 1))
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_RATE_LIMITED, ack.GetResult())
	assert.Equal(t, DetailSendQuotaExhausted, ack.GetDetail())
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink("q0", "pk.dn", 0)).GetResult(),
		"QoS0 不占发送配额")
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 3 }, waitFor, tick)

	// 设备确认 d1：配额恢复 1；若 d3 被暂存，mochi 会在处理这个 PUBACK 之后立即写出它。
	require.NoError(t, vc.Ack(vc.receivedCopy()[0]))
	require.Eventually(t, func() bool { return len(got.mids()) == 1 }, waitFor, tick)
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink("d4", "pk.dn", 1)).GetResult(),
		"配额已恢复")
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 4 }, waitFor, tick)
	for _, p := range vc.receivedCopy()[1:] {
		if p.QoS > 0 {
			require.NoError(t, vc.Ack(p))
		}
	}
	require.Eventually(t, func() bool { return len(got.mids()) == 3 }, waitFor, tick)

	// 再完成一轮下行：此前写出的报文（若有）在这之前都已到达设备（同一 TCP 连接，按写出顺序到达）。
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink("d5", "pk.dn", 1)).GetResult())
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 5 }, waitFor, tick)
	require.NoError(t, vc.Ack(vc.receivedCopy()[4]))
	require.Eventually(t, func() bool { return len(got.mids()) == 4 }, waitFor, tick)

	recv := vc.receivedCopy()
	ids := make([]string, 0, len(recv))
	for _, p := range recv {
		ids = append(ids, requestID(p.Payload))
	}
	assert.Equal(t, []string{"d1", "d2", "q0", "d4", "d5"}, ids, "回 RATE_LIMITED 的 d3 从未写出")
	assert.Equal(t, []string{"d1", "d2", "d4", "d5"}, got.mids(), "每条 QoS1 下行都有回执，配额没有泄漏")
	st := n.Stats()
	assert.Equal(t, int64(1), st.QuotaRejected)
	assert.Zero(t, st.QuotaStalls)
}

// sessionClient 返回本节点上该设备最新会话的 mochi 客户端。
func sessionClient(t *testing.T, n *Node, clientID string) *mqtt.Client {
	t.Helper()
	s := n.sessions.latest(clientID)
	require.NotNil(t, s)
	return s.cl
}
