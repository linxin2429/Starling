package mqttspike

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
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

	missing := downlink("", "pk.dn", 1)
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, n.Deliver(missing).GetResult())
	invalid := downlink("bad", "pk.dn", -1)
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, n.Deliver(invalid).GetResult())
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

// TestPacketIDCollision 验证客户端发起的 QoS1、QoS2 上行与在途下行同号时，只有设备确认才产生回执。
// 下行窗口只有 1，若错误地移除在途记录或未归还配额，下一条投递必然失败。
func TestPacketIDCollision(t *testing.T) {
	t.Parallel()
	for _, qos := range []byte{1, 2} {
		t.Run("上行QoS"+strconv.Itoa(int(qos)), func(t *testing.T) {
			t.Parallel()
			e := newUnitEnv(t)
			var got receipts
			n := e.startNode(t, Config{Node: "a"}, "", got.add)
			vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{manualAck: true, receiveMaximum: 1})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(t.Context(), waitFor)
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
			_, err = vc.Publish(ctx, &paho.Publish{Topic: postTopic("pk.dn"), QoS: qos, Payload: payload("u1", 0)})
			require.NoError(t, err)
			require.Equal(t, int64(1), n.Stats().Collisions)
			cl := sessionClient(t, n, "pk.dn")
			require.Equal(t, 1, cl.State.Inflight.Len())
			assert.Equal(t, []string{"d0"}, got.mids(), "上行完成不产生下行回执")

			require.NoError(t, vc.Ack(vc.receivedCopy()[1]))
			require.Eventually(t, func() bool { return len(got.mids()) == 2 }, waitFor, tick)
			assert.Equal(t, []string{"d0", "d1"}, got.mids())
			ack := n.Deliver(downlink("d2", "pk.dn", 1))
			assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult(), "配额已归还")
			require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 3 }, waitFor, tick)
			require.NoError(t, vc.Ack(vc.receivedCopy()[2]))
			require.Eventually(t, func() bool { return len(got.mids()) == 3 }, waitFor, tick)
			assert.Equal(t, []string{"d0", "d1", "d2"}, got.mids())
			assert.Zero(t, n.Stats().QuotaStalls)
			assert.Zero(t, cl.State.Inbound.Len())
			assert.Zero(t, cl.State.Inflight.Len())
		})
	}
}

// TestDownlinkQuotaRecovers 验证设备 Receive Maximum 正常用尽（未泄漏）时的处理：回 RATE_LIMITED 的下行不交给 mochi，
// 设备确认之前的下行后配额恢复，回 RATE_LIMITED 的下行之后也不会被写出（否则命令服务据此重试会让设备执行两次）。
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

// TestDownlinkPendingAcknowledged 验证窗口打开后第一次写出的暂存报文会一直留在在途表里，直到设备确认。
func TestDownlinkPendingAcknowledged(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	var got receipts
	n := e.startNode(t, Config{Node: "a"}, "", got.add)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{manualAck: true, receiveMaximum: 1})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
	require.NoError(t, err)
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink("d1", "pk.dn", 1)).GetResult())
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 1 }, waitFor, tick)

	// 绕过业务层的配额预检，直接走引擎的暂存分支。这条消息没有关联平台命令。
	msg := downlink("staged", "pk.dn", 1)
	require.NoError(t, n.srv.Publish(msg.GetTopic(), msg.GetPayload(), false, 1))
	cl := sessionClient(t, n, "pk.dn")
	pk, pending := cl.State.Inflight.NextImmediate()
	require.True(t, pending)
	require.NoError(t, vc.Ack(vc.receivedCopy()[0]))
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 2 }, waitFor, tick)
	pub := vc.receivedCopy()[1]
	require.Equal(t, pk.PacketID, pub.PacketID)
	require.False(t, pub.Duplicate())
	inflight, ok := cl.State.Inflight.Get(pk.PacketID)
	require.True(t, ok)
	require.Zero(t, inflight.Expiry)
	require.NoError(t, vc.Ack(pub))
	require.Eventually(t, func() bool { return cl.State.Inflight.Len() == 0 }, waitFor, tick)

	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, n.Deliver(downlink("d3", "pk.dn", 1)).GetResult())
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 3 }, waitFor, tick)
	require.NoError(t, vc.Ack(vc.receivedCopy()[2]))
	require.Eventually(t, func() bool { return len(got.mids()) == 2 }, waitFor, tick)
	assert.Equal(t, []string{"d1", "d3"}, got.mids())
}

// TestDownlinkConcurrentSessions 让两台设备各自使用报文标识符 1，倒序确认仍只回执给正确会话。
func TestDownlinkConcurrentSessions(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	var got receipts
	n := e.startNode(t, Config{Node: "a"}, "", got.add)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	ids := []string{"pk.first", "pk.second"}
	clients := make([]*v5Client, len(ids))
	for i, id := range ids {
		vc, err := dialV5(t, n.Addr(), id, v5Config{manualAck: true, receiveMaximum: 1})
		require.NoError(t, err)
		_, err = vc.Subscribe(ctx, subscribe(subFilter(id), 1))
		require.NoError(t, err)
		clients[i] = vc
	}
	var wg sync.WaitGroup
	acks := make([]*eventv1.DeliveryAck, len(ids))
	for i, id := range ids {
		wg.Go(func() {
			acks[i] = n.Deliver(downlink("cmd-"+id, id, 1))
		})
	}
	wg.Wait()
	for i, vc := range clients {
		require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, acks[i].GetResult())
		require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 1 }, waitFor, tick)
		require.Equal(t, "cmd-"+ids[i], requestID(vc.receivedCopy()[0].Payload))
		require.Equal(t, uint16(1), vc.receivedCopy()[0].PacketID)
	}
	require.Empty(t, got.mids())
	for _, i := range []int{1, 0} {
		require.NoError(t, clients[i].Ack(clients[i].receivedCopy()[0]))
		require.Eventually(t, func() bool { return len(got.mids()) == 2-i }, waitFor, tick)
		got.mu.Lock()
		rc := got.list[1-i]
		got.mu.Unlock()
		assert.Equal(t, Receipt{Mid: "cmd-" + ids[i], ClientID: ids[i], Epoch: 1, Node: "a", PacketID: 1}, rc)
	}
}

// TestDirectQuotaExhausted 模拟其他发布路径占用配额，预检通过但引擎拒绝的下行不能稍后写出。
func TestDirectQuotaExhausted(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	var got receipts
	n := e.startNode(t, Config{Node: "a"}, "", got.add)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{manualAck: true, receiveMaximum: 1})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
	require.NoError(t, err)
	cl := sessionClient(t, n, "pk.dn")
	cl.State.Inflight.DecreaseSendQuota()
	ack := n.Deliver(downlink("rejected", "pk.dn", 1))
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, ack.GetResult())
	require.Equal(t, DetailSendQuotaExhausted, ack.GetDetail())
	assert.Equal(t, int64(1), n.Stats().QuotaStalls)
	assert.Zero(t, cl.State.Inflight.Len())
	require.Empty(t, got.mids())
	cl.State.Inflight.IncreaseSendQuota()
	ack = n.Deliver(downlink("accepted", "pk.dn", 1))
	require.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, ack.GetResult())
	require.Eventually(t, func() bool { return len(vc.receivedCopy()) == 1 }, waitFor, tick)
	pub := vc.receivedCopy()[0]
	assert.Equal(t, "accepted", requestID(pub.Payload))
	require.NoError(t, vc.Ack(pub))
	require.Eventually(t, func() bool { return len(got.mids()) == 1 }, waitFor, tick)
	assert.Equal(t, []string{"accepted"}, got.mids())
}

// TestDirectResult 验证断开和写队列满的不同结果，并忽略会话离开后的钩子。
func TestDirectResult(t *testing.T) {
	t.Parallel()
	n := newUnitEnv(t).startNode(t, Config{Node: "a"}, "", nil)
	s := new(localSession)
	result, detail := n.publishTo(s, downlink("stale", "pk.dn", 1))
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, result)
	assert.Empty(t, detail)
	for _, err := range []error{packets.CodeDisconnect, packets.ErrNotAuthorized} {
		result, detail = n.directResult(s, 0, err)
		assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, result)
		assert.Empty(t, detail)
	}
	result, detail = n.directResult(s, 0, packets.ErrPendingClientWritesExceeded)
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, result)
	assert.Equal(t, DetailPublishFailed, detail)
	gone := &mqtt.Client{ID: "pk.dn#1"}
	n.qosPublished(gone, packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Publish}, PacketID: 1, SourceID: "stale"})
	n.qosCompleted(gone, packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: 1})
	assert.Zero(t, n.Stats().Receipts)
}
