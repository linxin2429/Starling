package mqttspike

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	pahov3 "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/structpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

// TestTakeoverAcrossNodes 验证跨节点接管：新连接在节点 B 上线后，节点 A 上的旧连接被踢（MQTT 5 收到 0x8E），
// 注册表指向节点 B 的新 epoch，旧连接断开时不会误删新会话。
func TestTakeoverAcrossNodes(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	a := e.startNode(t, Config{Node: "a"}, "", nil)
	b := e.startNode(t, Config{Node: "b"}, "", nil)

	old, err := dialV5(t, a.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	oldV3 := dialV3(t, v3Options(a.Addr(), "pk.dn3"))

	// 两个旧客户端都收到 SUBACK 后，服务端才确定已完成 CONNACK 后的上线复核。
	// 否则旧会话可能先在复核时主动退出，这一轮就不会走到跨节点踢线路径。
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	ack, err := old.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
	require.NoError(t, err)
	require.NotNil(t, ack)
	require.Equal(t, []byte{1}, ack.Reasons)
	filter := subFilter("pk.dn3")
	tok := oldV3.Subscribe(filter, 1, nil)
	require.True(t, tok.WaitTimeout(waitFor))
	require.NoError(t, tok.Error())
	sub, ok := tok.(*pahov3.SubscribeToken)
	require.True(t, ok)
	require.Equal(t, map[string]byte{filter: 1}, sub.Result())

	fresh, err := dialV5(t, b.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	freshV3 := dialV3(t, v3Options(b.Addr(), "pk.dn3"))

	require.Eventually(t, old.closed, waitFor, tick)
	require.Eventually(t, old.gotDisconnect(0x8E), waitFor, tick, "MQTT 5 收到 Session taken over")
	require.Eventually(t, func() bool { return !oldV3.IsConnectionOpen() }, waitFor, tick, "MQTT 3.1.1 被直接断开")
	assert.False(t, fresh.closed())
	assert.True(t, freshV3.IsConnectionOpen())

	for _, id := range []string{"pk.dn", "pk.dn3"} {
		s, ok, err := b.Registry().Get(context.Background(), id)
		require.NoError(t, err)
		require.True(t, ok)
		assert.Equal(t, "b", s.Node)
		assert.Equal(t, int64(2), s.Epoch)
	}
	require.Eventually(t, func() bool { return len(a.Sessions()) == 0 }, waitFor, tick)
	assert.Equal(t, int64(2), b.Stats().KicksSent)
	assert.Equal(t, int64(2), a.Stats().KicksReceived)
	assert.Equal(t, int64(2), a.Stats().Kicked)
}

// TestTakeoverSameNode 验证同节点接管：mochi 内部 ID 已改写为连接级唯一，接管同样由注册表与本地踢线完成。
func TestTakeoverSameNode(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	a := e.startNode(t, Config{Node: "a"}, "", nil)
	old, err := dialV5(t, a.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	fresh, err := dialV5(t, a.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	require.Eventually(t, old.closed, waitFor, tick)
	require.Eventually(t, old.gotDisconnect(0x8E), waitFor, tick)
	assert.False(t, fresh.closed())
	require.Eventually(t, func() bool {
		ss := a.Sessions()
		return len(ss) == 1 && ss[0].Epoch == 2 && ss[0].Established
	}, waitFor, tick)
	assert.Zero(t, a.Stats().KicksSent, "同节点不经 NATS")
}

// TestConcurrentConnectRace 验证并发上线竞态：同一 ClientId 在两个节点上并发连接，最终只保留 epoch 最大的会话。
func TestConcurrentConnectRace(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	nodes := []*Node{e.startNode(t, Config{Node: "a"}, "", nil), e.startNode(t, Config{Node: "b"}, "", nil)}
	for round := range 3 {
		clientID := "pk.race" + string(rune('a'+round))
		clients := raceConnect(t, nodes, clientID, 8)
		assertSingleSurvivor(t, nodes, clientID, clients)
	}
}

// raceConnect 让 n 个 MQTT 5 客户端以同一 ClientId 并发连接到各节点（轮流分配）。
func raceConnect(t *testing.T, nodes []*Node, clientID string, n int) []*v5Client {
	t.Helper()
	start := make(chan struct{})
	var wg sync.WaitGroup
	clients := make([]*v5Client, n)
	for i := range n {
		wg.Go(func() {
			<-start
			vc, err := dialV5(t, nodes[i%len(nodes)].Addr(), clientID, v5Config{})
			if err == nil {
				clients[i] = vc
			}
		})
	}
	close(start)
	wg.Wait()
	return clients
}

// assertSingleSurvivor 断言最终恰好一个连接存活、两个节点上只有一个有效会话，且其 epoch 等于注册表与计数器的最大值。
func assertSingleSurvivor(t *testing.T, nodes []*Node, clientID string, clients []*v5Client) {
	t.Helper()
	alive := func() int {
		c := 0
		for _, vc := range clients {
			if vc != nil && !vc.closed() {
				c++
			}
		}
		return c
	}
	require.Eventually(t, func() bool { return alive() == 1 }, waitFor, tick, "最终只保留一个连接")
	reg := nodes[0].Registry()
	s, ok, err := reg.Get(context.Background(), clientID)
	require.NoError(t, err)
	require.True(t, ok)
	next, err := reg.NextEpoch(context.Background(), clientID)
	require.NoError(t, err)
	assert.Equal(t, next-1, s.Epoch, "存活的是最大的 epoch")
	require.Eventually(t, func() bool {
		var live []LocalSession
		for _, n := range nodes {
			for _, ls := range n.Sessions() {
				if ls.ClientID == clientID && ls.Established && !ls.Superseded {
					live = append(live, ls)
				}
			}
		}
		return len(live) == 1 && live[0].Epoch == s.Epoch
	}, waitFor, tick)
}

// TestKickLostReconciled 验证踢线指令丢失时由对账兜底：旧节点不再接收控制消息，对账后断开旧连接。
func TestKickLostReconciled(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	a := e.startNode(t, Config{Node: "a", ReconcileInterval: -1}, "", nil)
	b := e.startNode(t, Config{Node: "b", KickTimeout: 200 * time.Millisecond}, "", nil)
	old, err := dialV5(t, a.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	// CONNACK 发出后服务端还要复核注册表。等 SUBACK 确认已进入读循环，
	// 避免新连接抢占被上线复核发现，提前关闭原本应由本次显式对账清理的旧连接。
	ctx, cancel := context.WithTimeout(t.Context(), waitFor)
	defer cancel()
	ack, err := old.Subscribe(ctx, subscribe(subFilter("pk.dn"), 1))
	require.NoError(t, err)
	require.NotNil(t, ack)
	require.Equal(t, []byte{1}, ack.Reasons)
	require.NoError(t, a.subs[0].Unsubscribe()) // 模拟踢线指令丢失
	require.NoError(t, a.conn.NATS().Flush())   // 确认服务端已处理取消订阅

	fresh, err := dialV5(t, b.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	assert.Equal(t, int64(1), b.Stats().KicksFailed)
	assert.False(t, old.closed(), "踢线丢失时旧连接仍在")

	require.NoError(t, a.Reconcile(context.Background()))
	require.Eventually(t, old.closed, waitFor, tick)
	require.Eventually(t, old.gotDisconnect(0x8E), waitFor, tick)
	assert.Equal(t, int64(1), a.Stats().Reconciled)
	assert.False(t, fresh.closed())
}

// TestReconcileCleansClosedSession 验证对账清理「连接已关闭但仍登记」的会话（mochi 在 CONNACK 写失败时不回调 OnDisconnect）。
func TestReconcileCleansClosedSession(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	a := e.startNode(t, Config{Node: "a", ReconcileInterval: 20 * time.Millisecond}, "", nil)
	id, _ := ParseIdentity("pk.ghost")
	ctx := context.Background()
	_, err := a.reg.Claim(ctx, Session{ClientID: id.ClientID, Node: "a", Epoch: 7, Conn: "pk.ghost#7"})
	require.NoError(t, err)
	cl := a.srv.NewClient(nil, "tcp-a", "pk.ghost#7", false)
	cl.Stop(nil)
	a.sessions.add(&localSession{id: id, epoch: 7, mochiID: "pk.ghost#7", cl: cl, claimed: true})

	require.Eventually(t, func() bool {
		_, ok, err := a.reg.Get(ctx, id.ClientID)
		return err == nil && !ok && len(a.Sessions()) == 0
	}, waitFor, tick, "周期对账清理本地会话与注册表中的幽灵会话")
	assert.GreaterOrEqual(t, a.Stats().Reconciled, int64(1))
}

// TestConnectRefused 验证 CONNECT 被拒绝的路径：ClientId 不合法（0x85）、注册表已有更大的 epoch（0x88 / 3.1.1 的 0x03）。
func TestConnectRefused(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	a := e.startNode(t, Config{Node: "a"}, "", nil)

	vc, err := dialV5(t, a.Addr(), "bad", v5Config{})
	require.Error(t, err)
	assert.Equal(t, byte(0x85), vc.connack.ReasonCode)

	_, err = a.reg.Claim(context.Background(), Session{ClientID: "pk.dn", Node: "z", Epoch: 100, Conn: "x"})
	require.NoError(t, err)
	vc, err = dialV5(t, a.Addr(), "pk.dn", v5Config{})
	require.Error(t, err)
	assert.Equal(t, byte(0x88), vc.connack.ReasonCode)

	c := pahov3.NewClient(v3Options(a.Addr(), "pk.dn"))
	tok := c.Connect()
	require.True(t, tok.WaitTimeout(waitFor))
	require.Error(t, tok.Error())
	ct, ok := tok.(*pahov3.ConnectToken)
	require.True(t, ok)
	assert.Equal(t, byte(3), ct.ReturnCode(), "3.1.1 服务不可用")
	assert.Equal(t, int64(2), a.Stats().Superseded)
	assert.Empty(t, a.Sessions())
}

// TestControlMessages 验证节点控制消息：非法消息不应答；合法消息返回 no_session / kicked。
func TestControlMessages(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	a := e.startNode(t, Config{Node: "a"}, "", nil)
	conn := e.connect(t, e.natsURL)
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "test"})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := pub.Request(ctx, mq.Event{Subject: mq.NodeControlSubject("a"), Type: typeTakeover, Data: []byte{0xff}})
	require.Error(t, err, "无法解码的消息不应答")
	bad, _ := structpb.NewStruct(map[string]any{"client_id": "pk.dn", "epoch": "x"})
	ctx2, cancel2 := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel2()
	_, err = pub.Request(ctx2, mq.Event{Subject: mq.NodeControlSubject("a"), Type: typeTakeover, Payload: bad})
	require.Error(t, err, "epoch 非法时不应答")

	res, err := a.kickRemote(context.Background(), "a", "pk.none", 5)
	require.NoError(t, err)
	assert.Equal(t, KickResultNoSession, res)
	vc, err := dialV5(t, a.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	res, err = a.kickRemote(context.Background(), "a", "pk.dn", 99)
	require.NoError(t, err)
	assert.Equal(t, KickResultKicked, res)
	require.Eventually(t, vc.closed, waitFor, tick)
	assert.Equal(t, int64(4), a.Stats().KicksReceived)
}

// TestNodeLifecycle 验证启动失败与重复关闭。
func TestNodeLifecycle(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	n, err := NewNode(Config{Node: "a", Addr: "256.0.0.1:1"}, Deps{Conn: e.connect(t, e.natsURL), Redis: e.rdb, Logger: e.quiet})
	require.NoError(t, err)
	err = n.Start(context.Background())
	require.Error(t, err)
	assert.True(t, strings.Contains(err.Error(), "监听"))

	ok := e.startNode(t, Config{Node: "b"}, "", nil)
	assert.Equal(t, "b", ok.ID())
	require.NoError(t, ok.Close(context.Background()))
	require.NoError(t, ok.Close(context.Background()), "重复关闭")
}

// TestSupersededConnectionIsolated 验证接管窗口内（已标记为被取代、尚未断开）的旧连接被隔离：
// 它的上行既不提交也不确认，按主题扇出的下行不再转发给它，新订阅被拒绝。
// 白盒用例：直接置位 superseded，模拟踢线指令已到达、连接尚未关闭的瞬间。
func TestSupersededConnectionIsolated(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	n := e.startNode(t, Config{Node: "a"}, "", nil)
	vc, err := dialV5(t, n.Addr(), "pk.old", v5Config{})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	_, err = vc.Subscribe(ctx, subscribe(subFilter("pk.old"), 1))
	require.NoError(t, err)
	s := n.sessions.latest("pk.old")
	require.NotNil(t, s)
	s.mu.Lock()
	s.superseded = true
	s.mu.Unlock()

	// 下行扇出：mochi 对订阅者做读 ACL 检查，被取代的连接不会收到（QoS1 报文不会进入它的 inflight）。
	require.NoError(t, n.srv.Publish(serviceTopic("pk.old"), payload("down", 0), false, 1))
	assert.Zero(t, s.cl.State.Inflight.Len(), "被取代的连接没有收到下行")
	assert.Equal(t, eventv1.DeliveryResult_DELIVERY_RESULT_NO_SESSION, n.Deliver(downlink("m1", "pk.old", 1)).GetResult())

	// 上行：不提交、不确认。
	pubCtx, pubCancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := vc.Publish(pubCtx, &paho.Publish{Topic: postTopic("pk.old"), QoS: 1, Payload: payload("u1", 0)})
		done <- err
	}()
	require.Eventually(t, func() bool { return n.Stats().StalePublishes == 1 }, waitFor, tick)
	pubCancel()
	require.ErrorIs(t, <-done, context.Canceled, "没有 PUBACK")
	assert.Zero(t, e.uplinkCount(t), "旧 epoch 的上行没有进入 UPLINK")
	assert.Zero(t, n.Stats().Committed)

	// 新订阅被拒绝（SUBACK 0x87）。
	sa, err := vc.Subscribe(ctx, subscribe(subFilter("pk.old"), 1))
	require.Error(t, err)
	require.NotNil(t, sa)
	assert.Equal(t, []byte{0x87}, sa.Reasons)
	assert.Empty(t, vc.receivedCopy())
}
