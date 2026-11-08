//go:build spike

package mqttspike

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/eclipse/paho.golang/paho/session/state"
	pahov3 "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
)

// 故障注入用例的规模与节奏。
const (
	outageDevices  = 4   // 每种协议版本的设备数
	outageMessages = 150 // 每台设备的报文数
	deviceDeadline = 3 * time.Minute

	quickRecoveryRounds = 5 // 「丢回包后快速恢复」阶段的最多轮数
)

// deviceStats 是模拟设备的统计。
type deviceStats struct {
	resends    atomic.Int64 // 应用层重发次数（收到 0x83、连接被断开或确认超时后以相同 id 与内容重发）
	reconnects atomic.Int64
}

// TestSpikeOutageZeroLoss 验证 JetStream 不可用期间的零丢失与幂等（协议规范 4.8、4.9 节）：
// 设备持续以 QoS1 上报，期间依次注入「丢回包后快速恢复」「黑洞」（请求超时）与「丢回包」（已持久化但 PubAck 丢失），
// 然后恢复。节点按 nack 策略处理失败（MQTT 5 回 0x83，3.1.1 断开），设备在应用层以相同 id 与内容重发。
// 断言：
//   - 零丢失：每台设备的全部报文都在 UPLINK 中；
//   - 节点自身的重试由 JetStream 按 Nats-Msg-Id 去重：「丢回包后快速恢复」阶段至少一次重试收到 PubAck.Duplicate；
//   - content 模式下设备重发同样被 JetStream 去重：UPLINK 条数 == 逻辑报文数（没有任何重复）；
//   - mid 模式下 UPLINK 中的重复只来自设备重发（重复数 ≤ 设备重发次数），需要 processor 按（设备、id）去重。
//
// 按（设备、id、报文摘要）去重后每条恰好一次只说明重发内容逐字节相同，不是幂等的证据，幂等以上面三条为准。
func TestSpikeOutageZeroLoss(t *testing.T) {
	lines := []string{
		"| Nats-Msg-Id | 上行报文 | UPLINK 条数 | 去重后 | 重复（需 processor 去重） | 节点重试 | PubAck 重复 | 0x83 | 3.1.1 断开 | 设备重发 |",
		"|---|---|---|---|---|---|---|---|---|---|",
	}
	for _, mode := range []MsgIDMode{MsgIDMid, MsgIDContent} {
		t.Run(string(mode), func(t *testing.T) {
			e := newSpikeEnv(t)
			proxy := newProxy(t, e.natsURL)
			n := e.startNode(t, Config{
				Node: "a", MsgID: mode, CommitTimeout: 1500 * time.Millisecond,
				AttemptTimeout: 300 * time.Millisecond, RetryBackoff: 50 * time.Millisecond,
			}, proxy.url(), nil)
			var ds deviceStats
			g, ctx := errgroup.WithContext(context.Background())
			ctx, cancel := context.WithTimeout(ctx, deviceDeadline)
			defer cancel()
			for i := range outageDevices {
				g.Go(func() error { return runV5Device(ctx, n.Addr(), fmt.Sprintf("pk.v5-%d", i), &ds) })
				g.Go(func() error { return runV3Device(ctx, n.Addr(), fmt.Sprintf("pk.v3-%d", i), &ds) })
			}
			injectOutage(t, e, n, proxy)
			require.NoError(t, g.Wait())

			list := e.uplinks(t)
			logical, raw := dedupe(list)
			total := 0
			for dev, ids := range logical {
				assert.Len(t, ids, outageMessages, "设备 %s 零丢失", dev)
				for id, c := range ids {
					assert.Equal(t, 1, c, "设备 %s 报文 %s 去重后恰好一次", dev, id)
				}
				total += len(ids)
			}
			assert.Len(t, logical, 2*outageDevices)
			st := n.Stats()
			assert.Positive(t, st.Duplicates, "节点重试被 JetStream 按 Nats-Msg-Id 去重")
			if mode == MsgIDContent {
				assert.Equal(t, total, raw, "content 模式：设备重发也被 JetStream 去重，UPLINK 没有重复")
			} else {
				assert.LessOrEqual(t, int64(raw-total), ds.resends.Load(), "mid 模式：重复只来自设备重发")
			}
			lines = append(lines, fmt.Sprintf("| %s | %d | %d | %d | %d | %d | %d | %d | %d | %d |",
				mode, 2*outageDevices*outageMessages, raw, total, raw-total, st.CommitRetries, st.Duplicates,
				st.Nacked, st.Disconnected, ds.resends.Load()))
		})
	}
	spikeReport.section(t, "JetStream 故障注入：零丢失与幂等", lines)
}

// injectOutage 依次注入故障，每个阶段以节点计数器的变化为推进条件（不使用 sleep）。
func injectOutage(t *testing.T, e *env, n *Node, proxy *testProxy) {
	t.Helper()
	total := uint64(2 * outageDevices * outageMessages)
	require.Eventually(t, func() bool { return e.uplinkCount(t) >= total/5 }, time.Minute, tick, "正常阶段")

	// 丢回包后快速恢复：某次尝试已持久化但 PubAck 丢失、节点进入重试退避时立即恢复，
	// 重试在提交超时之内到达 JetStream，按 Nats-Msg-Id 去重（PubAck.Duplicate），设备只收到一次 PUBACK。
	// 恢复时机取决于调度，最多尝试 quickRecoveryRounds 轮；用例最后断言 Duplicates > 0。
	for round := 0; round < quickRecoveryRounds && n.Stats().Duplicates == 0; round++ {
		proxy.SetMode(FaultDropResponses)
		base := n.Stats().CommitRetries
		require.Eventually(t, func() bool { return n.Stats().CommitRetries > base }, time.Minute, time.Millisecond,
			"丢回包：节点开始重试")
		proxy.SetMode(FaultPass)
		dups := n.Stats().Duplicates
		committed := n.Stats().Committed
		require.Eventually(t, func() bool {
			return n.Stats().Duplicates > dups || n.Stats().Committed >= committed+2*outageDevices
		}, time.Minute, tick, "恢复后节点重试完成")
	}

	proxy.SetMode(FaultBlackhole)
	base := n.Stats().CommitFailures
	require.Eventually(t, func() bool { return n.Stats().CommitFailures >= base+2*outageDevices }, time.Minute, tick,
		"黑洞阶段：提交失败")

	proxy.SetMode(FaultDropResponses)
	before := e.uplinkCount(t)
	base = n.Stats().CommitFailures
	require.Eventually(t, func() bool {
		return n.Stats().CommitFailures >= base+2*outageDevices && e.uplinkCount(t) > before
	}, time.Minute, tick, "丢回包阶段：消息已持久化但确认丢失")

	proxy.SetMode(FaultPass)
}

// runV5Device 模拟 MQTT 5 设备（设备 SDK 行为，协议规范 4.8 节）：逐条 QoS1 上报，收到否定确认或连接断开后
// 以相同 id 与内容重发；连接断开时重新连接。真实 SDK 在重发前按 11.8 节退避，这里由节点的提交超时自然限速。
func runV5Device(ctx context.Context, addr, clientID string, ds *deviceStats) error {
	var vc *v5Client
	for i := 0; i < outageMessages; {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%s 在报文 %d 处超时: %w", clientID, i, err)
		}
		if vc == nil || vc.closed() {
			c, err := connectV5(ctx, addr, clientID, v5Config{})
			if err != nil {
				continue
			}
			vc = c
			ds.reconnects.Add(1)
		}
		pctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		resp, err := vc.Publish(pctx, &paho.Publish{
			Topic: postTopic(clientID), QoS: 1,
			Payload: payload(strconv.Itoa(i), 256),
		})
		cancel()
		if err == nil && resp != nil && resp.ReasonCode < 0x80 {
			i++
			continue
		}
		ds.resends.Add(1)
	}
	if vc != nil {
		_ = vc.Disconnect(&paho.Disconnect{})
	}
	return nil
}

// runV3Device 模拟 MQTT 3.1.1 设备：平台无法提交时断开连接，设备重连后以相同 id 与内容重发未确认的报文。
func runV3Device(ctx context.Context, addr, clientID string, ds *deviceStats) error {
	var c pahov3.Client
	for i := 0; i < outageMessages; {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("%s 在报文 %d 处超时: %w", clientID, i, err)
		}
		if c == nil || !c.IsConnectionOpen() {
			c = pahov3.NewClient(v3Options(addr, clientID))
			if tok := c.Connect(); !tok.WaitTimeout(30*time.Second) || tok.Error() != nil {
				continue
			}
			ds.reconnects.Add(1)
		}
		tok := c.Publish(postTopic(clientID), 1, false, payload(strconv.Itoa(i), 256))
		if tok.WaitTimeout(30*time.Second) && tok.Error() == nil {
			i++
			continue
		}
		ds.resends.Add(1)
	}
	if c != nil {
		c.Disconnect(0)
	}
	return nil
}

// TestSpikeWithholdPUBACK 验证「不回 PUBACK、等设备重发」这一假设在平台的会话语义（不跨连接保持会话）下不成立：
//   - MQTT 5（paho.golang）：同一连接上不会重发。设备即使请求保持会话（Clean Start=0、Session Expiry>0）并在重连时
//     复用同一份客户端会话状态（autopaho 的做法），平台也总是回 Session Present=0，paho 据此清空会话状态
//     （MQTT 5.0 3.2.2.1.1 节），在途报文不会重发，只能靠应用层重发；
//   - MQTT 3.1.1（paho.mqtt.golang，cleanSession=1）：同一连接上不会重发，连接保持（心跳正常）时报文一直卡在
//     在途窗口；只有连接断开且开启自动重连时，paho 才在重连后重发在途报文（非规范行为：cleanSession=1 时规范要求丢弃）。
//
// 两种客户端的网络闪断都由服务端断开连接模拟（客户端没有发送 DISCONNECT）。
func TestSpikeWithholdPUBACK(t *testing.T) {
	e := newSpikeEnv(t)
	proxy := newProxy(t, e.natsURL)
	n := e.startNode(t, Config{
		Node: "a", Failure: FailWithhold, CommitTimeout: 500 * time.Millisecond,
		AttemptTimeout: 200 * time.Millisecond, RetryBackoff: 50 * time.Millisecond,
	}, proxy.url(), nil)

	v5Session := state.NewInMemory()
	t.Cleanup(func() { _ = v5Session.Close() })
	vc, err := dialV5(t, n.Addr(), "pk.v5", v5Config{session: v5Session})
	require.NoError(t, err)
	opts := v3Options(n.Addr(), "pk.v3").SetAutoReconnect(true).SetMaxReconnectInterval(100 * time.Millisecond)
	c3 := dialV3(t, opts)

	proxy.SetMode(FaultBlackhole)
	v5Done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := vc.Publish(ctx, &paho.Publish{Topic: postTopic("pk.v5"), QoS: 1, Payload: payload("w5", 0)})
		v5Done <- err
	}()
	tok := c3.Publish(postTopic("pk.v3"), 1, false, payload("w3", 0))
	require.Eventually(t, func() bool { return n.Stats().Withheld == 2 }, waitFor, tick)
	proxy.SetMode(FaultPass)

	// MQTT 5：等待超时，没有 PUBACK；同一连接上没有重发（节点只收到一次）。超时后报文仍留在客户端会话状态中。
	require.ErrorIs(t, <-v5Done, context.DeadlineExceeded)
	assert.False(t, vc.closed(), "连接保持")
	// MQTT 3.1.1：恢复后 token 仍未完成（没有重发），连接保持。
	assert.False(t, tok.WaitTimeout(time.Second), "没有 PUBACK，也没有重发")
	assert.True(t, c3.IsConnectionOpen())
	assert.Equal(t, uint64(0), e.uplinkCount(t), "两条报文都没有进入 UPLINK")

	// 模拟网络闪断：节点断开 3.1.1 连接，paho 自动重连后重发在途报文（DUP=1），这次提交成功。
	s3 := n.sessions.latest("pk.v3")
	require.NotNil(t, s3)
	s3.cl.Stop(errors.New("网络闪断"))
	require.True(t, tok.WaitTimeout(waitFor), "重连后重发并收到 PUBACK")
	require.NoError(t, tok.Error())
	require.Eventually(t, func() bool { return e.uplinkCount(t) == 1 }, waitFor, tick)

	// MQTT 5：同样由节点断开连接，然后复用同一份会话状态、以 Clean Start=0 重连。平台回 Session Present=0，
	// paho 在处理 CONNACK 时清空会话状态，不重发 w5（重发若发生，会在 Connect 返回之前写出）。
	s5 := n.sessions.latest("pk.v5")
	require.NotNil(t, s5)
	s5.cl.Stop(errors.New("网络闪断"))
	require.Eventually(t, vc.closed, waitFor, tick)
	vc2, err := dialV5(t, n.Addr(), "pk.v5", v5Config{session: v5Session})
	require.NoError(t, err)
	assert.False(t, vc2.connack.SessionPresent)
	// 同一连接上的下一条 QoS1 报文收到 PUBACK 时，节点已按顺序处理完它之前的全部报文。
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	_, err = vc2.Publish(ctx, &paho.Publish{Topic: postTopic("pk.v5"), QoS: 1, Payload: payload("after", 0)})
	require.NoError(t, err)
	list := e.uplinks(t)
	ids := make([]string, 0, len(list))
	for _, u := range list {
		ids = append(ids, u.requestID)
	}
	assert.ElementsMatch(t, []string{"w3", "after"}, ids, "MQTT 5 的 w5 没有被重发")

	spikeReport.section(t, "不回 PUBACK（withhold）时的设备行为", []string{
		"| 客户端 | 同一连接上重发 | 连接保持时 | 服务端断开后重连 |",
		"|---|---|---|---|",
		"| paho.golang v0.23.0（MQTT 5，Clean Start=0 + 复用会话状态） | 否 | 发布一直等待，在途窗口被占用 | " +
			"平台回 Session Present=0，paho 清空会话状态，不重发：报文丢失（除非应用层重发） |",
		"| paho.mqtt.golang v1.5.1（3.1.1，cleanSession=1） | 否 | token 一直未完成 | " +
			"自动重连时重发在途报文（DUP=1，非规范行为），提交成功 |",
	})
}
