package mqttspike

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/event/v1"
)

// TestUplinkCommitModes 验证四种提交方式下 QoS1 上行都能得到 PUBACK，且只有写 JetStream 的方式产生 UPLINK 消息。
func TestUplinkCommitModes(t *testing.T) {
	t.Parallel()
	const count = 20
	for _, mode := range []CommitMode{CommitNone, CommitNoWait, CommitSync, CommitPipelined} {
		for _, ver := range []int{4, 5} {
			t.Run(fmt.Sprintf("%s-v%d", mode, ver), func(t *testing.T) {
				t.Parallel()
				e := newUnitEnv(t)
				n := e.startNode(t, Config{Node: "a", Commit: mode}, "", nil)
				clientID := "pk.dev" + strconv.Itoa(ver)
				publishBatch(t, ver, n.Addr(), clientID, count)

				want := uint64(count)
				if mode == CommitNone {
					want = 0
				}
				require.Eventually(t, func() bool { return e.uplinkCount(t) == want }, waitFor, tick)
				if mode == CommitNone {
					return
				}
				id, _ := ParseIdentity(clientID)
				logical, raw := dedupe(e.uplinks(t))
				assert.Equal(t, count, raw)
				assert.Len(t, logical[id.DeviceName], count)
				for _, u := range e.uplinks(t) {
					assert.Equal(t, u.env.GetMid(), u.msgID, "Nats-Msg-Id 等于 mid")
					assert.Equal(t, u.env.GetMid(), u.ceID, "ce-id 等于 mid")
					assert.Equal(t, eventv1.UplinkKind_UPLINK_KIND_PUBLISH, u.env.GetKind())
					assert.Equal(t, id.DeviceID.String(), u.env.GetDeviceId())
					assert.Equal(t, "a", u.env.GetNode())
					assert.Equal(t, int64(1), u.env.GetEpoch())
					assert.Equal(t, postTopic(clientID), u.env.GetTopic())
					assert.Equal(t, int32(1), u.env.GetQos())
				}
				if mode != CommitNoWait {
					assert.Equal(t, int64(count), n.Stats().Committed)
				}
			})
		}
	}
}

// publishBatch 以指定协议版本发布 count 条 QoS1 上行并等待全部成功确认。
func publishBatch(t *testing.T, ver int, addr, clientID string, count int) {
	t.Helper()
	if ver == 5 {
		vc, err := dialV5(t, addr, clientID, v5Config{})
		require.NoError(t, err)
		for i := range count {
			code, err := publishV5(t, vc, postTopic(clientID), payload(strconv.Itoa(i), 0), 1)
			require.NoError(t, err)
			require.Less(t, code, byte(0x80))
		}
		return
	}
	c := dialV3(t, v3Options(addr, clientID))
	for i := range count {
		tok := c.Publish(postTopic(clientID), 1, false, payload(strconv.Itoa(i), 0))
		require.True(t, tok.WaitTimeout(waitFor))
		require.NoError(t, tok.Error())
	}
}

// TestUplinkQoS0AndACL 验证 QoS0 异步写入与 ACL 拒绝（MQTT 5 回 0x87）。
func TestUplinkQoS0AndACL(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	n := e.startNode(t, Config{Node: "a"}, "", nil)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	_, err = publishV5(t, vc, postTopic("pk.dn"), payload("q0", 0), 0)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return e.uplinkCount(t) == 1 }, waitFor, tick)

	code, err := publishV5(t, vc, postTopic("pk.other"), payload("x", 0), 1)
	require.Error(t, err)
	assert.Equal(t, byte(0x87), code, "ACL 拒绝")

	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	sa, err := vc.Subscribe(ctx, subscribe(subFilter("pk.other"), 1))
	require.Error(t, err, "订阅其他设备的 Topic 被拒绝")
	require.NotNil(t, sa)
	assert.Equal(t, []byte{0x87}, sa.Reasons)
	assert.Equal(t, uint64(1), e.uplinkCount(t))
}

// TestUplinkPUBACKReasonCode 验证成功提交时 MQTT 5 PUBACK 的原因码为 0x00：同步路径由 mochi 写出
// （内部以 packets.QosCodes[1] 构造，编码时省略小于 0x80 的原因码），批量异步路径由钩子写出。
func TestUplinkPUBACKReasonCode(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		mode CommitMode
		want byte
	}{{CommitSync, 0x00}, {CommitPipelined, 0x00}} {
		t.Run(string(tt.mode), func(t *testing.T) {
			t.Parallel()
			e := newUnitEnv(t)
			n := e.startNode(t, Config{Node: "a", Commit: tt.mode}, "", nil)
			vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{})
			require.NoError(t, err)
			code, err := publishV5(t, vc, postTopic("pk.dn"), payload("1", 0), 1)
			require.NoError(t, err)
			assert.Equal(t, tt.want, code)
		})
	}
}

// TestUplinkFailureNack 验证 JetStream 不可用时的协议规范 4.8 节行为：
// MQTT 5 QoS1 回 PUBACK 0x83、QoS2 回 PUBREC 0x83，MQTT 3.1.1 断开连接；恢复后可以正常提交。
func TestUplinkFailureNack(t *testing.T) {
	t.Parallel()
	for _, mode := range []CommitMode{CommitSync, CommitPipelined} {
		t.Run(string(mode), func(t *testing.T) {
			t.Parallel()
			e := newUnitEnv(t)
			proxy := newProxy(t, e.natsURL)
			n := e.startNode(t, fastFail(Config{Node: "a", Commit: mode}), proxy.url(), nil)
			vc, err := dialV5(t, n.Addr(), "pk.v5", v5Config{})
			require.NoError(t, err)
			c3 := dialV3(t, v3Options(n.Addr(), "pk.v3"))

			proxy.SetMode(FaultBlackhole)
			code, err := publishV5(t, vc, postTopic("pk.v5"), payload("1", 0), 1)
			require.Error(t, err)
			assert.Equal(t, byte(0x83), code)
			code, _ = publishV5(t, vc, postTopic("pk.v5"), payload("2", 0), 2) // paho 对带错误码的 PUBREC 不返回错误
			assert.Equal(t, byte(0x83), code, "QoS2 由钩子写出 PUBREC 0x83")

			tok := c3.Publish(postTopic("pk.v3"), 1, false, payload("3", 0))
			require.True(t, tok.WaitTimeout(waitFor))
			require.Eventually(t, func() bool { return !c3.IsConnectionOpen() }, waitFor, tick, "3.1.1 被断开")

			proxy.SetMode(FaultPass)
			require.Eventually(t, func() bool {
				code, err := publishV5(t, vc, postTopic("pk.v5"), payload("4", 0), 1)
				return err == nil && code < 0x80
			}, waitFor, tick)
			st := n.Stats()
			assert.GreaterOrEqual(t, st.Nacked, int64(2))
			assert.Equal(t, int64(1), st.Disconnected)
			assert.False(t, vc.closed(), "MQTT 5 连接保持")
		})
	}
}

// TestUplinkFailureWithhold 验证「不回 PUBACK」策略：设备收不到确认，连接仍然存活，报文停在设备的在途窗口。
func TestUplinkFailureWithhold(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	proxy := newProxy(t, e.natsURL)
	n := e.startNode(t, fastFail(Config{Node: "a", Failure: FailWithhold}), proxy.url(), nil)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)
	proxy.SetMode(FaultBlackhole)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = vc.Publish(ctx, &paho.Publish{Topic: postTopic("pk.dn"), QoS: 1, Payload: payload("1", 0)})
	require.ErrorIs(t, err, context.DeadlineExceeded, "没有 PUBACK")
	assert.Equal(t, int64(1), n.Stats().Withheld)
	assert.False(t, vc.closed())
}

// TestUplinkAckLostDeduplicated 验证「已持久化但 PubAck 丢失」：节点以同一 Nats-Msg-Id 重试，JetStream 去重，流中只有一条。
func TestUplinkAckLostDeduplicated(t *testing.T) {
	t.Parallel()
	e := newUnitEnv(t)
	proxy := newProxy(t, e.natsURL)
	n := e.startNode(t, Config{
		Node: "a", CommitTimeout: 20 * time.Second, AttemptTimeout: 200 * time.Millisecond,
		RetryBackoff: 20 * time.Millisecond,
	}, proxy.url(), nil)
	vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{})
	require.NoError(t, err)

	proxy.SetMode(FaultDropResponses)
	done := make(chan error, 1)
	go func() {
		_, err := publishV5(t, vc, postTopic("pk.dn"), payload("1", 0), 1)
		done <- err
	}()
	require.Eventually(t, func() bool { return e.uplinkCount(t) == 1 && n.Stats().CommitRetries >= 2 }, waitFor, tick)
	proxy.SetMode(FaultPass)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(waitFor):
		t.Fatal("恢复后仍未收到 PUBACK")
	}
	assert.Equal(t, uint64(1), e.uplinkCount(t), "重试被 Nats-Msg-Id 去重")
	assert.GreaterOrEqual(t, n.Stats().Duplicates, int64(1))
}

// TestUplinkMsgIDModes 比较两种 Nats-Msg-Id：mid（每次接收新生成）不对设备重发去重，content 在去重窗口内去重。
func TestUplinkMsgIDModes(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		mode MsgIDMode
		want uint64
	}{{MsgIDMid, 2}, {MsgIDContent, 1}} {
		t.Run(string(tt.mode), func(t *testing.T) {
			t.Parallel()
			e := newUnitEnv(t)
			n := e.startNode(t, Config{Node: "a", MsgID: tt.mode}, "", nil)
			vc, err := dialV5(t, n.Addr(), "pk.dn", v5Config{})
			require.NoError(t, err)
			body := payload("same", 0)
			for range 2 {
				_, err := publishV5(t, vc, postTopic("pk.dn"), body, 1)
				require.NoError(t, err)
			}
			assert.Equal(t, tt.want, e.uplinkCount(t))
			logical, _ := dedupe(e.uplinks(t))
			assert.Equal(t, 1, len(logical["dn"]), "processor 去重后只有一条")
		})
	}
}

// fastFail 缩短提交超时，使故障用例快速得到失败结果。
func fastFail(c Config) Config {
	c.CommitTimeout = 300 * time.Millisecond
	c.AttemptTimeout = 100 * time.Millisecond
	c.RetryBackoff = 20 * time.Millisecond
	return c
}
