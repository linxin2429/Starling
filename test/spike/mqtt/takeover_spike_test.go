//go:build spike

package mqttspike

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// 踢线用例的规模。
const (
	takeoverRounds   = 100 // 顺序接管次数（测量踢线时延）
	raceRounds       = 30  // 并发竞态轮数
	raceConnsPerRace = 10  // 每轮并发连接数
)

// TestSpikeTakeover 在真实的 NATS 与 Valkey 上验证跨节点踢线：
//   - 顺序接管：同一 ClientId 交替在两个节点上线，测量「新连接 CONNACK → 旧连接收到 0x8E」的时延；
//   - 并发竞态：每轮 10 个连接同时上线（两个节点交替），最终只保留 epoch 最大的会话；
//   - 踢线丢失：旧节点不接收控制消息时，对账在一个周期内断开旧连接。
func TestSpikeTakeover(t *testing.T) {
	e := newSpikeEnv(t)
	nodes := []*Node{
		e.startNode(t, Config{Node: "a", ReconcileInterval: -1}, "", nil),
		e.startNode(t, Config{Node: "b", ReconcileInterval: -1}, "", nil),
	}
	lines := make([]string, 0, 6)
	lines = append(lines, "| 场景 | 次数 | 结果 | p50（ms） | p99（ms） | 最大（ms） |", "|---|---|---|---|---|---|")

	connect, kicked := sequentialTakeover(t, nodes, "pk.seq")
	p50, p99, maxv := summarize(connect)
	lines = append(lines, fmt.Sprintf("| 跨节点接管：CONNECT → CONNACK（含 INCR、Lua CAS、踢线请求-应答） | %d | 全部成功 "+
		"| %s | %s | %s |", len(connect), ms(p50), ms(p99), ms(maxv)))
	p50, p99, maxv = summarize(kicked)
	lines = append(lines, fmt.Sprintf("| 跨节点接管：CONNECT → 旧连接收到 0x8E | %d | 全部被踢（服务端在写 CONNACK 之前完成踢线） "+
		"| %s | %s | %s |", len(kicked), ms(p50), ms(p99), ms(maxv)))

	superseded := int64(0)
	for round := range raceRounds {
		clientID := fmt.Sprintf("pk.race-%d", round)
		clients := raceConnect(t, nodes, clientID, raceConnsPerRace)
		assertSingleSurvivor(t, nodes, clientID, clients)
	}
	for _, n := range nodes {
		superseded += n.Stats().Superseded
	}
	lines = append(lines, fmt.Sprintf("| 并发上线竞态（每轮 %d 个连接，两节点交替） | %d 轮 | 每轮恰好 1 个存活且为最大 epoch；"+
		"CAS 失败被拒 %d 次 | — | — | — |", raceConnsPerRace, raceRounds, superseded))

	lost := kickLost(t, e)
	lines = append(lines, fmt.Sprintf("| 踢线指令丢失 + 对账 | 1 | 对账后旧连接被断开 | %s | — | — |", ms(lost)))
	spikeReport.section(t, "跨节点踢线（Valkey 会话注册表 + iot.node.{node}.ctl）", lines)
}

// sequentialTakeover 让同一 ClientId 交替在两个节点上线，返回每次接管的上线时延与踢线时延（均从发起 CONNECT 计时）。
func sequentialTakeover(t *testing.T, nodes []*Node, clientID string) (connect, kicked []time.Duration) {
	t.Helper()
	prev, err := dialV5(t, nodes[0].Addr(), clientID, v5Config{})
	require.NoError(t, err)
	for i := 1; i <= takeoverRounds; i++ {
		start := time.Now()
		kickedAt := make(chan time.Time, 1)
		go func(old *v5Client) {
			<-old.Done()
			kickedAt <- time.Now()
		}(prev)
		next, err := dialV5(t, nodes[i%2].Addr(), clientID, v5Config{})
		require.NoError(t, err)
		connackAt := time.Now()
		select {
		case at := <-kickedAt:
			connect = append(connect, connackAt.Sub(start))
			kicked = append(kicked, at.Sub(start))
		case <-time.After(waitFor):
			t.Fatalf("第 %d 次接管：旧连接未被踢", i)
		}
		require.Eventually(t, prev.gotDisconnect(0x8E), waitFor, tick)
		prev = next
	}
	s, ok, err := nodes[0].Registry().Get(context.Background(), clientID)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, int64(takeoverRounds+1), s.Epoch)
	return connect, kicked
}

// kickLost 模拟踢线指令丢失：旧节点停止接收控制消息，返回新连接上线到对账断开旧连接的时延。
func kickLost(t *testing.T, e *env) time.Duration {
	t.Helper()
	a := e.startNode(t, Config{Node: "c", ReconcileInterval: 200 * time.Millisecond}, "", nil)
	b := e.startNode(t, Config{Node: "d", KickTimeout: 200 * time.Millisecond}, "", nil)
	old, err := dialV5(t, a.Addr(), "pk.lost", v5Config{})
	require.NoError(t, err)
	require.NoError(t, a.subs[0].Unsubscribe())
	require.NoError(t, a.conn.NATS().Flush())
	_, err = dialV5(t, b.Addr(), "pk.lost", v5Config{})
	require.NoError(t, err)
	start := time.Now()
	require.Equal(t, int64(1), b.Stats().KicksFailed)
	select {
	case <-old.Done():
	case <-time.After(waitFor):
		t.Fatal("对账未断开旧连接")
	}
	return time.Since(start)
}
