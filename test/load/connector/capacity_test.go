//go:build e2e

package connector

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/url"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

func (l *lab) online(ctx context.Context, t *testing.T, want int, until time.Time) {
	t.Helper()
	clients := map[string]apiClient{}
	for tenant := range l.data.Tenants {
		clients[tenant] = l.api(ctx, t, tenant)
	}
	path := "devices?pageSize=1&filter=" + url.QueryEscape("state=STATE_ONLINE")
	require.Eventually(t, func() bool {
		total := 0
		for _, client := range clients {
			var list devicev1.ListDevicesResponse
			if client.call(ctx, path, nil, &list) != nil || list.GetTotalSizeTruncated() {
				return false
			}
			total += int(list.GetTotalSize())
		}
		return total == want
	}, time.Until(until), 500*time.Millisecond, "设备在线数应为 %d", want)
}

func TestSingleNodeCapacity(t *testing.T) {
	singleNodeCapacity(t, 50000)
}

func singleNodeCapacity(t *testing.T, size int) {
	t.Helper()
	ctx := t.Context()
	name := baseline
	if size == 100000 {
		name = "p2-connector-density"
	}
	l := prepare(t, name, size)
	l.online(ctx, t, 0, time.Now().Add(time.Minute))
	node := l.nodes[0]
	idle, err := node.Metrics(ctx)
	require.NoError(t, err)
	require.Equal(t, float64(size), idle.Limit)
	stop := l.monitorResolve(t)
	start := time.Now()
	clients, err := connect(ctx, l, size, func(int) int { return 0 }, 375)
	require.NoError(t, err)
	defer closeAll(context.WithoutCancel(ctx), clients, true, 0)
	stop()
	l.connections(ctx, t, size, 0)
	l.online(ctx, t, size, time.Now().Add(time.Minute))
	t.Logf("%d 条在线会话，建立和确认状态用时 %v", size, time.Since(start))
	l.measureCapacity(t, node, idle)
	current, err := l.lookup(ctx, l.devices[0])
	require.NoError(t, err)
	registry := session.NodeSessionsKey(current.Node)
	require.Equal(t, int64(size), l.rdb.SCard(ctx, registry).Val())
	reaped, err := l.reaped(ctx)
	require.NoError(t, err)
	nc, err := Bus()
	require.NoError(t, err)
	defer nc.Close()
	offline, err := WatchDisconnects(ctx, nc, current.Node, "node_down", l.devices)
	require.NoError(t, err)
	// 故障期间设备保持离线。独立核对下线信封、索引移除、回收确认数和设备服务在线数。
	err = pipeline.WithConnectorFault(ctx, l.name, "kill", []string{node.Service}, func(ctx context.Context) error {
		expiry, err := l.rdb.ZScore(ctx, session.NodeIndexKey(), current.Node).Result()
		if err != nil {
			return err
		}
		at := time.UnixMilli(int64(expiry))
		require.Eventually(t, func() bool {
			n, e := l.reaped(ctx)
			return e == nil && n-reaped == float64(size) && offline.Check() == nil && errors.Is(l.rdb.ZScore(ctx, session.NodeIndexKey(), current.Node).Err(), redis.Nil)
		}, time.Until(at.Add(35*time.Second)), 100*time.Millisecond)
		elapsed := time.Since(at)
		n, err := l.rdb.SCard(ctx, registry).Result()
		require.NoError(t, err)
		require.Zero(t, n)
		require.NoError(t, offline.Check())
		l.online(ctx, t, 0, at.Add(time.Minute))
		t.Logf("租约过期后 %v 回收 %d 个会话，%v 查到全部离线", elapsed, size, time.Since(at))
		return nil
	})
	require.NoError(t, err)
}

func (l *lab) reaped(ctx context.Context) (float64, error) {
	var n float64
	for _, node := range l.nodes[1:] {
		m, err := node.Metrics(ctx)
		if err != nil {
			return 0, err
		}
		n += m.Reaped
	}
	return n, nil
}

func (l *lab) measureCapacity(t *testing.T, node Node, idle Metrics) {
	t.Helper()
	before, err := node.Metrics(t.Context())
	require.NoError(t, err)
	start := time.Now()
	peak := before.RSS
	rounds := 0
	var previous time.Time
	// 丢弃建连期间已经开始的对账轮次，完整测两个稳态轮次。
	for {
		require.Less(t, time.Since(start), 100*time.Second, "未在预期周期内完成对账")
		require.NoError(t, wait(t.Context(), time.Second))
		m, err := node.Metrics(t.Context())
		require.NoError(t, err)
		require.Equal(t, float64(len(l.devices)), m.Connections)
		require.Positive(t, m.RSS)
		peak = max(peak, m.RSS)
		require.Equal(t, before.Incomplete, m.Incomplete, "存在未完成的对账")
		if m.Rounds > before.Rounds {
			require.Equal(t, before.Rounds+1, m.Rounds)
			require.Equal(t, before.Within10s+1, m.Within10s, "对账累计读取超过 10 秒")
			t.Logf("对账第 %d 轮累计读取 %.3fs，距离上次成功 %.2fs", m.Rounds, m.ReadSeconds-before.ReadSeconds, m.ReconcileAge)
			now := time.Now()
			if rounds > 0 {
				// 逐秒采样，结束间隔的测量误差至多一个采样周期。
				require.LessOrEqual(t, now.Sub(previous), 31*time.Second, "对账跨过了下一个周期")
			}
			previous = now
			rounds++
			if rounds == 3 {
				break
			}
			before = m
		}
	}
	delta := (peak - idle.RSS) / float64(len(l.devices))
	t.Logf("节点空载 RSS %.1f MiB，峰值 %.1f MiB，按空载增量计每连接 %.1f KiB", idle.RSS/(1<<20), peak/(1<<20), delta/1024)
	require.LessOrEqual(t, peak, float64(3<<30))
	if len(l.devices) == 100000 {
		require.Positive(t, idle.RSS)
		require.Positive(t, delta, "空载基线无效，请在全新启动的节点上执行容量专项")
		require.LessOrEqual(t, delta, float64(30<<10), "按空载增量计每连接应不超过 30 KiB")
	}
}

func TestReconnectBudgets(t *testing.T) {
	const size = 100000
	l := prepare(t, baseline, size)
	ctx := t.Context()
	stop := l.monitorResolve(t)
	clients, err := connect(ctx, l, size, func(i int) int { return (i / 2) % 4 }, 1000)
	require.NoError(t, err)
	defer closeAll(context.WithoutCancel(ctx), clients, false, 1200)
	l.connections(ctx, t, size, 0)
	l.online(ctx, t, size, time.Now().Add(time.Minute))
	ids := make([]int, size)
	for i := range ids {
		ids[i] = i
	}
	// 分开调度断开与重连，不能用重连结束时间反推最后一台设备的断开时间。
	l.restart(ctx, t, clients, ids, 60*time.Second, 10*time.Second, -1)
	l.restart(ctx, t, clients, ids, 0, 180*time.Second, -1)
	killed := 2
	var affected []int
	for _, i := range ids {
		if (i/2)%4 == killed {
			affected = append(affected, i)
		}
	}
	require.Len(t, affected, 25000)
	require.NoError(t, pipeline.WithConnectorFault(ctx, l.name, "kill", []string{l.nodes[killed].Service}, func(ctx context.Context) error {
		l.restart(ctx, t, clients, affected, 0, 120*time.Second, killed)
		return nil
	}))
	stop()
}

func (l *lab) restart(parent context.Context, t *testing.T, clients []*Client, ids []int, spread, budget time.Duration, killed int) {
	ctx, cancel := context.WithTimeout(parent, spread+budget)
	defer cancel()
	start := time.Now()
	var last time.Time
	var mu sync.Mutex
	var rejected []int
	replace := func(ctx context.Context, j int) error {
		i := ids[j]
		if spread > 0 {
			if err := wait(ctx, time.Until(start.Add(time.Duration(j)*spread/time.Duration(len(ids))))); err != nil {
				return err
			}
			if err := clients[i].Close(ctx, true); err != nil {
				return err
			}
			mu.Lock()
			last = time.Now()
			mu.Unlock()
		}
		target := (i / 2) % 4
		if killed >= 0 {
			target = (killed + 1 + (j/2)%3) % 4
		}
		c, err := l.pool.Connect(ctx, l.nodes[target].Address, l.devices[i], i)
		clients[i] = c
		if err != nil {
			rejection, ok := errors.AsType[*Status](err)
			if !ok || rejection.Packet != "CONNACK" || !slices.Contains([]byte{0x89, 0x9f, 0x88}, rejection.Code) {
				return err
			}
			mu.Lock()
			rejected = append(rejected, j)
			mu.Unlock()
		}
		return nil
	}
	var cps float64
	if spread == 0 {
		require.NoError(t, parallel(ctx, len(ids), 512, 0, func(ctx context.Context, j int) error {
			i := ids[j]
			_ = clients[i].Close(ctx, true)
			clients[i] = nil
			return nil
		}))
		last = start
		cps = 1550
	}
	require.NoError(t, parallel(ctx, len(ids), 512, cps, replace))
	firstRejected := len(rejected)
	if spread > 0 {
		require.LessOrEqual(t, last.Sub(start), spread+100*time.Millisecond)
		require.Empty(t, rejected)
	}
	for len(rejected) > 0 {
		retry := rejected
		rejected = nil
		require.NoError(t, wait(ctx, 30*time.Second))
		require.NoError(t, parallel(ctx, len(retry), 256, cps, func(ctx context.Context, i int) error {
			if err := wait(ctx, time.Duration(rand.IntN(1000))*time.Millisecond); err != nil {
				return err
			}
			return replace(ctx, retry[i])
		}))
	}
	elapsed := time.Since(last)
	require.LessOrEqual(t, elapsed, budget)
	l.connections(parent, t, len(clients), killed+1)
	require.NoError(t, parallel(parent, len(ids), 256, 0, func(ctx context.Context, j int) error {
		if err := clients[ids[j]].Ping(ctx); err != nil {
			return fmt.Errorf("重连后心跳失败: %w", err)
		}
		return nil
	}))
	t.Logf("%d 条连接，停机节点 %d，断开分布 %v，首次拒绝 %d，全部 CONNACK 用时 %v", len(ids), killed+1, spread, firstRejected, elapsed)
}
