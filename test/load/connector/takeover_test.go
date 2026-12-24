//go:build e2e

package connector

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/session"
)

func TestTakeover(t *testing.T) {
	// 每轮分别用一个 ClientId 在 4 个节点竞连。跨轮换设备，避免每分钟 10 次的合法封禁污染样本。
	const rounds = 1000
	l := prepare(t, small, rounds+2000)
	l.devices = l.devices[2000:]
	ctx := t.Context()
	elapsed := make([]time.Duration, rounds)
	throttle := rate.NewLimiter(80, 4)
	for i, d := range l.devices {
		require.NoError(t, throttle.Wait(ctx))
		elapsed[i] = l.takeover(t, d, i)
	}
	l.connections(ctx, t, 0, 0)
	p99 := percentile(elapsed, 99)
	t.Logf("%d 次四节点同身份竞连，跨节点认证缓存预热后接管 P50=%v，P99=%v", rounds, percentile(elapsed, 50), p99)
	require.Less(t, p99, 50*time.Millisecond)
}

func (l *lab) takeover(t *testing.T, d Device, source int) time.Duration {
	t.Helper()
	ctx := t.Context()
	opened := make([]*Client, 0, 7)
	defer func() { closeAll(context.WithoutCancel(ctx), opened, true, 0) }()
	open := func(index int) *Client {
		c, err := l.pool.Connect(ctx, l.nodes[index].Address, d, source)
		require.NoError(t, err)
		opened = append(opened, c)
		return c
	}
	first := open(0)
	second := open(1)
	kicked(t, first)
	since := time.Now()
	previous := open(0)
	kicked(t, second)
	latency := time.Since(since)
	before, err := l.lookup(ctx, d)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(before.Node, l.nodes[0].Service+"-"))
	// 四个 CONNECT 从同一屏障发出。待定阶段被覆盖者可能在 CONNACK 前关闭。
	gate := make(chan struct{})
	contenders := make([]*Client, len(l.nodes))
	failures := make([]error, len(l.nodes))
	var wg sync.WaitGroup
	for i, n := range l.nodes {
		wg.Go(func() {
			<-gate
			contenders[i], failures[i] = l.pool.Connect(ctx, n.Address, d, source+i)
		})
	}
	close(gate)
	wg.Wait()
	opened = append(opened, contenders...)
	for _, failure := range failures {
		if failure == nil || errors.Is(failure, io.EOF) || errors.Is(failure, syscall.ECONNRESET) {
			continue
		}
		status, ok := errors.AsType[*Status](failure)
		require.True(t, ok, "竞连发生未知错误: %v", failure)
		require.True(t, (status.Packet == "DISCONNECT" && status.Code == 0x8e) ||
			(status.Packet == "CONNACK" && status.Code == 0x88), "竞连中出现非接管拒绝: %v", status)
	}
	kicked(t, previous)
	current, err := l.lookup(ctx, d)
	require.NoError(t, err)
	require.Greater(t, current.Epoch, before.Epoch)
	epoch, err := l.rdb.Get(ctx, session.EpochKey(d.ProductKey, d.Name)).Int64()
	require.NoError(t, err)
	require.Equal(t, epoch, current.Epoch)
	winner := -1
	for i, c := range contenders {
		if strings.HasPrefix(current.Node, l.nodes[i].Service+"-") {
			require.NotNil(t, c)
			require.NoError(t, c.Ping(ctx))
			winner = i
		} else if c != nil {
			kicked(t, c)
		}
	}
	require.NotEqual(t, -1, winner)
	nodes, err := l.rdb.ZRange(ctx, session.NodeIndexKey(), 0, -1).Result()
	require.NoError(t, err)
	require.Len(t, nodes, 4)
	require.NoError(t, contenders[winner].Close(ctx, false))
	require.Eventually(t, func() bool {
		n, e := l.rdb.Exists(ctx, session.Key(d.ProductKey, d.Name)).Result()
		if n != 0 || e != nil {
			return false
		}
		for _, node := range nodes {
			exists, err := l.rdb.SIsMember(ctx, session.NodeSessionsKey(node), d.ID()).Result()
			if err != nil || exists {
				return false
			}
		}
		return true
	}, 5*time.Second, time.Millisecond, "全部断开后仍有设备条目或节点索引残留")
	return latency
}

func kicked(t *testing.T, c *Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := c.read(ctx)
	status, ok := errors.AsType[*Status](err)
	require.True(t, ok, "接管时没有收到 DISCONNECT: %v", err)
	require.Equal(t, &Status{Packet: "DISCONNECT", Code: 0x8e}, status)
}

func TestEpochAfterRegistryLoss(t *testing.T) {
	l := prepare(t, small, 3501)
	d := l.devices[3500]
	ctx := t.Context()
	first, err := l.pool.Connect(ctx, l.nodes[0].Address, d, 0)
	require.NoError(t, err)
	defer first.Close(ctx, true)
	before, err := l.lookup(ctx, d)
	require.NoError(t, err)
	require.NoError(t, first.Close(ctx, false))
	key := session.Key(d.ProductKey, d.Name)
	require.Eventually(t, func() bool {
		n, e := l.rdb.Exists(ctx, key).Result()
		return e == nil && n == 0
	}, 5*time.Second, time.Millisecond)
	// 只清除独立压测项目中本例已经断开的设备计数器。其他设备的键保持不动。
	deleted, err := l.rdb.Del(ctx, session.EpochKey(d.ProductKey, d.Name)).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), deleted)
	second, err := l.pool.Connect(ctx, l.nodes[1].Address, d, 1)
	require.NoError(t, err)
	defer second.Close(ctx, false)
	after, err := l.lookup(ctx, d)
	require.NoError(t, err)
	require.Greater(t, after.Epoch, before.Epoch)
}
