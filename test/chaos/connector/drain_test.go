//go:build e2e

package connector_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/test/load/connector"
)

func (l *lab) drainClients(t *testing.T, n connector.Node) []*connector.Client {
	t.Helper()
	ctx := t.Context()
	clients := make([]*connector.Client, len(l.devices))
	t.Cleanup(func() {
		for _, c := range clients {
			if c != nil {
				_ = c.Close(context.WithoutCancel(ctx), true)
			}
		}
	})
	g, work := errgroup.WithContext(ctx)
	g.SetLimit(256)
	pace := rate.NewLimiter(285, 3)
	for i := range clients {
		if err := pace.Wait(work); err != nil {
			require.NoError(t, errors.Join(g.Wait(), err))
		}
		g.Go(func() error {
			c, err := l.pool.Connect(work, n.Address, l.devices[i], i)
			clients[i] = c
			return err
		})
	}
	require.NoError(t, g.Wait())
	require.Eventually(t, func() bool {
		m, err := n.Metrics(ctx)
		return err == nil && m.Connections == float64(len(clients)) && m.Pending == 0
	}, 30*time.Second, 250*time.Millisecond)
	return clients
}

// 每十个会话选择一个，在摘流延迟结束前发出一条 QoS1。
// 在 PUBACK 之前收到 0x8B 时由设备到健康节点以相同业务 ID 重发。
func (l *lab) drainOne(ctx context.Context, c *connector.Client, i int, start time.Time, retried *atomic.Int32) error {
	if i%10 == 0 {
		at := start.Add(4*time.Second + time.Duration(i)*975*time.Millisecond/time.Duration(len(l.devices)))
		if err := wait(ctx, time.Until(at)); err != nil {
			return err
		}
		id := idgen.Compact(idgen.New())
		if err := c.PublishID(ctx, 1, id); err != nil {
			return err
		}
		if err := c.Ack(ctx, 1); err != nil {
			status, ok := errors.AsType[*connector.Status](err)
			if !ok || status.Packet != "DISCONNECT" || status.Code != 0x8b {
				return err
			}
			next, err := l.pool.Connect(ctx, l.nodes[i%len(l.nodes)].Address, l.devices[i], i)
			if err != nil {
				return err
			}
			defer next.Close(ctx, false)
			if err := next.PublishID(ctx, 1, id); err != nil {
				return err
			}
			retried.Add(1)
			return next.Ack(ctx, 1)
		}
	}
	code, err := c.WaitDisconnect(ctx)
	if err != nil {
		return err
	}
	if code != 0x8b {
		return fmt.Errorf("摘流收到原因码 %#02x", code)
	}
	return nil
}

// 比对每秒续约状态直到最后一批，最后一批关闭后服务应主动移除租约。
func (l *lab) checkLease(ctx context.Context, node string, left *atomic.Int64) error {
	last := int64(len(l.devices) / 100)
	for left.Load() > last {
		expiry, err := l.db.ZScore(ctx, session.NodeIndexKey(), node).Result()
		if left.Load() <= last {
			break
		}
		if err != nil {
			return err
		}
		if time.Now().UnixMilli() >= int64(expiry) {
			return errors.New("摘流期间租约已过期")
		}
		if err := wait(ctx, time.Second); err != nil {
			return err
		}
	}
	return nil
}

func TestGracefulDrain(t *testing.T) {
	gracefulDrain(t, 25000)
}

func gracefulDrain(t *testing.T, drainSize int) {
	t.Helper()
	name := "p2-baseline"
	if drainSize == 100000 {
		name = "p2-connector-density"
	}
	l := prepareRange(t, name, 0, drainSize)
	port, err := connector.Port("IOT_VALKEY_PORT", 6379)
	require.NoError(t, err)
	v := temporaryNode(t, "127.0.0.1:"+port, drainSize == 100000)
	cs := l.drainClients(t, v.node)
	node := l.session(t, l.devices[0]).Node
	ctx, cancel := context.WithTimeout(t.Context(), 160*time.Second)
	defer cancel()
	id, err := v.containerID(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, id)
	_, startReaped, err := l.members(ctx, -1)
	require.NoError(t, err)
	nc, err := connector.Bus()
	require.NoError(t, err)
	defer nc.Close()
	offline, err := connector.WatchDisconnects(ctx, nc, node, "node_drain", l.devices)
	require.NoError(t, err)
	var left atomic.Int64
	var retried atomic.Int32
	left.Store(int64(drainSize))
	at := make([]time.Duration, drainSize)
	start := time.Now()
	_, err = v.docker(ctx, "kill", "--signal=TERM", id)
	require.NoError(t, err)
	g, work := errgroup.WithContext(ctx)
	g.Go(func() error { return l.checkLease(work, node, &left) })
	for i, c := range cs {
		g.Go(func() error {
			if err := l.drainOne(work, c, i, start, &retried); err != nil {
				return fmt.Errorf("设备 %d 摘流: %w", i, err)
			}
			at[i] = time.Since(start)
			left.Add(-1)
			return nil
		})
	}
	require.NoError(t, g.Wait())
	slices.Sort(at)
	// 从发送 SIGTERM 起计，包含配置的五秒等待，逐批验证累计上限。
	for i := 0; i < drainSize; i += drainSize / 100 {
		require.GreaterOrEqual(t, at[i], 5*time.Second+time.Duration(i/(drainSize/100))*time.Second)
	}
	require.Eventually(t, func() bool {
		current, e := v.containerID(ctx)
		return e == nil && current == ""
	}, 30*time.Second, 250*time.Millisecond)
	require.ErrorIs(t, l.db.ZScore(ctx, session.NodeIndexKey(), node).Err(), redis.Nil)
	n, err := l.db.Exists(ctx, "iot:node:"+node, session.NodeSessionsKey(node)).Result()
	require.NoError(t, err)
	require.Zero(t, n)
	_, endReaped, err := l.members(ctx, -1)
	require.NoError(t, err)
	require.Equal(t, startReaped, endReaped)
	require.EventuallyWithT(t, func(c *assert.CollectT) { require.NoError(c, offline.Check()) }, 5*time.Second, 20*time.Millisecond)
	if drainSize == 100000 {
		require.LessOrEqual(t, time.Since(start), 140*time.Second, "十万会话摘流、撤销租约和离线对账超时")
	}
	t.Logf("%d 个会话摘流，首批 %v，末批 %v，QoS1 已确认 %d 条，其中重发 %d 条", len(cs), at[0], at[len(at)-1], len(cs)/10, retried.Load())
}
