//go:build integration

package p3

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

// ruleDialer 仅由本次 rule-eval 客户端持有。关闭其套接字后，拦截它对所有副本的重拨。
type ruleDialer struct {
	mu       sync.Mutex
	active   net.Conn
	blocked  bool
	rejected int
}

// Dial 实现 nats.CustomDialer。该接口不传入上下文，每次实际拨号单独限时。
func (d *ruleDialer) Dial(network, address string) (net.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.blocked {
		d.rejected++
		return nil, nats.ErrDisconnected
	}
	dialer := net.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(context.Background(), network, address)
	if err != nil {
		return nil, fmt.Errorf("连接测试节点: %w", err)
	}
	d.active = conn
	return conn, nil
}

func (d *ruleDialer) disconnect(t *testing.T) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	require.NotNil(t, d.active)
	d.blocked = true
	require.NoError(t, d.active.Close())
}

func (d *ruleDialer) resume() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.blocked = false
	return d.rejected
}

// 断开业务连接期间仅由 iotctl 读取服务端原持久消费者的位置，不发起新的拉取。
func paused(t *testing.T, c *natscluster.Cluster, f *flow) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	original := f.readers[eval].CachedInfo()
	sub, err := c.JS.Consumer(ctx, original.Stream, eval)
	require.NoError(t, err)
	current := sub.CachedInfo()
	require.Equal(t, original.Created, current.Created)
	require.EqualValues(t, 1, current.AckFloor.Stream)
	require.EqualValues(t, 2, current.Delivered.Consumer)
	require.Equal(t, 1, current.NumAckPending)
	require.EqualValues(t, 1, current.NumPending)
}

func (f *flow) interrupt(t *testing.T, c *natscluster.Cluster, rule *client, dialer *ruleDialer, pending packet) pair {
	t.Helper()
	const duration = 10 * time.Second
	clk := clock.Real()
	dialer.disconnect(t)
	start := clk.Now()
	timer := clk.NewTimer(duration)
	defer timer.Stop()
	require.Eventually(t, func() bool {
		return rule.disconnected.Load() && rule.NATS().IsReconnecting()
	}, 3*time.Second, 50*time.Millisecond)
	require.ErrorIs(t, rule.Flush(t.Context()), nats.ErrDisconnected)

	// 请求已交给客户端缓冲区，拿不到 PubAck 时不能假设未入流，也不能更换消息身份。
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	ack, err := pending.pub.PublishMsg(ctx, pending.msg)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Zero(t, ack)
	next := f.sample(t, 3)
	f.sendProperty(t, next.property)
	f.position(t, td, 3, 3, 0)
	f.position(t, latest, 3, 3, 0)
	f.position(t, archive, 1, 1, 0)
	paused(t, c, f)
	require.Less(t, clk.Since(start), duration, "其他服务未在断线期内完成收发")
	select {
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	case <-timer.C():
	}
	require.True(t, rule.NATS().IsReconnecting())
	require.False(t, rule.reconnected.Load())
	paused(t, c, f)
	elapsed := clk.Since(start)
	require.GreaterOrEqual(t, elapsed, duration)
	rejected := dialer.resume()
	require.Positive(t, rejected)
	require.Eventually(t, func() bool {
		return rule.reconnected.Load() && rule.NATS().IsConnected()
	}, 8*time.Second, 50*time.Millisecond)
	t.Logf("只隔离 rule-eval %s，拦截 %d 次重拨，%s 后重连，断线期 TD 和 latest 均确认至 3", elapsed, rejected, clk.Since(start))
	return next
}

// TestP3ClientOutage 仅中断本轮 rule-eval 到 NATS 的连接，验证未确认、未投递及发布超时三种状态的恢复。
func TestP3ClientOutage(t *testing.T) {
	requireChaos(t)
	c := natscluster.Start(t)
	bindings := prepare(t, c)
	leader := topology(t, c, bindings, "")
	urls := endpoints(t, c, leader)
	processor := connect(t, c, "processor", leader, urls)
	writer := connect(t, c, "data-writer", leader, urls)
	dialer := new(ruleDialer)
	rule := connect(t, c, "rule-eval", leader, urls, nats.SetCustomDialer(dialer))
	f := newFlow(t, c, bindings, processor, rule, writer)
	f.fresh(t, 1, true)
	empty(t, f.records, 1)
	f.position(t, eval, 1, 1, 0)
	original := f.readers[eval].CachedInfo()
	before := f.sample(t, 2)
	f.sendProperty(t, before.property)
	msg := f.receive(t, eval, before.property, 1, false)
	deadline := clock.Real().NewTimer(original.Config.AckWait + 2*time.Second)
	defer deadline.Stop()
	f.position(t, eval, 1, 2, 1)

	next := f.interrupt(t, c, rule, dialer, before.record)
	require.NoError(t, msg.InProgress())
	require.NoError(t, rule.Flush(t.Context()))
	paused(t, c, f)
	before.property.retained(t)
	next.property.retained(t)
	// 默认重连缓冲已补发第 2 条摘要。业务按原消息重试只能得到同一流序号。
	f.receive(t, archive, before.record, 1, true)
	before.record.publish(t, true)
	f.receive(t, eval, next.property, 1, true)
	next.record.publish(t, false)
	f.receive(t, archive, next.record, 1, true)
	f.position(t, eval, 1, 3, 1)
	f.position(t, archive, 3, 3, 0)
	empty(t, f.records, 3)

	// 跨过最初的真实 AckWait，第 2 条已续期，拉取应超时且不能得到重投。
	select {
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	case <-deadline.C():
	}
	_, err := f.readers[eval].Next(jetstream.FetchMaxWait(time.Second))
	require.ErrorIs(t, err, nats.ErrTimeout)
	before.property.retained(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, msg.DoubleAck(ctx))
	f.position(t, eval, 3, 3, 0)
	empty(t, f.events, 3)
	require.Equal(t, original.Created, f.readers[eval].CachedInfo().Created)
	for _, other := range []*client{processor, writer} {
		require.False(t, other.disconnected.Load(), other.Config().Name)
		require.NoError(t, other.Flush(t.Context()))
	}
	require.Equal(t, leader, topology(t, c, bindings, ""))
	t.Log("原持久消费者跨过初始确认期限未重投，超时摘要重试命中原序号 2，四个消费者均确认至 3")
}
