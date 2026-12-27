//go:build e2e

package connector_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/test/load/connector"
)

func (l *lab) closeAndWait(ctx context.Context, t *testing.T, c *connector.Client, i int) {
	t.Helper()
	require.NoError(t, c.Close(ctx, false))
	key := session.Key(l.devices[i].ProductKey, l.devices[i].Name)
	require.Eventually(t, func() bool {
		n, err := l.db.Exists(ctx, key).Result()
		return err == nil && n == 0
	}, 5*time.Second, 20*time.Millisecond)
}

func TestUplinkPartition(t *testing.T) {
	l := prepare(t)
	ctx := t.Context()
	node := l.nodes[0]
	blocked := l.open(ctx, t, node, 100)
	part := mq.Partition(l.session(t, l.devices[100]).DeviceID, 8)
	other := -1
	for i := 101; i < 120; i++ {
		c := l.open(ctx, t, node, i)
		p := mq.Partition(l.session(t, l.devices[i]).DeviceID, 8)
		l.closeAndWait(ctx, t, c, i)
		if p != part {
			other = i
			break
		}
	}
	require.Positive(t, other)
	nc, err := connector.Bus()
	require.NoError(t, err)
	defer nc.Close()
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	withBlockedPartition(t, js, part, func() {
		// 跨越 5 秒停顿阈值，持续验证节点明确拒绝有故障分区的上行。
		// 判为停顿后拒绝会立即返回，按每秒 20 条发送，不触发单设备每秒 30 条的限速。
		tick := time.NewTicker(50 * time.Millisecond)
		defer tick.Stop()
		start := time.Now()
		for id := uint16(1); time.Since(start) < 6*time.Second; id++ {
			<-tick.C
			require.NoError(t, blocked.Publish(ctx, id))
			status, ok := errors.AsType[*connector.Status](blocked.Ack(ctx, id))
			require.True(t, ok)
			require.Equal(t, &connector.Status{Packet: "PUBACK", Code: 0x83}, status)
		}
		// 同一节点另一个分区的设备仍可反复上线、提交、下线。
		for range 2 {
			healthy := l.open(ctx, t, node, other)
			require.NoError(t, healthy.Publish(ctx, 1))
			require.NoError(t, healthy.Ack(ctx, 1))
			l.closeAndWait(ctx, t, healthy, other)
		}
	})
	require.NoError(t, waitForAck(ctx, blocked, time.Now().Add(10*time.Second)))
}
