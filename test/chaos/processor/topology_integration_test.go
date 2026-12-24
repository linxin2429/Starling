//go:build integration

package processor

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

const uplinkConsumer = "processor-uplink"

type group struct {
	stream   string
	consumer bool
}

func (g group) state(ctx context.Context, js jetstream.JetStream) (*jetstream.ClusterInfo, error) {
	if g.consumer {
		consumer, err := js.Consumer(ctx, g.stream, uplinkConsumer)
		if err != nil {
			return nil, err
		}
		return consumer.CachedInfo().Cluster, nil
	}
	s, err := js.Stream(ctx, g.stream)
	if err != nil {
		return nil, err
	}
	return s.CachedInfo().Cluster, nil
}

func (g group) synchronized(t *testing.T, js jetstream.JetStream, avoid string) string {
	t.Helper()
	var leader string
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		info, err := g.state(ctx, js)
		if err != nil || info == nil || info.Leader == "" || info.Leader == avoid || len(info.Replicas) != 2 {
			return false
		}
		for _, peer := range info.Replicas {
			if peer.Offline || !peer.Current {
				return false
			}
		}
		leader = info.Leader
		return true
	}, 45*time.Second, 200*time.Millisecond, "等待 %v 的三份副本同步", g)
	return leader
}

// 如有必要，先把无关的 leader 转移到不参与本次停机的两个节点之一，
// 保证 processor 能接收已提交的上行，事件发布必须经历实际的失主与选举。
func (g group) moveOff(t *testing.T, c *natscluster.Cluster, avoid string) string {
	t.Helper()
	leader := g.synchronized(t, c.JS, "")
	if leader != avoid {
		return leader
	}
	subject := "$JS.API.STREAM.LEADER.STEPDOWN." + g.stream
	if g.consumer {
		subject = "$JS.API.CONSUMER.LEADER.STEPDOWN." + g.stream + "." + uplinkConsumer
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	reply, err := c.Conn.RequestWithContext(ctx, subject, nil)
	require.NoError(t, err)
	var answer struct {
		Success bool `json:"success"`
	}
	require.NoError(t, json.Unmarshal(reply.Data, &answer))
	require.True(t, answer.Success, "%s 选主迁移失败：%s", subject, reply.Data)
	return g.synchronized(t, c.JS, avoid)
}

func isolateEventsLeader(t *testing.T, c *natscluster.Cluster) string {
	t.Helper()
	observer := c.Conn.ConnectedServerName()
	require.NotEmpty(t, observer)
	target := group{stream: mq.PartitionStreamName(mq.StreamEvents, 0)}
	victim := target.moveOff(t, c, observer)
	for p := range partitions {
		in := group{stream: mq.PartitionStreamName(mq.StreamUplink, p)}
		in.moveOff(t, c, victim)
		in.consumer = true
		in.moveOff(t, c, victim)
		out := group{stream: mq.PartitionStreamName(mq.StreamEvents, p)}
		if p != 0 {
			out.moveOff(t, c, victim)
		}
		// EVENTS 按 Interest 保留。演练结束前不拉取，并逐条检查流内的原始字节和事件 ID。
		_, err := c.JS.CreateOrUpdateConsumer(t.Context(), out.stream, jetstream.ConsumerConfig{
			Durable: "chaos-verifier", AckPolicy: jetstream.AckExplicitPolicy,
		})
		require.NoError(t, err)
	}
	return victim
}
