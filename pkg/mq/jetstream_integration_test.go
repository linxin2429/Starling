//go:build integration

package mq

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestIntegrationPublishAndInspect(t *testing.T) {
	url := mqtest.StartNATS(t)
	for _, storage := range []jetstream.StorageType{jetstream.FileStorage, jetstream.MemoryStorage} {
		t.Run("缺口判定_"+storage.String(), func(t *testing.T) { checkCoveredUntil(t, newEnvAt(t, url).conn, storage) })
	}
	t.Run("暂停恢复与续期", func(t *testing.T) {
		env := newEnvAt(t, url)
		t.Cleanup(func() { deleteStreams(env, StreamTasks) })
		checkConsumerPause(t, env)
	})
	t.Run("批量确认", func(t *testing.T) {
		env := newEnvAt(t, url)
		t.Cleanup(func() { deleteStreams(env, StreamTasks, StreamDLQ) })
		checkBatchResults(t, env, false)
	})
	t.Run("发布超时重试", func(t *testing.T) { checkAsyncTimeoutAndLimit(t, url) })
	t.Run("死信查询", func(t *testing.T) { checkDLQ(t, newEnvAt(t, url).conn) })
	t.Run("订阅确认与丢弃", func(t *testing.T) { checkSubscription(t, newEnvAt(t, url)) })
	t.Run("丢失兴趣后重建 durable 无法补回原消息", func(t *testing.T) {
		checkLostInterest(t, newEnvAt(t, url))
	})
}

func checkLostInterest(t *testing.T, env *testEnv) {
	t.Helper()
	ctx, conn := t.Context(), env.conn
	cfg := EventsStream(0, StreamOptions{})
	stream, err := conn.js.CreateStream(ctx, cfg)
	require.NoError(t, err)
	create := func(client *Conn, name string) jetstream.Consumer {
		sub, err := client.js.CreateConsumer(ctx, cfg.Name, jetstream.ConsumerConfig{
			Durable: name, AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
		})
		require.NoError(t, err)
		return sub
	}
	const writer = "data-writer-tdengine"
	writerConn := newEnvAt(t, env.url).conn
	original := create(writerConn, writer)
	rule := create(conn, "rule-eval")
	publish := func(mid string) *jetstream.PubAck {
		a, err := conn.js.Publish(ctx, EventSubject(0, EventTypeRaw, tenantA, productA), nil, jetstream.WithMsgID(mid))
		require.NoError(t, err)
		return a
	}
	first := publish("first")
	info, err := original.Info(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(1), info.NumPending)
	// 仅退出写入实例时，原 durable 的创建时刻和待投位置仍然存在。
	require.NoError(t, writerConn.Close(ctx))
	bound, err := stream.Consumer(ctx, writer)
	require.NoError(t, err)
	require.True(t, info.Created.Equal(bound.CachedInfo().Created))
	require.Equal(t, uint64(1), bound.CachedInfo().NumPending)
	msg, err := rule.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	require.NoError(t, stream.DeleteConsumer(ctx, writer))
	_, err = stream.Consumer(ctx, writer)
	require.ErrorIs(t, err, jetstream.ErrConsumerNotFound)
	require.NoError(t, msg.DoubleAck(ctx))
	eventuallyStreamCount(t, conn.js, cfg.Name, 0)
	recreated := create(conn, writer)
	retry := publish("first")
	require.True(t, retry.Duplicate)
	assert.Equal(t, first.Sequence, retry.Sequence)
	_, err = stream.GetMsg(ctx, first.Sequence)
	require.ErrorIs(t, err, jetstream.ErrMsgNotFound)
	second := publish("second")
	msg, err = recreated.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	meta, err := msg.Metadata()
	require.NoError(t, err)
	assert.Equal(t, uint64(1), meta.Sequence.Consumer)
	assert.Greater(t, second.Sequence, first.Sequence)
	assert.Equal(t, second.Sequence, meta.Sequence.Stream)
	require.NoError(t, msg.DoubleAck(ctx))
}

func TestIntegrationStreamUsageCluster(t *testing.T) {
	ctx := t.Context()
	url := mqtest.StartNATSCluster(t)[0]
	var err error
	conf := DefaultConfig()
	conf.Servers = []string{url}
	var conn *Conn
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		conn, err = Connect(attempt, conf, WithLogger(quietLogger()), WithNATSOptions(nats.IgnoreDiscoveredServers()))
		assert.NoError(c, err)
	}, 45*time.Second, 250*time.Millisecond)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	cfg := TasksStream(StreamOptions{MaxBytes: 1 << 20, Replicas: 3})
	// 容器开放客户端端口后，仍需等待路由建立与选主。
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NoError(c, EnsureStreams(ctx, conn.js, cfg))
	}, 45*time.Second, 250*time.Millisecond)
	checkUsage(t, conn, cfg)
	t.Run("按转发目标隔离积压", func(t *testing.T) {
		exerciseSinkBoundaries(t, conn.js, SinkStream("default", []uuid.UUID{tenantA}, 2, StreamOptions{MaxBytes: 4096, Replicas: 3}))
	})
}
