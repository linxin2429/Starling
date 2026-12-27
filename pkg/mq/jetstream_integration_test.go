//go:build integration

package mq

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"
	"github.com/testcontainers/testcontainers-go/network"

	"github.com/linxin2429/Starling/pkg/testutil"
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
}

func TestIntegrationStreamUsageCluster(t *testing.T) {
	ctx := t.Context()
	nw, err := network.New(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, nw.Remove(context.Background())) })
	var url string
	for _, name := range []string{"n1", "n2", "n3"} {
		node, err := tcnats.Run(ctx, mqtest.NATSImage, network.WithNetwork([]string{name}, nw), testutil.NATSReady(),
			testcontainers.WithCmd("-js", "--name", name, "--cluster_name", "mqtest", "--cluster", "nats://0.0.0.0:6222",
				"--routes", "nats://n1:6222,nats://n2:6222,nats://n3:6222"))
		testcontainers.CleanupContainer(t, node)
		require.NoError(t, err)
		if url == "" {
			url, err = node.ConnectionString(ctx)
			require.NoError(t, err)
		}
	}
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
}
