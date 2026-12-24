//go:build e2e || integration

package connector_test

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq"
)

// 单独限制目标分区的新消息大小，不修改保留策略或现有消息。
// 只在压测环境的三副本 UPLINK 流上生效，退出前以独立超时恢复配置并回读。
func withBlockedPartition(t *testing.T, js jetstream.JetStream, part int, probe func()) {
	t.Helper()
	ctx := t.Context()
	name := mq.PartitionStreamName(mq.StreamUplink, part)
	stream, err := js.Stream(ctx, name)
	require.NoError(t, err)
	info := stream.CachedInfo()
	before := info.Config
	require.Equal(t, name, before.Name)
	require.Equal(t, 3, before.Replicas)
	require.NotNil(t, info.Cluster)
	members := make([]string, 1, 1+len(info.Cluster.Replicas))
	members[0] = info.Cluster.Leader
	for _, r := range info.Cluster.Replicas {
		require.True(t, r.Current)
		require.False(t, r.Offline)
		members = append(members, r.Name)
	}
	require.ElementsMatch(t, []string{"nats", "nats-2", "nats-3"}, members)
	require.NotEqual(t, int32(1), before.MaxMsgSize)
	defer func() {
		restore, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		_, err := js.UpdateStream(restore, before)
		require.NoError(t, err)
		after, err := stream.Info(restore)
		require.NoError(t, err)
		require.Equal(t, before.MaxMsgSize, after.Config.MaxMsgSize)
	}()
	limited := before
	limited.MaxMsgSize = 1
	_, err = js.UpdateStream(ctx, limited)
	require.NoError(t, err)
	probe()
}
