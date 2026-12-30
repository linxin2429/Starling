//go:build integration

package ingest

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestIntegrationConditionalStore(t *testing.T) {
	t.Run("三副本新旧写者", func(t *testing.T) {
		stores := cluster(t)
		checkAtomicHeads(t, stores[0], stores[1], initial(t, stores[0], 0))
		checkProgress(t, stores[0], stores[2], initial(t, stores[0], 1))
	})
	t.Run("单副本", func(t *testing.T) {
		checkRetirement(t, storeAt(t, mqtest.StartNATS(t), 1, 32<<20))
	})
	t.Run("三副本换主", func(t *testing.T) {
		stores := cluster(t)
		checkRetirement(t, stores[0])
		checkStepDown(t, stores)
	})
}

// cluster 只在本测试独占的临时网络内建集群和切主。每个客户端只连接一个指定容器，
// 避免重连发现把三次独立校验都送到同一入口。
func cluster(t *testing.T) []*Store {
	t.Helper()
	ctx := t.Context()
	urls := mqtest.StartNATSCluster(t)
	var err error
	stores := make([]*Store, 0, len(urls))
	for _, url := range urls {
		cfg := mq.DefaultConfig()
		cfg.Servers = []string{url}
		var conn *mq.Conn
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			attempt, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			conn, err = mq.Connect(attempt, cfg, mq.WithNATSOptions(nats.IgnoreDiscoveredServers()))
			assert.NoError(c, err)
		}, 45*time.Second, 250*time.Millisecond)
		t.Cleanup(func() { assert.NoError(t, conn.Close(context.Background())) })
		stores = append(stores, NewStore(conn))
	}
	e, err := idgen.Parse(epochID)
	require.NoError(t, err)
	o := mq.StreamOptions{Replicas: 3, MaxBytes: 32 << 20}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NoError(c, mq.EnsureStreams(ctx, stores[0].js, mq.ProcGuardStream(e, o), mq.ProcPlanStream(e, 0, o), mq.ProcPlanStream(e, 1, o)))
	}, 45*time.Second, 250*time.Millisecond)
	return stores
}

func checkStepDown(t *testing.T, stores []*Store) {
	t.Helper()
	ctx := t.Context()
	s := stores[0]
	g, err := s.ReadGuard(ctx, epochID, 0)
	require.NoError(t, err)
	checkContendedSelection(t, s, g)
	p, err := s.Select(ctx, g, 6, "ingress", []byte("accepted"))
	require.NoError(t, err)
	require.NoError(t, s.Verify(ctx, g, 3, []Plan{p}))
	through, err := s.AdvanceGuard(ctx, g, 6)
	require.NoError(t, err)
	n, err := s.Purge(ctx, through, 6, 6)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	late, err := s.Select(ctx, g, 6, "ingress", []byte("late"))
	require.NoError(t, err)
	guard, err := s.guardStream(ctx, epochID)
	require.NoError(t, err)
	info, err := guard.Info(ctx)
	require.NoError(t, err)
	require.NotNil(t, info.Cluster)
	leader := info.Cluster.Leader
	require.NotEmpty(t, leader)
	cmd := fmt.Sprintf(server.JSApiStreamLeaderStepDownT, mq.StreamProcGuard)
	limit, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	msg, err := s.js.Conn().RequestWithContext(limit, cmd, nil)
	require.NoError(t, err)
	var ack server.JSApiStreamLeaderStepDownResponse
	require.NoError(t, json.Unmarshal(msg.Data, &ack))
	require.Nil(t, ack.Error)
	require.True(t, ack.Success)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		active, err := guard.Info(ctx)
		if !assert.NoError(c, err) || !assert.NotNil(c, active.Cluster) {
			return
		}
		assert.NotEmpty(c, active.Cluster.Leader)
		assert.NotEqual(c, leader, active.Cluster.Leader)
	}, 45*time.Second, 250*time.Millisecond)
	for i, store := range stores {
		now, err := store.ReadGuard(ctx, epochID, 0)
		require.NoError(t, err)
		require.Equal(t, through, now)
		require.ErrorIs(t, store.Verify(ctx, g, i, []Plan{late}), ErrConflict)
		_, _, err = store.Lookup(ctx, now, 6, "ingress")
		require.ErrorIs(t, err, ErrClosed)
		next, err := store.Select(ctx, now, 7, "ingress", []byte("open"))
		require.NoError(t, err)
		require.Equal(t, "open", string(next.Data))
		require.NoError(t, store.Verify(ctx, now, i, []Plan{next}))
	}
}
