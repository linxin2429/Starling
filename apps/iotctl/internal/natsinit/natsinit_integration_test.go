//go:build integration

package natsinit_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// TestIntegrationStreamCapacityMigration 在与部署同版本的 NATS 容器上验证限容迁移和重复执行。
func TestIntegrationStreamCapacityMigration(t *testing.T) {
	testStreamCapacityMigration(t, connectJetStream(t, mqtest.StartNATS(t)))
}

// TestP3ClusterActivation 真实三副本环境中同时核对业务流、消费兴趣、租约流及关闭证据。
func TestP3ClusterActivation(t *testing.T) {
	ctx := t.Context()
	urls := mqtest.StartNATSCluster(t)
	nc, err := nats.Connect(urls[0], nats.IgnoreDiscoveredServers())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	p := activationPlan(t)
	p.Replicas = 3
	p.Partitions = 1
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := natsinit.Init(ctx, js, 3, p)
		assert.NoError(c, err)
	}, 90*time.Second, time.Second)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		_, err := natsinit.Status(ctx, js, p)
		assert.NoError(c, err)
	}, 30*time.Second, 250*time.Millisecond)
	testSecurityUpgrade(t, js, p)
	p.Replicas = 1
	results, err := natsinit.Status(ctx, js, p)
	require.ErrorContains(t, err, "副本数")
	require.Len(t, failed(results), len(results))
}
