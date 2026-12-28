//go:build integration

package server

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/rule/conf"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	data "github.com/linxin2429/Starling/services/rule/internal/data/subscription"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
)

func TestSubscriptionWire(t *testing.T) {
	ctx := t.Context()
	runtime, err := app.New(ctx, app.DefaultConfig("rule"), app.WithLogWriter(io.Discard), app.WithoutDefaultLogger())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, runtime.Close(context.Background())) })
	server, err := grpcx.NewServer(grpcx.DefaultServerConfig(), grpcx.ServerDeps{Logger: runtime.Logger()})
	require.NoError(t, err)
	t.Cleanup(server.GRPC().Stop)
	ncfg := mq.DefaultConfig()
	ncfg.Name, ncfg.Servers = "rule-wire", []string{mqtest.StartNATS(t)}
	conn, err := mq.Connect(ctx, ncfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	tenant, other := idgen.NewString(), idgen.NewString()
	gate, err := (rollout.Config{Internal: tenant, External: tenant}).Compile("test")
	require.NoError(t, err)
	cfg := conf.DefaultConfig()
	cfg.Subscription.Tenants = []string{tenant}
	w := &wiring{
		app: runtime, cfg: &cfg, grpc: server, nats: conn, gate: gate,
		workflow:      workflow.New(workflow.Dependencies{}),
		tenantSources: &tenantlist.Sources{},
		outbox:        outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: runtime.Clock(), IDs: idgen.V7{}}),
	}
	require.NoError(t, wireSubscription(ctx, w))
	registered := server.GRPC().GetServiceInfo()[rulev1.SubscriptionService_ServiceDesc.ServiceName]
	require.Len(t, registered.Methods, 24)
	target, ok := w.subscriptionTargets.(*data.Store)
	require.True(t, ok)
	require.Same(t, &w.tenantSources.Subscription, target.Discovery)
	require.True(t, target.Gate.Deliver(tenant))
	require.False(t, target.Gate.Publish(other))
	require.Equal(t, cfg.Subscription.MaxEntries, target.Quotas[tenant].Entries)
}
