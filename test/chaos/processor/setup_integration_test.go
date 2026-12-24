//go:build integration

// Package processor 在独立的三节点 JetStream 集群中演练 EVENTS 故障转移。
package processor

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/conf"
	"github.com/linxin2429/Starling/services/processor/server"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

const partitions = 2

func prepare(t *testing.T, c *natscluster.Cluster) {
	t.Helper()
	opts := mq.StreamOptions{Replicas: 3}
	specs := make([]jetstream.StreamConfig, 0, 4+3*partitions)
	specs = append(specs, mq.ScriptRetryStream(opts), mq.TimerStream(opts), mq.DLQStream(opts), mq.AuditStream(opts))
	for p := range partitions {
		specs = append(specs, mq.EventsStream(p, opts), mq.UplinkStream(p, opts), mq.TraceStream(p, opts))
	}
	require.NoError(t, mq.EnsureStreams(t.Context(), c.JS, specs...))
}

func config(t *testing.T, c *natscluster.Cluster) *conf.Config {
	t.Helper()
	cfg := conf.DefaultConfig()
	cfg.App.Env = app.EnvTest
	cfg.App.Shutdown.DrainDelay = 0
	cfg.App.Admin.Addr, cfg.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	// 让测试客户端和 processor 连接同一存活节点，独立观测流选主的影响。
	cfg.NATS.Servers = []string{c.Conn.ConnectedUrl()}
	cfg.NATS.Password = c.Password("processor")
	cfg.NATS.Partitions = partitions
	addr, err := url.Parse(mqtest.StartValkey(t))
	require.NoError(t, err)
	cfg.Cache.Username = ""
	cfg.Cache.Addrs = []string{addr.Host}
	// DELIVERED 不调用这三个服务，测试不依赖运行中的业务环境。
	const unused = "127.0.0.1:1"
	cfg.Product.Target, cfg.Scheduler.Target = unused, unused
	cfg.Script.Pools = map[string]grpcx.ClientConfig{"p0": {Target: unused, Timeout: 2 * time.Second, MaxAttempts: 1}}
	signer, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	private, err := signer.MarshalPEM()
	require.NoError(t, err)
	cfg.ServiceToken = conf.ServiceTokenConfig{Active: "processortest", Keys: map[string]conf.ServiceKey{
		"processortest": {PrivateKey: string(private)},
	}}
	api, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	public, err := authn.MarshalPublicKeyPEM(api.Public().Key)
	require.NoError(t, err)
	cfg.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		api.ID: {Service: "apigw", PrincipalTypes: []string{"user"}, PublicKey: string(public)},
	}
	return &cfg
}

func startProcessor(t *testing.T, c *natscluster.Cluster) *app.App {
	t.Helper()
	cfg := config(t, c)
	a, err := app.New(t.Context(), cfg.App, app.WithoutDefaultLogger())
	require.NoError(t, err)
	h, err := server.Register(t.Context(), a, cfg)
	if err != nil {
		require.NoError(t, a.Close(t.Context()))
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Minute):
			t.Error("processor 退出超时")
		}
	})
	require.Eventually(t, func() bool {
		return h.AdminAddr() != "" && a.Health().Readiness(t.Context()).Up()
	}, 45*time.Second, 200*time.Millisecond, "processor 未进入就绪状态")
	return a
}
