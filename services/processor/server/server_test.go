package server

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/conf"
)

func nodeConfig(t *testing.T, url, addr string) (*conf.Config, *authn.PrincipalTokenIssuer) {
	t.Helper()
	c := conf.DefaultConfig()
	c.App.Env = app.EnvTest
	c.App.Admin.Addr, c.GRPC.Addr = "127.0.0.1:0", "127.0.0.1:0"
	c.App.Shutdown.DrainDelay = 0
	c.NATS.Servers, c.NATS.Partitions, c.NATS.User = []string{url}, 2, ""
	c.Cache.Username = ""
	c.Product.Target, c.Scheduler.Target = addr, addr
	c.Product.MaxAttempts = 1
	c.Script.Pools = map[string]grpcx.ClientConfig{"p0": {Target: addr, Timeout: 2 * time.Second, MaxAttempts: 1}}
	c.Script.DrainingPools = []string{"old"}
	c.ScriptOverride.PollInterval = time.Second
	svc, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := svc.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = conf.ServiceTokenConfig{Active: "processortest", Keys: map[string]conf.ServiceKey{
		"processortest": {PrivateKey: string(priv)},
	}}
	gw, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(gw.Public().Key)
	require.NoError(t, err)
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		gw.ID: {Service: "apigw", PrincipalTypes: []string{"user", "app", "service"}, PublicKey: string(pub)},
	}
	ks, err := authn.NewKeySet(&gw)
	require.NoError(t, err)
	issuer, err := authn.NewPrincipalTokenIssuer(c.PrincipalToken.PrincipalTokenConfig, ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	return &c, issuer
}

func TestBootGuard(t *testing.T) {
	t.Parallel()
	url := mqtest.RunServer(t)
	cfg, _ := nodeConfig(t, url, "127.0.0.1:1")
	_, err := New(t.Context(), cfg)
	require.ErrorContains(t, err, "UPLINK_0")
	cfg.Script.Pools = nil
	_, err = New(t.Context(), cfg)
	require.ErrorContains(t, err, "script")
	require.Error(t, Serve(t.Context(), ""))
}

func prepareBus(t *testing.T, cfg *conf.Config) *mq.Conn {
	t.Helper()
	conn, err := mq.Connect(t.Context(), cfg.NATS)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(), requiredStreams(cfg.NATS.Partitions, cfg.Telemetry.Enabled)...))
	return conn
}

func runNode(t *testing.T, cfg *conf.Config) *Handle {
	t.Helper()
	h, _ := runManagedNode(t, cfg)
	return h
}

func runManagedNode(t *testing.T, cfg *conf.Config) (*Handle, func()) {
	t.Helper()
	h, err := New(t.Context(), cfg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	stop := sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Error("优雅退出超时")
		}
	})
	t.Cleanup(stop)
	require.Eventually(t, func() bool {
		return h.AdminAddr() != "" && h.app.Health().Readiness(t.Context()).Up()
	}, 15*time.Second, 25*time.Millisecond)
	return h, stop
}

func TestDegradedStartup(t *testing.T) {
	t.Parallel()
	cfg, _ := nodeConfig(t, mqtest.RunServer(t), "127.0.0.1:1")
	cfg.Cache.Addrs = []string{"127.0.0.1:1"}
	conn := prepareBus(t, cfg)
	h := runNode(t, cfg)
	require.NotEmpty(t, h.GRPCAddr())
	for _, name := range []string{"processor-script-p0", "processor-script-old"} {
		_, err := conn.ConsumerAckFloor(t.Context(), mq.StreamScriptRetry, name)
		require.NoError(t, err)
	}
}
