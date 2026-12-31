package server

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/connector/conf"
)

const testAddr = "127.0.0.1:0"

func serviceConfig(t *testing.T) conf.Config {
	t.Helper()
	c := conf.DefaultConfig()
	c.Node.Name = "connector-test"
	c.Node.RenewInterval = 500 * time.Millisecond
	c.App.Env = app.EnvTest
	c.App.Shutdown.DrainDelay = 0
	c.App.Shutdown.Timeout = 17 * time.Second
	c.App.Telemetry.Enabled = false
	c.App.Admin.Addr, c.GRPC.Addr = testAddr, testAddr
	c.MQTT.TCPAddr, c.MQTT.TLSAddr, c.MQTT.WSAddr, c.MQTT.WSSAddr = testAddr, "", "", ""
	c.MQTT.MaxConnections, c.MQTT.MaxPendingConnects = 400, 40
	c.ConnEvents.PendingHigh, c.ConnEvents.PendingLow = 100, 60
	c.NATS.Partitions = 2
	c.NATS.Servers = []string{"nats://127.0.0.1:4222"}
	c.NATS.Password, c.Cache.Password = idgen.NewString(), idgen.NewString()
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := key.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
	require.NoError(t, err)
	const kid = "connectortest1"
	c.ServiceToken = conf.ServiceTokenConfig{
		Active: kid, Keys: map[string]conf.ServiceKey{kid: {PrivateKey: string(priv)}},
	}
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		"apigwtest1": {Service: "apigw", PrincipalTypes: []string{"user", "app", "service"}, PublicKey: string(pub)},
	}
	require.NoError(t, c.Validate())
	return c
}

func TestUnprovisionedStreams(t *testing.T) {
	c := serviceConfig(t)
	c.NATS.Servers = []string{mqtest.RunServer(t)}
	h, err := New(t.Context(), &c, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.Nil(t, h)
	require.ErrorContains(t, err, "UPLINK_0")
	require.NotContains(t, err.Error(), "TELEMETRY", "未启用遥测日志时不依赖它的流")

	setup := mq.DefaultConfig()
	setup.Servers = c.NATS.Servers
	conn, err := mq.Connect(t.Context(), setup)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	require.NoError(t, mq.EnsureStreams(t.Context(), conn.JetStream(), streams(c.NATS.Partitions)...))
	c.Telemetry.Enabled = true
	h, err = New(t.Context(), &c, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.Nil(t, h)
	require.ErrorContains(t, err, "TELEMETRY_RAW_1", "启用后缺少流时拒绝启动，不静默退回旧链路")
	require.ErrorContains(t, err, mq.StreamTelemetryState)
	c.Node.Name = "invalid.name"
	_, err = New(t.Context(), &c, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.ErrorContains(t, err, "node.name")
}

func signing(t *testing.T) (conf.NATSSigning, nkeys.KeyPair, nkeys.KeyPair) {
	t.Helper()
	account, err := nkeys.CreateAccount()
	require.NoError(t, err)
	t.Cleanup(account.Wipe)
	signer, err := nkeys.CreateAccount()
	require.NoError(t, err)
	t.Cleanup(signer.Wipe)
	id, err := account.PublicKey()
	require.NoError(t, err)
	seed, err := signer.Seed()
	require.NoError(t, err)
	return conf.NATSSigning{Account: id, Seed: string(seed)}, account, signer
}

func TestNodeClaims(t *testing.T) {
	cfg, _, signer := signing(t)
	pub, err := signer.PublicKey()
	require.NoError(t, err)
	first, key, err := mint(cfg, "one")
	require.NoError(t, err)
	defer key.Wipe()
	user, err := key.PublicKey()
	require.NoError(t, err)
	claims, err := jwt.DecodeUserClaims(first)
	require.NoError(t, err)
	require.Equal(t, "one", claims.Name)
	require.Equal(t, user, claims.Subject)
	require.Equal(t, pub, claims.Issuer)
	require.Equal(t, cfg.Account, claims.IssuerAccount)
	require.True(t, claims.HasEmptyPermissions())
	_, other, err := mint(cfg, "one")
	require.NoError(t, err)
	defer other.Wipe()
	second, err := other.PublicKey()
	require.NoError(t, err)
	require.NotEqual(t, user, second)
	_, _, err = mint(conf.NATSSigning{}, "bad")
	require.Error(t, err)
}

func TestCommandValidation(t *testing.T) {
	path := t.TempDir() + "/missing.yaml"
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	t.Setenv("IOT_CONNECTOR_NODE__NAME", "invalid.name")
	require.Error(t, Serve(ctx, path))
	require.Error(t, ResetGenerations(ctx, path))
}
