package conf_test

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/services/push/conf"
)

func valid() conf.Config {
	c := conf.DefaultConfig()
	c.NATS.Servers = []string{"nats://nats:4222"}
	c.JWKS.URL = "http://iam:8080/.well-known/jwks.json"
	c.ServiceToken.Keys = map[string]conf.SigningKey{c.ServiceToken.Active: {PrivateKey: rand.Text()}}
	return c
}

func TestLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "signing")
	key := rand.Text()
	require.NoError(t, os.WriteFile(path, []byte(key+"\n"), 0o600))
	load := func(values ...string) (conf.Config, error) {
		return conf.LoadConfig("../../../configs/push.yaml", pkgconf.WithEnviron(func() []string {
			return append([]string{"IOT_PUSH_SERVICE_TOKEN__KEYS__PUSHDEV1__PRIVATE_KEY_FILE=" + path}, values...)
		}))
	}
	c, err := load("IOT_PUSH_LIMITS__CONNECTIONS=25000", "IOT_PUSH_SESSION__PING_INTERVAL=25s")
	require.NoError(t, err)
	require.Equal(t, "push", c.App.Name)
	require.Equal(t, key, c.ServiceToken.Keys["pushdev1"].PrivateKey)
	require.Equal(t, 25000, c.Limits.Connections)
	require.Equal(t, 5000, c.Limits.ConnectionsPerTenant)
	require.Equal(t, 25*time.Second, c.Session.PingInterval)
	require.Equal(t, time.Second, c.IAM.Timeout)
	require.Equal(t, 5*time.Second, c.Device.Timeout)
	require.Equal(t, time.Duration(0), c.HTTP.WriteTimeout)
	require.Equal(t, "push", c.NATS.User)
	require.Equal(t, 32<<10, c.HTTP.MaxHeaderBytes)
	require.Equal(t, 40*time.Second, c.App.Shutdown.Timeout)
	require.Equal(t, 256, c.Queue.Frames)

	env := []string{"IOT_PUSH_APP__ENV=prod", "IOT_PUSH_NATS__PASSWORD=" + rand.Text(), "IOT_PUSH_HTTP_EDGE__CORS__ALLOWED_ORIGINS=https://ui.example.com"}
	_, err = load(env...)
	require.NoError(t, err)
	fp := sha256.Sum256([]byte(key))
	for _, mode := range []string{"prod", "staging"} {
		env[0] = "IOT_PUSH_APP__ENV=" + mode
		_, err = load(append(env, "IOT_PUSH_APP__DEV_SECRET_SHA256="+hex.EncodeToString(fp[:]))...)
		require.Error(t, err)
		require.NotContains(t, err.Error(), key)
	}
}

func TestValidate(t *testing.T) {
	require.NoError(t, valid().Validate())
	for _, tc := range []struct {
		name    string
		invalid func(*conf.Config)
	}{
		{"addr", func(c *conf.Config) { c.HTTP.Addr = "" }},
		{"write", func(c *conf.Config) { c.HTTP.WriteTimeout = time.Second }},
		{"invalid proxy", func(c *conf.Config) { c.HTTPEdge.TrustedProxies = []string{"127.0.0.1"} }},
		{"cors credentials", func(c *conf.Config) { c.HTTPEdge.CORS.AllowCredentials = true }},
		{"cors origin", func(c *conf.Config) { c.HTTPEdge.CORS.AllowedOrigins = []string{"https://ui.example/x"} }},
		{"service", func(c *conf.Config) { c.IAM.Target = "" }},
		{"jwks", func(c *conf.Config) { c.JWKS.URL = "file:///etc/passwd" }},
		{"broadcast", func(c *conf.Config) { c.Broadcast.MaxVersionJump = 0 }},
		{"access ttl", func(c *conf.Config) { c.UserToken.TTL = 16 * time.Minute }},
		{"issuer ttl", func(c *conf.Config) { c.ServiceToken.TTL = time.Hour }},
		{"audience", func(c *conf.Config) { c.ServiceToken.Audience = "iot-internal-iam" }},
		{"kid", func(c *conf.Config) { c.ServiceToken.Keys["Upper"] = conf.SigningKey{PrivateKey: rand.Text()} }},
		{"retention", func(c *conf.Config) { c.Revocation.Retention = c.UserToken.TTL }},
		{"records", func(c *conf.Config) { c.Revocation.MaxRecords = -1 }},
		{"connections", func(c *conf.Config) { c.Limits.Connections = 50001 }},
		{"quota", func(c *conf.Config) { c.Limits.ConnectionsPerUser = 0 }},
		{"tenant", func(c *conf.Config) { c.Limits.ConnectionsPerTenant = 20000 }},
		{"devices", func(c *conf.Config) { c.Limits.DeviceSubscriptionsPerTenant = 600000 }},
		{"frame", func(c *conf.Config) { c.Limits.FrameBytes = 65537 }},
		{"ip", func(c *conf.Config) { c.Limits.HandshakesPerIP.Burst = -1 }},
		{"requests", func(c *conf.Config) { c.Limits.RequestsPerConnection.Period = 0 }},
		{"queue", func(c *conf.Config) { c.Queue.Frames = 0 }},
		{"tenant size", func(c *conf.Config) { c.Queue.TenantBytes = c.Queue.TotalBytes + 1 }},
		{"budget", func(c *conf.Config) { c.Queue.Bytes = 0 }},
		{"auth", func(c *conf.Config) { c.Session.AuthenticateProcessingTimeout = 5 * time.Second }},
		{"heartbeat", func(c *conf.Config) { c.Session.WSHeartbeat = 31 * time.Second }},
		{"sse", func(c *conf.Config) { c.Session.SSEHeartbeat = 0 }},
		{"ping", func(c *conf.Config) { c.Session.ReceiveTimeout = 88 * time.Second }},
		{"notice", func(c *conf.Config) { c.Session.SuspendNoticeAfter = 2 * time.Second }},
		{"visibility", func(c *conf.Config) { c.Visibility.TTL = 6 * time.Minute }},
		{"refresh", func(c *conf.Config) { c.Visibility.RefreshAfter = c.Visibility.TTL }},
		{"unsubscribe", func(c *conf.Config) { c.Realtime.UnsubscribeDelay = -time.Second }},
		{"delay", func(c *conf.Config) { c.Visibility.OrgTreeDelay = -time.Second }},
		{"notice rate", func(c *conf.Config) { c.Notice.PerSecond = 0 }},
		{"drain", func(c *conf.Config) { c.App.Shutdown.Timeout = 29 * time.Second }},
		{"production origins", func(c *conf.Config) { prod(c); c.HTTPEdge.CORS.AllowedOrigins = nil }},
		{"production star", func(c *conf.Config) { prod(c); c.HTTPEdge.CORS.AllowedOrigins = []string{"*"} }},
		{"production proxy", func(c *conf.Config) { prod(c); c.HTTPEdge.TrustedProxies = []string{"::/0"} }},
		{"production password", func(c *conf.Config) { prod(c); c.NATS.Password = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) { c := valid(); tc.invalid(&c); require.Error(t, c.Validate()) })
	}
}

func prod(c *conf.Config) {
	c.App.Env = "prod"
	c.NATS.Password = rand.Text()
	c.HTTPEdge.CORS.AllowedOrigins = []string{"https://app.example"}
}
