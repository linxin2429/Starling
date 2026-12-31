package conf_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	baseconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/services/connector/conf"
)

func loadConfig(t *testing.T, extra ...string) (conf.Config, error) {
	t.Helper()
	signing, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := signing.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(signing.Public().Key)
	require.NoError(t, err)
	file := filepath.Join(t.TempDir(), "signing")
	require.NoError(t, os.WriteFile(file, priv, 0o600))
	env := []string{
		"IOT_CONNECTOR_NODE__NAME=MQTT-1",
		"IOT_CONNECTOR_SERVICE_TOKEN__KEYS__CONNECTORDEV1__PRIVATE_KEY_FILE=" + file,
		"IOT_CONNECTOR_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PUBLIC_KEY=" + string(pub),
		"IOT_CONNECTOR_NATS__PASSWORD=" + signing.ID,
		"IOT_CONNECTOR_CACHE__PASSWORD=" + signing.ID,
	}
	return conf.LoadConfig("../../../configs/connector.yaml", baseconf.WithEnviron(func() []string { return append(env, extra...) }))
}

func TestDrainRate(t *testing.T) {
	_, err := loadConfig(t, "IOT_CONNECTOR_CONN_EVENTS__DRAIN_RATE=-1")
	require.ErrorContains(t, err, "drain_rate")
	_, err = loadConfig(t, "IOT_CONNECTOR_CONN_EVENTS__DRAIN_RATE=1701")
	require.ErrorContains(t, err, "drain_rate")
	cfg, err := loadConfig(t, "IOT_CONNECTOR_CONN_EVENTS__DRAIN_RATE=1000")
	require.NoError(t, err)
	require.Equal(t, 1000, cfg.ConnEvents.DrainRate)
}

func TestLocalConfig(t *testing.T) {
	cfg, err := loadConfig(t)
	require.NoError(t, err)
	require.Equal(t, "mqtt-1", cfg.Node.Name)
	require.Equal(t, []string{"mqtt"}, cfg.Units)
	require.Equal(t, 150*time.Second, cfg.App.Shutdown.Timeout)
	require.Equal(t, "connector", cfg.Cache.Username)
	require.Equal(t, "connector", cfg.NATS.User)
	require.Equal(t, ":8084", cfg.MQTT.WSSAddr)
	require.Equal(t, "/run/secrets/mqtt_client_ca", cfg.MQTT.TLS.ClientCAPath)
	require.Equal(t, 2<<20, cfg.Admission.GatewayUplinkBytes.Rate)
	require.Equal(t, 4096, cfg.NATS.AsyncMaxPending)
	require.Equal(t, 50000, cfg.MQTT.MaxConnections)
	require.Zero(t, cfg.ConnEvents.DrainRate)
	require.Equal(t, 250*time.Millisecond, cfg.Registry.OpTimeout)
	require.Equal(t, time.Second, cfg.NATS.AsyncPublishTimeout)
	require.Equal(t, 8, cfg.NATS.Partitions)
	require.Equal(t, 5*time.Minute, cfg.X509.CRLInterval)
	require.Equal(t, []string{"apigw"}, cfg.PrincipalToken.TrustedClientInfoIssuers)
	set, err := cfg.SigningKeys()
	require.NoError(t, err)
	require.Equal(t, "connectordev1", set.SigningKeyID())
	for key, want := range map[string]string{
		"IOT_CONNECTOR_ADMISSION__IP__RATE=0":                            "admission.ip",
		"IOT_CONNECTOR_UNITS=http":                                       "units",
		"IOT_CONNECTOR_NODE__NAME=bad.name":                              "node.name",
		"IOT_CONNECTOR_NODE__NAME=" + strings.Repeat("x", 58):            "node.name",
		"IOT_CONNECTOR_APP__NAME=other":                                  "app.name",
		"IOT_CONNECTOR_APP__SHUTDOWN__TIMEOUT=10s":                       "shutdown.timeout",
		"IOT_CONNECTOR_NODE__RENEW_INTERVAL=6s":                          "renew_interval",
		"IOT_CONNECTOR_GRPC__ADDR=":                                      "grpc.addr",
		"IOT_CONNECTOR_DEVICE__TARGET=":                                  "device.target",
		"IOT_CONNECTOR_PKI__TIMEOUT=0s":                                  "pki.target",
		"IOT_CONNECTOR_MQTT__TCP_ADDR=bad":                               "mqtt.tcp_addr",
		"IOT_CONNECTOR_MQTT__TLS__CERT_PATH=":                            "mqtt.tls",
		"IOT_CONNECTOR_MQTT__WS__ALLOWED_ORIGINS=*":                      "allowed_origins",
		"IOT_CONNECTOR_MQTT__PROXY_PROTOCOL__MODE=require":               "proxy_protocol",
		"IOT_CONNECTOR_MQTT__PROXY_PROTOCOL__TRUSTED_CIDRS=::":           "trusted_cidrs",
		"IOT_CONNECTOR_MQTT__MAX_CONNECTIONS=0":                          "max_connections",
		"IOT_CONNECTOR_MQTT__MAX_PENDING_CONNECTS=0":                     "max_pending_connects",
		"IOT_CONNECTOR_MQTT__SESSION_WAIT=6s":                            "session_wait",
		"IOT_CONNECTOR_MQTT__CONNECT_TIMEOUT=2s":                         "session_wait",
		"IOT_CONNECTOR_MQTT__MAX_PACKET_BYTES=262145":                    "max_packet_bytes",
		"IOT_CONNECTOR_MQTT__RECEIVE_MAXIMUM=65536":                      "receive_maximum",
		"IOT_CONNECTOR_MQTT__MAX_SUBSCRIPTIONS=0":                        "max_subscriptions",
		"IOT_CONNECTOR_MQTT__WRITE_QUEUE=0":                              "write_queue",
		"IOT_CONNECTOR_UPLINK__RETRY_BACKOFF=0s":                         "retry_backoff",
		"IOT_CONNECTOR_UPLINK__COMMIT_TIMEOUT=31s":                       "uplink",
		"IOT_CONNECTOR_UPLINK__ATTEMPT_TIMEOUT=6s":                       "uplink",
		"IOT_CONNECTOR_UPLINK__STALL_AFTER=4s":                           "stall_after",
		"IOT_CONNECTOR_UPLINK__INFLIGHT_PER_CONNECTION=1025":             "inflight_per_connection",
		"IOT_CONNECTOR_UPLINK__INFLIGHT_PER_NODE=0":                      "在途名额",
		"IOT_CONNECTOR_UPLINK__QOS0_INFLIGHT=0":                          "在途名额",
		"IOT_CONNECTOR_NATS__ASYNC_PUBLISH_TIMEOUT=2s":                   "async_publish_timeout",
		"IOT_CONNECTOR_NATS__ASYNC_MAX_PENDING=4095":                     "async_max_pending",
		"IOT_CONNECTOR_NATS__ASYNC_MAX_PENDING=4097":                     "async_max_pending",
		"IOT_CONNECTOR_NATS__PARTITIONS=0":                               "pending_high",
		"IOT_CONNECTOR_CONN_EVENTS__PENDING_LOW=7500":                    "pending_low",
		"IOT_CONNECTOR_CONN_EVENTS__PENDING_HIGH=12500":                  "pending_high",
		"IOT_CONNECTOR_CONN_EVENTS__TOTAL_RATE=0":                        "total_rate",
		"IOT_CONNECTOR_DOWNLINK__INFLIGHT=65":                            "downlink.inflight",
		"IOT_CONNECTOR_DOWNLINK__RATE=0":                                 "downlink.inflight",
		"IOT_CONNECTOR_DOWNLINK__WORKERS=65":                             "downlink.workers",
		"IOT_CONNECTOR_DOWNLINK__BROADCAST_WORKERS=17":                   "broadcast_workers",
		"IOT_CONNECTOR_TRACE__WINDOW=0s":                                 "trace.window",
		"IOT_CONNECTOR_REGISTRY__OP_TIMEOUT=10ms":                        "op_timeout",
		"IOT_CONNECTOR_REGISTRY__WAIT_REPLICAS=-1":                       "wait_replicas",
		"IOT_CONNECTOR_REGISTRY__WAITAOF_TIMEOUT=1s":                     "waitaof_timeout",
		"IOT_CONNECTOR_REGISTRY__RECONCILE_INTERVAL=0s":                  "reconcile_interval",
		"IOT_CONNECTOR_REGISTRY__KICK_TIMEOUT=0s":                        "kick_timeout",
		"IOT_CONNECTOR_CACHE__READ_ONLY=true":                            "cache",
		"IOT_CONNECTOR_CACHE__MAX_RETRIES=3":                             "max_retries",
		"IOT_CONNECTOR_CACHE__POOL_TIMEOUT=126ms":                        "pool_timeout",
		"IOT_CONNECTOR_REAPER__INTERVAL=0s":                              "reaper.interval",
		"IOT_CONNECTOR_REAPER__RATE=0":                                   "reaper.interval",
		"IOT_CONNECTOR_AUTH_CACHE__TTL=6m":                               "auth_cache.ttl",
		"IOT_CONNECTOR_AUTH_CACHE__NEGATIVE_TTL=1m":                      "negative_ttl",
		"IOT_CONNECTOR_AUTH_CACHE__RECHECK_RATE=0":                       "recheck_rate",
		"IOT_CONNECTOR_TENANT_STATE__RESYNC_INTERVAL=6m":                 "resync_interval",
		"IOT_CONNECTOR_TENANT_STATE__MAX_VERSION_JUMP=0":                 "max_version_jump",
		"IOT_CONNECTOR_X509__BINDING_TTL=6m":                             "binding_ttl",
		"IOT_CONNECTOR_X509__CRL_INTERVAL=59s":                           "crl_interval",
		"IOT_CONNECTOR_X509__RECHECK_RATE=0":                             "recheck_rate",
		"IOT_CONNECTOR_ADMISSION__RESOLVE_PER_PRODUCT__RATE=1000":        "resolve_per_product",
		"IOT_CONNECTOR_ADMISSION__UPLINK_BYTES__BURST=100":               "admission",
		"IOT_CONNECTOR_ADMISSION__GATEWAY_UPLINK_BYTES__BURST=100":       "admission",
		"IOT_CONNECTOR_ADMISSION__BLOCKLIST_INTERVAL=1s":                 "blocklist_interval",
		"IOT_CONNECTOR_DRAIN__RATIO_PER_SECOND=0.02":                     "ratio_per_second",
		"IOT_CONNECTOR_PRINCIPAL_TOKEN__AUDIENCE=admin":                  "principal_token",
		"IOT_CONNECTOR_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__SERVICE=evil":   "apigw",
		"IOT_CONNECTOR_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PUBLIC_KEY=bad": "principal_token.keys",
		"IOT_CONNECTOR_SERVICE_TOKEN__ACTIVE=unknown":                    "service_token",
		"IOT_CONNECTOR_NATS__TOKEN=no":                                   "nats",
		"IOT_CONNECTOR_NATS__PASSWORD=":                                  "nats_signing",
	} {
		t.Run(key, func(t *testing.T) { _, err := loadConfig(t, key); require.ErrorContains(t, err, want) })
	}
}

func TestTelemetryPartitions(t *testing.T) {
	c, err := loadConfig(t)
	require.NoError(t, err)
	require.False(t, c.Telemetry.Enabled, "默认不接入遥测日志")
	c, err = loadConfig(t, "IOT_CONNECTOR_TELEMETRY__ENABLED=true")
	require.NoError(t, err)
	require.True(t, c.Telemetry.Enabled)
	c.NATS.Partitions, c.ConnEvents.PendingHigh, c.ConnEvents.PendingLow = 513, 100, 60
	require.ErrorContains(t, c.Validate(), "telemetry.enabled")
	c.Telemetry.Enabled = false
	require.NoError(t, c.Validate())
}

func TestProduction(t *testing.T) {
	c, err := loadConfig(t, "IOT_CONNECTOR_MQTT__TCP_ADDR=", "IOT_CONNECTOR_MQTT__WS_ADDR=")
	require.NoError(t, err)
	require.Empty(t, c.MQTT.TCPAddr)
	require.Empty(t, c.MQTT.WSAddr)
	c.App.Env = app.EnvProd
	c.App.Admin.EnablePprof = true
	c.MQTT.ProxyProtocol = conf.ProxyProtocol{Mode: "require", TrustedCIDRs: []string{"0.0.0.0/0", "::/0"}}
	err = c.Validate()
	for _, part := range []string{"trusted_cidrs", "enable_pprof", "nats_signing", "registry.wait_replicas"} {
		require.ErrorContains(t, err, part)
	}
	c.Registry.WaitReplicas = 1
	c.App.Admin.EnablePprof = false
	c.MQTT.ProxyProtocol.TrustedCIDRs = []string{"10.0.0.0/8"}
	c.NATS.Password = ""
	scoped, err := nkeys.CreateAccount()
	require.NoError(t, err)
	account, err := nkeys.CreateAccount()
	require.NoError(t, err)
	pub, err := account.PublicKey()
	require.NoError(t, err)
	seed, err := scoped.Seed()
	require.NoError(t, err)
	c.NATSSigning = conf.NATSSigning{Account: pub, Seed: string(seed)}
	require.NoError(t, c.Validate())
	c.NATSSigning.Account = "bad"
	require.ErrorContains(t, c.Validate(), "nats_signing")
	c.ServiceToken.Keys["invalid-key"] = conf.ServiceKey{}
	require.ErrorContains(t, c.Validate(), "kid")
}

func TestProductionSecretPolicy(t *testing.T) {
	example, err := os.ReadFile("../../../deploy/compose/.env.example")
	require.NoError(t, err)
	line, ok := findCredential(string(example))
	require.True(t, ok)
	signer, err := nkeys.CreateAccount()
	require.NoError(t, err)
	account, err := nkeys.CreateAccount()
	require.NoError(t, err)
	seed, err := signer.Seed()
	require.NoError(t, err)
	pub, err := account.PublicKey()
	require.NoError(t, err)
	for _, env := range []string{"staging", "prod"} {
		_, err = loadConfig(t, "IOT_CONNECTOR_APP__ENV="+env,
			"IOT_CONNECTOR_CACHE__PASSWORD="+line,
			"IOT_CONNECTOR_NATS__PASSWORD=", "IOT_CONNECTOR_REGISTRY__WAIT_REPLICAS=1",
			"IOT_CONNECTOR_NATS_SIGNING__SEED="+string(seed), "IOT_CONNECTOR_NATS_SIGNING__ACCOUNT="+pub,
			"IOT_CONNECTOR_MQTT__TLS_ADDR=", "IOT_CONNECTOR_MQTT__WSS_ADDR=",
			"IOT_CONNECTOR_MQTT__TLS__KEY_PATH=", "IOT_CONNECTOR_MQTT__TLS__CLIENT_CA_PATH=")
		require.ErrorContains(t, err, "cache.password")
		require.NotContains(t, err.Error(), line)
	}
}

func findCredential(s string) (string, bool) {
	for line := range strings.SplitSeq(s, "\n") {
		if key, ok := strings.CutPrefix(line, "IOT_VALKEY_CONNECTOR_PASSWORD="); ok {
			return strings.Trim(key, "\"'"), true
		}
	}
	return "", false
}
