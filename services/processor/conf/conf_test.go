package conf

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func credentials(t *testing.T) (string, string) {
	t.Helper()
	in, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(in.Public().Key)
	require.NoError(t, err)
	out, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := out.MarshalPEM()
	require.NoError(t, err)
	return string(pub), string(priv)
}

func validConfig(t *testing.T) Config {
	t.Helper()
	pub, priv := credentials(t)
	c := DefaultConfig()
	c.NATS.Servers = []string{"nats://127.0.0.1:4222"}
	c.Script.Pools = map[string]grpcx.ClientConfig{"p0": {Target: "dns:///script-p0:9000", MaxAttempts: 1}}
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		"gateway": {Service: "apigw", PublicKey: pub, PrincipalTypes: []string{"user"}},
	}
	c.ServiceToken = ServiceTokenConfig{Active: "processordev1", Keys: map[string]ServiceKey{
		"processordev1": {PrivateKey: priv},
	}}
	return c
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	pub, priv := credentials(t)
	tenant := idgen.New()
	opts := pkgconf.WithEnviron(func() []string {
		return []string{
			EnvPrefix + "PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PUBLIC_KEY=" + pub,
			EnvPrefix + "SERVICE_TOKEN__KEYS__PROCESSORDEV1__PRIVATE_KEY=" + priv,
			EnvPrefix + "SCRIPT__DEDICATED__" + tenant.String() + "=p1",
			EnvPrefix + "SCRIPT__DRAINING_POOLS=archive",
		}
	})
	c, err := LoadConfig("../../../configs/processor.yaml", opts)
	require.NoError(t, err)
	require.False(t, c.IsProd())
	require.Equal(t, "processor", c.App.Name)
	require.Equal(t, 4096, c.NATS.AsyncMaxPending)
	require.Equal(t, "p1", c.Script.Dedicated[tenant])
	require.Equal(t, []string{"archive", "p0", "p1"}, c.Script.PoolNames())
	require.Equal(t, 5, c.ScriptClient().PoolBreaker.Failures)
	require.Equal(t, 500*time.Millisecond, c.Cache.DialTimeout)
	require.Equal(t, 20000, c.ValidatorCache.MaxEntries)
	require.Equal(t, 5*time.Second, c.ScriptOverride.PollInterval)
	require.Empty(t, DefaultConfig().Script.Pools)
	_, err = LoadConfig("", pkgconf.WithEnviron(func() []string { return nil }))
	require.Error(t, err)
}

func TestValidation(t *testing.T) {
	t.Parallel()
	require.NoError(t, validConfig(t).Validate())
	for _, tc := range []struct {
		field  string
		mutate func(*Config)
	}{
		{"grpc.addr", func(c *Config) { c.GRPC.Addr = "" }},
		{"product", func(c *Config) { c.Product.Target = "" }},
		{"nats.async_max_pending", func(c *Config) { c.NATS.AsyncMaxPending = 10 }},
		{"nats.partitions", func(c *Config) { c.NATS.Partitions = 0 }},
		{"product_cache", func(c *Config) { c.ProductCache.NegativeTTL = time.Minute }},
		{"validator_cache", func(c *Config) { c.ValidatorCache.MaxBytes = 1 }},
		{"scheduler.max_attempts", func(c *Config) { c.Scheduler.MaxAttempts = 5 }},
		{"breaker.stream", func(c *Config) { c.Breaker.Stream.StallTimeout = time.Second }},
		{"breaker.pool", func(c *Config) { c.Breaker.Pool.Failures = 0 }},
		{"breaker.product", func(c *Config) { c.Breaker.Product.WatchPeriod = 0 }},
		{"breaker.scheduler", func(c *Config) { c.Breaker.Scheduler.MaxProbeInterval = time.Second }},
		{"script_override", func(c *Config) { c.ScriptOverride.PollInterval = time.Minute }},
		{"script", func(c *Config) { c.Script.Pools = nil }},
		{"script", func(c *Config) { c.Script.MaxInFlightPerPool = 1 }},
		{"script.tenant_wait", func(c *Config) { c.Script.TenantWait = time.Second }},
		{"script.draining_pools", func(c *Config) { c.Script.DrainingPools = []string{"p0"} }},
		{"max_attempts", func(c *Config) { c.Script.Pools["p0"] = grpcx.ClientConfig{Target: "script"} }},
		{"principal_token", func(c *Config) { c.PrincipalToken.Audience = "other" }},
		{"principal_token.keys", func(c *Config) { c.PrincipalToken.Keys = nil }},
		{"trusted_client_info", func(c *Config) { c.PrincipalToken.TrustedClientInfoIssuers = nil }},
		{"apigw", func(c *Config) {
			k := c.PrincipalToken.Keys["gateway"]
			k.Service = "iam"
			c.PrincipalToken.Keys["gateway"] = k
		}},
		{"service_token", func(c *Config) { c.ServiceToken.Active = "notfound" }},
		{"service_token", func(c *Config) { c.ServiceToken.Keys["BAD"] = ServiceKey{} }},
		{"processordev1", func(c *Config) { c.App.Env = app.EnvProd }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			c := validConfig(t)
			tc.mutate(&c)
			require.ErrorContains(t, c.Validate(), tc.field)
		})
	}
}
