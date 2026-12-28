package conf

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
)

func secrets(t *testing.T) ([]byte, []byte) {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	return pem, pub
}

func TestValidate(t *testing.T) {
	private, public := secrets(t)
	makeValid := func() Config {
		c := DefaultConfig()
		c.Pool.Name = "p0"
		c.ServiceToken.Keys = map[string]ServiceKey{"scriptdev1": {PrivateKey: string(private)}}
		c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
			"productdev1": {PublicKey: string(public), Service: "product", PrincipalTypes: []string{"service"}},
		}
		return c
	}
	require.NoError(t, makeValid().Validate())
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"pool", func(c *Config) { c.Pool.Name = "" }},
		{"pool chars", func(c *Config) { c.Pool.Name = "!bad" }},
		{"grpc", func(c *Config) { c.GRPC.MaxRecvMsgSize++ }},
		{"product", func(c *Config) { c.Product.Timeout += time.Nanosecond }},
		{"addr", func(c *Config) { c.Product.Target = "" }},
		{"slots", func(c *Config) { c.Exec.Slots = 33 }},
		{"batches", func(c *Config) { c.Exec.MaxPendingBatches = 4097 }},
		{"exec bytes", func(c *Config) { c.Exec.MaxPendingBytes = 0 }},
		{"worker", func(c *Config) { c.Worker.MemoryLimitBytes-- }},
		{"concurrency", func(c *Config) { c.Tenant.MaxConcurrency = 4 }},
		{"queue", func(c *Config) { c.Tenant.MaxQueued = -1 }},
		{"tenant bytes", func(c *Config) { c.Tenant.MaxPendingBytes = 64 << 20 }},
		{"ratio", func(c *Config) { c.Breaker.ResourceRatio = math.NaN() }},
		{"ratio zero", func(c *Config) { c.Breaker.ResourceRatio = 0 }},
		{"resource threshold", func(c *Config) { c.Breaker.ResourceConsecutive = 101 }},
		{"ordinary threshold", func(c *Config) { c.Breaker.FailureConsecutive = 9 }},
		{"samples", func(c *Config) { c.Breaker.ResourceMinSamples = 1001 }},
		{"window", func(c *Config) { c.Breaker.Window = time.Hour }},
		{"open", func(c *Config) { c.Breaker.OpenTimeout = 0 }},
		{"cache bytes", func(c *Config) { c.Cache.MaxBytes = 1000 }},
		{"cache entries", func(c *Config) { c.Cache.MaxEntries = 0 }},
		{"caller", func(c *Config) { c.Internal.Callers["apigw"] = []string{"script:draftScript:run"} }},
		{"permission", func(c *Config) { c.Internal.Callers["command"] = []string{"script:rawData:decode"} }},
		{"active", func(c *Config) { c.ServiceToken.Active = "missing" }},
		{"illegal kid", func(c *Config) { c.ServiceToken.Keys["A+B"] = ServiceKey{PrivateKey: string(private)} }},
		{"bad signing material", func(c *Config) { c.ServiceToken.Keys["scriptdev1"] = ServiceKey{PrivateKey: string(public)} }},
		{"audience", func(c *Config) { c.PrincipalToken.Audience = "external" }},
		{"ttl", func(c *Config) { c.PrincipalToken.TTL = time.Hour }},
		{"keys", func(c *Config) { c.PrincipalToken.Keys = nil }},
		{"user", func(c *Config) {
			c.PrincipalToken.Keys["bad"] = authn.VerifierKeyConfig{Service: "processor", PrincipalTypes: []string{"user"}, PublicKey: string(public)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := makeValid()
			tc.change(&c)
			require.Error(t, c.Validate())
		})
	}
}

func TestDeployment(t *testing.T) {
	const path = "../../../configs/script.yaml"
	dir := t.TempDir()
	env := []string{"IOT_SCRIPT_POOL__NAME=p1"}
	write := func(name string, b []byte) {
		f := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(f, b, 0o600))
		env = append(env, EnvPrefix+name+"_FILE="+f)
	}
	key, _ := secrets(t)
	write("SERVICE_TOKEN__KEYS__SCRIPTDEV1__PRIVATE_KEY", key)
	for name := range permissions() {
		_, pub := secrets(t)
		write("PRINCIPAL_TOKEN__KEYS__"+strings.ToUpper(name)+"DEV1__PUBLIC_KEY", pub)
	}
	load := func() (Config, error) {
		return LoadConfig(path, pkgconf.WithEnviron(func() []string { return env }))
	}
	c, err := load()
	require.NoError(t, err)
	require.Equal(t, "p1", c.Pool.Name)
	require.Equal(t, permissions(), c.Internal.Callers)
	require.Len(t, c.PrincipalToken.Keys, 3)
	require.Equal(t, uint64(256<<20), c.Worker.MemoryLimitBytes)
	require.False(t, c.IsProd())
	require.False(t, c.StrictSecrets())
	sum := sha256.Sum256([]byte(strings.TrimSpace(string(key))))
	write("APP__DEV_SECRET_SHA256", []byte(hex.EncodeToString(sum[:])))
	for _, stage := range []string{"staging", "prod"} {
		env = append(env, "IOT_SCRIPT_APP__ENV="+stage)
		_, err = load()
		require.ErrorContains(t, err, "禁止使用的密钥指纹")
		env = env[:len(env)-1]
	}
}

func TestRuleDeployment(t *testing.T) {
	key, pub := secrets(t)
	confPath := filepath.Join(t.TempDir(), "rule.yaml")
	const config = `pool:
  name: r0
service_token:
  active: scriptr0dev1
principal_token:
  keys:
    ruledev1:
      service: rule
      principal_types: [service]
internal:
  callers:
    rule: [script:ruleScript:batchTransform, script:ruleScript:runDraft]
rule:
  target: dns:///rule-eval:9000
  timeout: 1s
`
	require.NoError(t, os.WriteFile(confPath, []byte(config), 0o600))
	c, err := LoadConfig(confPath, pkgconf.WithEnviron(func() []string {
		return []string{
			"IOT_SCRIPT_SERVICE_TOKEN__KEYS__SCRIPTR0DEV1__PRIVATE_KEY=" + string(key),
			"IOT_SCRIPT_PRINCIPAL_TOKEN__KEYS__RULEDEV1__PUBLIC_KEY=" + string(pub),
		}
	}))
	require.NoError(t, err)
	require.True(t, c.IsRulePool())
	require.Len(t, c.Internal.Callers, 1)
	for _, change := range []func(*Config){
		func(c *Config) { c.Pool.Name = "p0" },
		func(c *Config) { c.Rule.MaxAttempts = 2 },
		func(c *Config) { c.Rule.Timeout = 2 * time.Second },
		func(c *Config) { c.Rule.Target = "" },
		func(c *Config) { c.ServiceToken.Active = "scriptdev1" },
		func(c *Config) { c.Internal.Callers = permissions() },
		func(c *Config) { c.Internal.Callers = map[string][]string{"rule": {"script:rawData:decode"}} },
		func(c *Config) {
			c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{"processor": {PublicKey: string(pub), Service: "processor", PrincipalTypes: []string{"service"}}}
		},
	} {
		q := c
		change(&q)
		require.Error(t, q.Validate())
	}
}

func TestRulePoolQuotaCeilings(t *testing.T) {
	c := DefaultConfig()
	c.Pool.Name = "r0"
	require.NoError(t, c.validateLimits())
	for _, tc := range []struct {
		name   string
		change func(*Config)
	}{
		{"slots", func(c *Config) { c.Exec.Slots = 5 }},
		{"pending", func(c *Config) { c.Exec.MaxPendingBatches = 257 }},
		{"bytes", func(c *Config) { c.Exec.MaxPendingBytes = 128<<20 + 1 }},
		{"concurrency", func(c *Config) { c.Tenant.MaxConcurrency = 3 }},
		{"queued", func(c *Config) { c.Tenant.MaxQueued = 33 }},
		{"tenant bytes", func(c *Config) { c.Tenant.MaxPendingBytes = 48<<20 + 1 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := c
			tc.change(&q)
			require.ErrorContains(t, q.validateLimits(), "规则池")
			q.Pool.Name = "p0"
			require.NoError(t, q.validateLimits())
		})
	}
	c.Exec.Slots, c.Tenant.MaxConcurrency = 2, 1
	c.Exec.MaxPendingBatches, c.Tenant.MaxQueued = 32, 0
	c.Exec.MaxPendingBytes, c.Tenant.MaxPendingBytes = 16<<20, 4<<20
	require.NoError(t, c.validateLimits())
}
