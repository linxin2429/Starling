package conf

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

const sampleConfig = "../../../configs/command.yaml"

func environment(t *testing.T, extra ...string) pkgconf.Option {
	t.Helper()
	gw, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(gw.Public().Key)
	require.NoError(t, err)
	ruleKey, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	rulePub, err := authn.MarshalPublicKeyPEM(ruleKey.Public().Key)
	require.NoError(t, err)
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := key.MarshalPEM()
	require.NoError(t, err)
	vars := []string{
		"IOT_COMMAND_PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PUBLIC_KEY=" + string(pub),
		"IOT_COMMAND_PRINCIPAL_TOKEN__KEYS__RULEDEV1__SERVICE=rule",
		"IOT_COMMAND_PRINCIPAL_TOKEN__KEYS__RULEDEV1__PRINCIPAL_TYPES=service",
		"IOT_COMMAND_PRINCIPAL_TOKEN__KEYS__RULEDEV1__PUBLIC_KEY=" + string(rulePub),
		"IOT_COMMAND_SERVICE_TOKEN__KEYS__COMMANDDEV1__PRIVATE_KEY=" + string(pem),
		"IOT_COMMAND_PAGINATION__KEY=" + rand.Text() + rand.Text(),
	}
	return pkgconf.WithEnviron(func() []string { return append(vars, extra...) })
}

func TestRuleRolloutConfiguration(t *testing.T) {
	t.Parallel()
	a, b := idgen.New(), idgen.New()
	c, err := LoadConfig(sampleConfig, environment(t,
		"IOT_COMMAND_ROLLOUT__INTERNAL="+a.String()+","+b.String(), "IOT_COMMAND_ROLLOUT__EXTERNAL="+a.String()))
	require.NoError(t, err)
	g, err := c.Rollout.Compile(c.App.Env)
	require.NoError(t, err)
	require.True(t, g.External(a))
	require.True(t, g.Internal(b))
	require.False(t, g.External(b))
	c.Rollout.Internal = b.String()
	require.ErrorContains(t, c.Validate(), "rollout.external")
	c.Rollout.Internal, c.Rollout.External = "*", "*"
	c.App.Env = "prod"
	require.ErrorContains(t, c.Validate(), "rollout.internal")
	c = DefaultConfig()
	g, err = c.Rollout.Compile(c.App.Env)
	require.NoError(t, err)
	require.False(t, g.External(a))
	require.False(t, g.Internal(a))
}

func TestLoadConfig(t *testing.T) {
	empty := pkgconf.WithEnviron(func() []string { return nil })
	_, err := LoadConfig("", empty)
	require.Error(t, err)
	cfg, err := LoadConfig(sampleConfig, environment(t))
	require.NoError(t, err)
	require.False(t, cfg.IsProd())
	require.Equal(t, 200, cfg.Sync.MaxInflightPerTenant)
	require.Equal(t, 100, cfg.Queue.MaxLength)
	require.Equal(t, mq.DefaultPartitions, cfg.Partitions())
	require.Equal(t, "command_app", cfg.Migrate.AppRole)
	require.Len(t, cfg.Script.Pools, 2)
	require.Equal(t, time.Second, cfg.Script.TenantWait)
	require.Empty(t, DefaultConfig().Script.Pools)
	require.Equal(t, 8, int(cfg.QueryPoolConfig().MaxConns))
	require.Equal(t, 5*time.Minute, cfg.ProductCacheOptions(clock.Real(), prometheus.NewRegistry()).TTL)
	cfg.NATS.Partitions = 2
	require.Equal(t, 2, cfg.Partitions())
	migration, err := LoadMigration(sampleConfig, empty)
	require.NoError(t, err)
	require.Equal(t, cfg.Migration(), migration)
	require.False(t, migration.IsProd())
	_, err = LoadMigration("", empty)
	require.Error(t, err)
}

func TestJobRetention(t *testing.T) {
	require.Equal(t, 90*24*time.Hour, DefaultConfig().Jobs.Retention)
	c, err := LoadConfig(sampleConfig, environment(t, "IOT_COMMAND_JOBS__RETENTION=720h"))
	require.NoError(t, err)
	require.Equal(t, 30*24*time.Hour, c.Jobs.Retention)
	c.Jobs.Retention--
	require.ErrorContains(t, c.Validate(), "jobs.retention")
}

func TestInvalid(t *testing.T) {
	cfg, err := LoadConfig(sampleConfig, environment(t))
	require.NoError(t, err)
	for name, change := range map[string]func(*Config){
		"app role":       func(c *Config) { c.Migrate.AppRole = c.Migrate.PlatformRole },
		"bypass":         func(c *Config) { c.DB.AllowPlatform = true },
		"rule timeout":   func(c *Config) { c.Rule.Timeout = 2 * time.Second },
		"rule retention": func(c *Config) { c.RuleAction.Retention = time.Hour },
		"rule caller":    func(c *Config) { c.Internal.Callers = map[string][]string{"apigw": {"command:ruleCommand:read"}} },
		"rule wildcard":  func(c *Config) { c.Internal.Callers = map[string][]string{"rule": {"*"}} },
		"rule key": func(c *Config) {
			c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{"ruledev1": {
				Service: "rule", PrincipalTypes: []string{"user"}, PublicKey: cfg.PrincipalToken.Keys["ruledev1"].PublicKey,
			}}
		},
		"pool":        func(c *Config) { c.DBPlatform.DSN = c.DB.DSN },
		"grace":       func(c *Config) { c.GRPC.MaxConnectionAgeGrace = 30 * time.Second },
		"scheduler":   func(c *Config) { c.Scheduler.Target = "" },
		"pages":       func(c *Config) { c.Pagination.Key = "" },
		"issuer":      func(c *Config) { c.PrincipalToken.Issuer = "" },
		"keyset":      func(c *Config) { c.PrincipalToken.Keys = nil },
		"signer":      func(c *Config) { c.ServiceToken.Active = "bad" },
		"statement":   func(c *Config) { c.Query.StatementTimeout = 5 * time.Second },
		"list":        func(c *Config) { c.Query.ConcurrencyPerTenant = 999 },
		"rpc default": func(c *Config) { c.Sync.DefaultTimeout = time.Minute },
		"inflight":    func(c *Config) { c.Sync.MaxInflight = 1 },
		"ttl":         func(c *Config) { c.Async.DefaultTTL = time.Second },
		"queue":       func(c *Config) { c.Queue.MaxLength = 129 },
		"script":      func(c *Config) { c.Script.TenantWait = 2 * time.Second },
		"breaker":     func(c *Config) { c.Scheduler.Breaker.Failures = 0 },
		"entries":     func(c *Config) { c.ProductCache.CompiledMaxEntries = 0 },
		"negative":    func(c *Config) { c.ProductCache.NegativeTTL = time.Minute },
		"resend":      func(c *Config) { c.Resend.Batch = 0 },
		"finalize":    func(c *Config) { c.Finalize.RedispatchRate = 0 },
		"register":    func(c *Config) { c.TimerRegister.RetryRatePerTenant = 9 },
		"rebuild":     func(c *Config) { c.QueueRebuild.DevicesPerSecond = 0 },
		"stats":       func(c *Config) { c.Stats.Interval = 0 },
		"retention":   func(c *Config) { c.Retention = time.Hour },
	} {
		t.Run(name, func(t *testing.T) {
			c := cfg
			change(&c)
			require.Error(t, c.Validate())
		})
	}
}
