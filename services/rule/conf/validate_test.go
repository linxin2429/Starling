package conf

import (
	"crypto/rand"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	base "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func freshConfig(t *testing.T, unit string) Config {
	t.Helper()
	c := DefaultConfig()
	c.Units = unit
	c.DB.DSN = "postgres://app@localhost/rule"
	c.NATS.Servers = []string{"nats://localhost:4222"}
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	raw, err := key.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = ServiceTokenConfig{Active: "unit", Keys: map[string]ServiceKey{"unit": {PrivateKey: string(raw)}}}
	if unit == "sink" {
		c.NATS.User = c.Identity()
		c.Sink.Tenants = []string{idgen.NewString()}
		c.Cache = nil
		return c
	}
	c.DBPlatform.DSN = "postgres://platform@localhost/rule"
	c.DEKDB.DSN = c.DB.DSN
	c.Cache.Addrs = []string{"localhost:6379"}
	c.Latest.ProofEpoch = idgen.NewString()
	c.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	c.Pagination.Key = rand.Text() + rand.Text()
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{}
	for _, service := range []string{"apigw", "notify"} {
		signer, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(signer.Public().Key)
		require.NoError(t, err)
		types := []string{"user", "app"}
		if service == "notify" {
			types = []string{"service"}
		}
		c.PrincipalToken.Keys[signer.ID] = authn.VerifierKeyConfig{Service: service, PrincipalTypes: types, PublicKey: string(pub)}
	}
	c.Internal.Callers = map[string][]string{
		"notify":            {"rule:notification:check"},
		"alarm":             {"rule:managedRule:read"},
		"rule-sink-default": {"rule:sink:authorizeAttempt"},
		"command":           {"rule:commandDispatch:authorize"},
		"script":            {"rule:ruleScript:resolve"},
	}
	return c
}

func TestEvalValidation(t *testing.T) {
	c := freshConfig(t, "eval")
	require.Equal(t, Name, c.Identity())
	require.False(t, c.IsProd())
	require.NoError(t, c.Validate())
	for name, breakConfig := range map[string]func(*Config){
		"invalid_unit":   func(c *Config) { c.Units = "hybrid" },
		"platform":       func(c *Config) { c.DB.AllowPlatform = true },
		"migration":      func(c *Config) { c.Migrate.Password = rand.Text() },
		"duplicate_pool": func(c *Config) { c.DBPlatform.DSN = c.DB.DSN },
		"platform_key":   func(c *Config) { c.DEKDB.AllowPlatform = true },
		"epoch":          func(c *Config) { c.Latest.ProofEpoch = "0" },
		"cache":          func(c *Config) { c.Cache = nil },
		"signer":         func(c *Config) { c.ServiceToken.Active = "missing" },
		"kid":            func(c *Config) { c.ServiceToken.Keys["x:y"] = c.ServiceToken.Keys["unit"] },
		"timeout":        func(c *Config) { c.Alarm.Timeout = 0 },
		"attempts":       func(c *Config) { c.Scheduler.MaxAttempts = 4 },
		"script":         func(c *Config) { c.Script.Pools["r1"] = c.Script.Pools["r0"] },
		"ttl":            func(c *Config) { c.PrincipalToken.TTL = 2 * time.Minute },
		"service":        func(c *Config) { delete(c.Internal.Callers, "notify") },
		"caller":         func(c *Config) { c.Internal.Callers["other"] = []string{"rule:sink:authorizeAttempt"} },
		"group":          func(c *Config) { c.Internal.Callers["rule-sink-*"] = []string{"rule:sink:authorizeAttempt"} },
		"cross_role":     func(c *Config) { c.Internal.Callers["script"] = []string{"rule:notification:check"} },
		"public_key":     func(c *Config) { c.PrincipalToken.Keys = nil },
		"forward":        func(c *Config) { c.PrincipalToken.TrustedClientInfoIssuers = []string{"alarm"} },
	} {
		t.Run(name, func(t *testing.T) { c := freshConfig(t, "eval"); breakConfig(&c); require.Error(t, c.Validate()) })
	}
}

func TestExternalValidation(t *testing.T) {
	c := freshConfig(t, "sink")
	require.Equal(t, "rule-sink-default", c.Identity())
	require.NoError(t, c.Validate())
	for name, breakConfig := range map[string]func(*Config){
		"db":      func(c *Config) { c.DBPlatform.DSN = "postgres://platform@localhost/rule" },
		"dek":     func(c *Config) { c.DEKDB.Password = rand.Text() },
		"purge":   func(c *Config) { c.Purge.DB.Password = rand.Text() },
		"transit": func(c *Config) { c.KMS.Transit.TokenFile = "./secret-file" },
		"local":   func(c *Config) { c.KMS.Local.Keys = rand.Text() },
		"page":    func(c *Config) { c.Pagination.PreviousKey = rand.Text() },
		"cache":   func(c *Config) { c.Cache = DefaultConfig().Cache; c.Cache.Password = rand.Text() },
		"nats":    func(c *Config) { c.NATS.User = "rule-eval" },
		"target":  func(c *Config) { c.Rule.Target = "" },
		"timeout": func(c *Config) { c.Rule.Timeout = time.Second + 1 },
		"attempt": func(c *Config) { c.Rule.MaxAttempts++ },
	} {
		t.Run(name, func(t *testing.T) { c := freshConfig(t, "sink"); breakConfig(&c); require.Error(t, c.Validate()) })
	}
}

func useEnv(vars ...string) base.Option { return base.WithEnviron(func() []string { return vars }) }

func TestLoadCredentials(t *testing.T) {
	missing := t.TempDir() + "/no-credentials.yaml"
	env := useEnv("IOT_RULE_MIGRATE__DSN=postgres://migrator@localhost/rule", "IOT_RULE_SERVICE_TOKEN__KEYS__ACTIVE__PRIVATE_KEY_FILE="+missing)
	m, err := LoadMigration(missing, env)
	require.NoError(t, err)
	require.False(t, m.IsProd())
	require.Equal(t, "rule_app", m.Migrate.AppRole)
	m.Migrate.PlatformRole = m.Migrate.AppRole
	require.Error(t, m.Validate())
	_, err = LoadConfig(missing, env)
	require.Error(t, err)
	_, err = LoadMigration(missing, useEnv("IOT_RULE_MIGRATE__SINK_ROLE=bad-role"))
	require.Error(t, err)
	_, err = LoadConfig(missing, useEnv("IOT_RULE_UNITS_FILE="+missing))
	require.Error(t, err)
	sink := freshConfig(t, "sink")
	c, err := LoadConfig(missing, useEnv(
		"IOT_RULE_UNITS=sink",
		"IOT_RULE_DB__DSN="+sink.DB.DSN,
		"IOT_RULE_SINK__BINDINGS=default="+sink.Sink.Tenants[0],
		"IOT_RULE_NATS__SERVERS=nats://localhost:4222",
		"IOT_RULE_NATS__USER="+sink.Identity(),
		"IOT_RULE_SERVICE_TOKEN__ACTIVE=unit",
		"IOT_RULE_SERVICE_TOKEN__KEYS__UNIT__PRIVATE_KEY="+sink.ServiceToken.Keys["unit"].PrivateKey,
	))
	require.NoError(t, err)
	require.Nil(t, c.Cache)
	require.Equal(t, sink.Identity(), c.Identity())
}
