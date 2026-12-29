package conf

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
)

const localFile = "../../../configs/scheduler.yaml"

func localConfig(t *testing.T) Config {
	t.Helper()
	inputs := make([]string, 1, 6)
	inputs[0] = EnvPrefix + "PAGINATION__KEY=" + strings.Repeat("x", 32)
	for _, key := range []string{"PROCESSORDEV1", "COMMANDDEV1", "RULEDEV1", "ALARMDEV1", "DATADEV1"} {
		signing, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(signing.Public().Key)
		require.NoError(t, err)
		inputs = append(inputs, EnvPrefix+"PRINCIPAL_TOKEN__KEYS__"+key+"__PUBLIC_KEY="+string(pub))
	}
	c, err := LoadConfig(localFile, pkgconf.WithEnviron(func() []string { return inputs }))
	require.NoError(t, err)
	return c
}

func TestConfiguration(t *testing.T) {
	t.Parallel()
	d := DefaultConfig()
	require.Error(t, d.Validate())
	require.Equal(t, "scheduler", d.App.Name)
	assert.Equal(t, int32(20), d.DB.MaxConns)
	assert.Equal(t, int32(8), d.DBPlatform.MaxConns)
	assert.Equal(t, "scheduler", d.NATS.User)
	assert.Equal(t, "scheduler", d.Cache.Username)
	assert.Equal(t, []string{PermSchedule, PermCancel}, d.Internal.Callers["processor"])
	assert.Equal(t, []string{PermSchedule, PermCancel}, d.Internal.Callers["command"])
	assert.Equal(t, 8, d.Register.TenantParallelism)
	assert.Equal(t, DispatchConfig{BatchSize: 500, Concurrency: 8, PublishTimeout: 5 * time.Second}, d.Dispatch)
	assert.Equal(t, int64(1_000_000), d.Quota.PendingPerTenant)
	assert.Equal(t, int64(1000), d.Quota.CronPerTenant)
	assert.False(t, d.Cron.Enabled)
	assert.False(t, d.Cron.SystemChecksEnabled)
	c := localConfig(t)
	assert.False(t, c.IsProd())
	assert.True(t, c.Cron.Enabled)
	assert.True(t, c.Cron.SystemChecksEnabled)
	assert.Equal(t, []string{PermUpsertCron, PermDisableCron, PermReadCron}, c.Internal.Callers["data"])
	assert.Equal(t, "command", c.PrincipalToken.Keys["commanddev1"].Service)
	assert.Equal(t, "processor", c.PrincipalToken.Keys["processordev1"].Service)
	assert.Equal(t, []string{"valkey:6379"}, c.Cache.Addrs)
	_, err := LoadConfig(localFile, pkgconf.WithEnviron(func() []string { return nil }))
	require.Error(t, err)
	c.App.Env = app.EnvProd
	assert.True(t, c.IsProd())
	c.Quota.PendingPerTenant = 3_000_000
	c.Dispatch = DispatchConfig{BatchSize: 1000, Concurrency: 4, PublishTimeout: time.Second}
	c.Register.TenantParallelism = 16
	c.DB.MaxConns = 32
	require.NoError(t, c.Validate())
}

func TestIntentPermissionRequiresExplicitGrant(t *testing.T) {
	t.Parallel()
	c := localConfig(t)
	for _, cfg := range []Config{DefaultConfig(), c} {
		for caller, permissions := range cfg.Internal.Callers {
			require.NotContains(t, permissions, PermScheduleIntents, caller)
		}
	}
	for _, caller := range []string{"processor", "command", "rule", "alarm"} {
		c.Internal.Callers[caller] = []string{PermScheduleIntents}
		require.NoError(t, c.Validate(), caller)
	}
	c.Internal.Callers["data"] = []string{PermScheduleIntents}
	require.ErrorContains(t, c.Validate(), "internal.callers.data")
}

func TestValidation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		change func(c *Config)
	}{
		{"invalid_system_revision", func(c *Config) { c.Cron.SystemChecksRevision = 0 }},
		{"listen", func(c *Config) { c.GRPC.Addr = "" }},
		{"instance", func(c *Config) { c.App.InstanceID = "" }},
		{"platform", func(c *Config) { c.DBPlatform.AllowPlatform = false }},
		{"app_platform", func(c *Config) { c.DB.AllowPlatform = true }},
		{"missing_key", func(c *Config) { delete(c.PrincipalToken.Keys, "commanddev1") }},
		{"invalid_signer", func(c *Config) {
			k := c.PrincipalToken.Keys["commanddev1"]
			k.Service = "a.*"
			c.PrincipalToken.Keys["commanddev1"] = k
		}},
		{"invalid_type", func(c *Config) {
			k := c.PrincipalToken.Keys["commanddev1"]
			k.PrincipalTypes = []string{"user"}
			c.PrincipalToken.Keys["commanddev1"] = k
		}},
		{"invalid_public_key", func(c *Config) {
			k := c.PrincipalToken.Keys["commanddev1"]
			k.PublicKey = ""
			c.PrincipalToken.Keys["commanddev1"] = k
		}},
		{"permission", func(c *Config) { c.Internal.Callers["command"] = []string{"scheduler:timer:*"} }},
		{"unknown_caller", func(c *Config) { c.Internal.Callers["unknown"] = []string{PermSchedule} }},
		{"issuer", func(c *Config) { c.PrincipalToken.Issuer = "" }},
		{"audience", func(c *Config) { c.PrincipalToken.Audience = "invalid" }},
		{"ttl", func(c *Config) { c.PrincipalToken.TTL = time.Minute + 1 }},
		{"leeway", func(c *Config) { c.PrincipalToken.Leeway = -1 }},
		{"invalid_cron", func(c *Config) { c.Quota.CronPerTenant = 0 }},
		{"cron_quota_large", func(c *Config) { c.Quota.CronPerTenant = 1_000_001 }},
		{"cron_to_alarm", func(c *Config) { c.Internal.Callers["alarm"] = []string{PermReadCron} }},
		{"timer_to_data", func(c *Config) { c.Internal.Callers["data"] = []string{PermSchedule} }},
		{"unknown_key", func(c *Config) {
			key := c.PrincipalToken.Keys["ruledev1"]
			key.Service = "notify"
			c.PrincipalToken.Keys["ruledev1"] = key
		}},
		{"no_pagination", func(c *Config) { c.Cron.Enabled = false; c.Pagination.Key = "" }},
		{"weak_pagination", func(c *Config) { c.Pagination.Key = "short" }},
		{"weak_previous", func(c *Config) { c.Pagination.PreviousKey = "short" }},
		{"reserved", func(c *Config) { c.NATS.AsyncMaxPending = 4063 }},
		{"quota_zero", func(c *Config) { c.Quota.PendingPerTenant = 0 }},
		{"quota_large", func(c *Config) { c.Quota.PendingPerTenant = 3_000_001 }},
		{"register_zero", func(c *Config) { c.Register.TenantParallelism = 0 }},
		{"register_large", func(c *Config) { c.Register.TenantParallelism = 17; c.DB.MaxConns = 100 }},
		{"register_too_many", func(c *Config) { c.DB.MaxConns = 15 }},
		{"batch_zero", func(c *Config) { c.Dispatch.BatchSize = 0 }},
		{"batch_large", func(c *Config) { c.Dispatch.BatchSize = 1001 }},
		{"parallel_zero", func(c *Config) { c.Dispatch.Concurrency = 0 }},
		{"parallel_overflow", func(c *Config) { c.Dispatch.Concurrency = math.MaxInt }},
		{"too_many_messages", func(c *Config) { c.NATS.AsyncMaxPending = 3999 }},
		{"publish_zero", func(c *Config) { c.Dispatch.PublishTimeout = 0 }},
		{"publish_exceeds_ttl", func(c *Config) { c.Dispatch.PublishTimeout = c.Leader.TTL }},
		{"cache_read", func(c *Config) { c.Cache.ReadTimeout = time.Second }},
		{"cache_write", func(c *Config) { c.Cache.WriteTimeout = 0 }},
		{"cache_retries", func(c *Config) { c.Cache.MaxRetries = 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := localConfig(t)
			tc.change(&c)
			require.Error(t, c.Validate())
		})
	}
}

func TestMigrationConfig(t *testing.T) {
	t.Parallel()
	c, err := LoadMigration(localFile, pkgconf.WithEnviron(func() []string {
		return []string{
			EnvPrefix + "NATS__PASSWORD_FILE=absent",
			EnvPrefix + "DB_PLATFORM__PASSWORD_FILE=absent",
		}
	}))
	require.NoError(t, err)
	assert.False(t, c.IsProd())
	assert.Equal(t, "scheduler_platform", c.Migrate.PlatformRole)
	assert.Equal(t, "scheduler_app", c.Migrate.AppRole)
	assert.Contains(t, c.Migrate.DSN, "scheduler_migrator")
	c.Migrate.AppRole = c.Migrate.PlatformRole
	require.Error(t, c.Validate())
	_, err = LoadMigration(localFile, pkgconf.WithEnviron(func() []string { return []string{EnvPrefix + "MIGRATE__APP_ROLE=bad-role"} }))
	require.Error(t, err)
}

func TestDevelopmentFingerprints(t *testing.T) {
	t.Parallel()
	entries, err := os.ReadFile("../../../deploy/compose/.env.example")
	require.NoError(t, err)
	required := map[string]bool{
		"IOT_PG_APP_PASSWORD": true, "IOT_PG_MIGRATOR_PASSWORD": true,
		"IOT_PG_PLATFORM_PASSWORD": true, "IOT_VALKEY_SCHEDULER_PASSWORD": true,
	}
	for row := range strings.SplitSeq(string(entries), "\n") {
		key, value, ok := strings.Cut(row, "=")
		if !ok || !required[key] {
			continue
		}
		fp := sha256.Sum256([]byte(value))
		assert.Contains(t, SecretPolicy().DenySHA256, hex.EncodeToString(fp[:]), key)
		delete(required, key)
	}
	assert.Empty(t, required)
}
