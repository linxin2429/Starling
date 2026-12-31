package conf

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
)

const (
	controlYAML = "../../../configs/notify.yaml"
	egressYAML  = "../../../configs/notify-egress.yaml"
)

func environment(values map[string]string) pkgconf.Option {
	return pkgconf.WithEnviron(func() []string {
		out := make([]string, 0, len(values))
		for k, v := range values {
			out = append(out, EnvPrefix+k+"="+v)
		}
		return out
	})
}

func runtimeEnv(t *testing.T, units string) map[string]string {
	t.Helper()
	dir := t.TempDir()
	vars := map[string]string{"UNITS": units}
	secret := func(key, value string) {
		t.Helper()
		path := filepath.Join(dir, strings.ToLower(key))
		require.NoError(t, os.WriteFile(path, []byte(value), 0o600))
		vars[key+"_FILE"] = path
	}
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	private, err := k.MarshalPEM()
	require.NoError(t, err)
	if units == "egress" {
		secret("SERVICE_TOKEN__KEYS__NOTIFYEGRESSDEV1__PRIVATE_KEY", string(private))
		return vars
	}
	secret("SERVICE_TOKEN__KEYS__NOTIFYDEV1__PRIVATE_KEY", string(private))
	for _, name := range []string{"APIGWDEV1", "RULEDEV1", "ALARMDEV1", "NOTIFYEGRESSDEV1"} {
		key, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		public, err := authn.MarshalPublicKeyPEM(key.Public().Key)
		require.NoError(t, err)
		secret("PRINCIPAL_TOKEN__KEYS__"+name+"__PUBLIC_KEY", string(public))
	}
	for _, key := range []string{
		"DB__PASSWORD", "DEK_DB__PASSWORD", "DB_PLATFORM__PASSWORD",
		"NATS__PASSWORD", "PAGINATION__KEY", "PII_HMAC_KEY",
	} {
		secret(key, rand.Text()+rand.Text())
	}
	secret("KMS__LOCAL__KEYS", crypto.FormatKeyringEntry(1, crypto.GenerateKey()))
	return vars
}

func TestDeployedControlAndRollout(t *testing.T) {
	env := runtimeEnv(t, "api")
	cfg, err := LoadConfig(controlYAML, environment(env))
	require.NoError(t, err)
	require.Equal(t, Name, cfg.Identity())
	require.Equal(t, Name, cfg.NATS.Name)
	require.False(t, cfg.IsProd())
	require.False(t, cfg.StrictSecrets())
	tenant := idgen.New()
	gate, err := cfg.Rollout.Compile(cfg.App.Env)
	require.NoError(t, err)
	require.False(t, gate.Internal(tenant))
	require.False(t, gate.External(tenant))
	env["ROLLOUT__INTERNAL"] = tenant.String()
	env["DELIVERY__AUTO_ATTEMPTS"] = "1"
	env["DELIVERY__MANUAL_ATTEMPTS"] = "0"
	cfg, err = LoadConfig(controlYAML, environment(env))
	require.NoError(t, err)
	require.Equal(t, 1, cfg.Delivery.AutoAttempts)
	require.Zero(t, cfg.Delivery.ManualAttempts)
	gate, err = cfg.Rollout.Compile(cfg.App.Env)
	require.NoError(t, err)
	require.True(t, gate.Internal(tenant))
	require.False(t, gate.Internal(idgen.New()))
	require.False(t, gate.External(tenant))
	env["ROLLOUT__EXTERNAL"] = idgen.NewString()
	_, err = LoadConfig(controlYAML, environment(env))
	require.Error(t, err)
	env["ROLLOUT__INTERNAL"] = "*"
	env["APP__ENV"] = "staging"
	require.Error(t, cfg.Rollout.Validate("unknown"))
	_, err = LoadConfig(controlYAML, environment(env))
	require.Error(t, err)
}

func TestRefuseAmbiguousRoles(t *testing.T) {
	base, err := LoadConfig(controlYAML, environment(runtimeEnv(t, "api")))
	require.NoError(t, err)
	for i, change := range []func(*Config){
		func(c *Config) { c.Units = "api,egress" },
		func(c *Config) { c.Migrate.Password = rand.Text() },
		func(c *Config) { c.Migrate.DSN = "postgres://user:" + rand.Text() + "@db.invalid/db" },
		func(c *Config) { c.PIIHMACKey = c.Pagination.Key },
		func(c *Config) { c.PIIHMACPreviousKey = c.PIIHMACKey },
		func(c *Config) { c.PIIHMACPreviousKey = c.Pagination.Key },
		func(c *Config) { c.Pagination.PreviousKey = c.PIIHMACKey },
		func(c *Config) { c.NATS.User = "other" },
		func(c *Config) { c.GRPC.Addr = c.App.Admin.Addr },
		func(c *Config) { c.GRPC.Addr = "" },
		func(c *Config) { c.Outbox.InboxRetention = time.Hour },
		func(c *Config) { c.DB.AllowPlatform = true },
		func(c *Config) { c.DEKDB.DSN = "" },
		func(c *Config) { c.DBPlatform.DSN = c.DB.DSN },
		func(c *Config) { c.Internal.Callers = map[string][]string{"apigw": {"notify:routeSnapshot:read"}} },
		func(c *Config) { c.Internal.Callers = map[string][]string{"alarm": {"notify:dispatch:arm"}} },
		func(c *Config) { c.PrincipalToken.Keys = nil },
		func(c *Config) { c.PrincipalToken.TrustedClientInfoIssuers = []string{"rule"} },
		func(c *Config) { c.PrincipalToken.TTL = time.Minute + 1 },
		func(c *Config) { c.ServiceToken.Active = "other" },
		func(c *Config) { c.ServiceToken.Keys = map[string]ServiceKey{"BAD": {PrivateKey: rand.Text()}} },
		func(c *Config) {
			c.ServiceToken.Keys = map[string]ServiceKey{c.ServiceToken.Active: {PrivateKey: rand.Text()}}
		},
		func(c *Config) { c.IAM.MaxAttempts = 2 },
		func(c *Config) { c.Worker.Parallel = 33 },
		func(c *Config) { c.App.Env = app.EnvProd; c.Rollout.Internal = "*" },
	} {
		bad := base
		change(&bad)
		require.Error(t, bad.Validate(), "case %d", i)
	}
	invalid := base.PrincipalToken.Keys["ruledev1"]
	invalid.PrincipalTypes = []string{"user"}
	base.PrincipalToken.Keys["ruledev1"] = invalid
	require.Error(t, base.validateAccess())
}

func TestIsolatedUnitConfig(t *testing.T) {
	env := runtimeEnv(t, "egress")
	c, err := LoadConfig(egressYAML, environment(env))
	require.NoError(t, err)
	require.Equal(t, "notify-egress", c.App.Name)
	require.Empty(t, c.NATS.Servers)
	require.Empty(t, c.Egress.Targets)
	env["PURGE__DB__PASSWORD"] = rand.Text()
	_, err = LoadConfig(egressYAML, environment(env))
	require.ErrorContains(t, err, "出站单元不能访问数据库")
	delete(env, "PURGE__DB__PASSWORD")
	for _, change := range []func(*Config){
		func(c *Config) { c.DB.Password = rand.Text() },
		func(c *Config) { c.NATS.Token = rand.Text() },
		func(c *Config) { c.KMS.Local.Keys = rand.Text() },
		func(c *Config) { c.PIIHMACKey = rand.Text() },
		func(c *Config) { c.Notify.Timeout = 0 },
	} {
		bad := c
		change(&bad)
		require.Error(t, bad.Validate())
	}
	env["ROLLOUT__EXTERNAL"] = "*"
	_, err = LoadConfig(egressYAML, environment(env))
	require.Error(t, err)
}

func TestMigrationConfig(t *testing.T) {
	file := filepath.Join(t.TempDir(), "database")
	require.NoError(t, os.WriteFile(file, []byte(rand.Text()+rand.Text()), 0o600))
	vars := map[string]string{"MIGRATE__PASSWORD_FILE": file, "NATS__PASSWORD_FILE": file + "-absent"}
	m, err := LoadMigration(controlYAML, environment(vars))
	require.NoError(t, err)
	require.False(t, m.IsProd())
	require.False(t, m.StrictSecrets())
	require.NotEmpty(t, m.Migrate.Password)
	original := m.Migrate
	m.Migrate.DSN = "postgres://notify_app@db.invalid/iot_notify"
	require.Error(t, m.Validate())
	m.Migrate = original
	m.Migrate.AppRole = m.Migrate.PlatformRole
	require.Error(t, m.Validate())
	m.Migrate = original
	m.Migrate.DSN = ""
	require.Error(t, m.Validate())
	vars["MIGRATE__PASSWORD_FILE"] = file + "-missing"
	_, err = LoadMigration(controlYAML, environment(vars))
	require.Error(t, err)
	prod := DefaultConfig().Migration()
	prod.App.Env = app.EnvProd
	require.True(t, prod.IsProd())
	require.True(t, prod.StrictSecrets())
}
