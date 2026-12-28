package conf

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

func runtimeEnv(t *testing.T) []string {
	t.Helper()
	sign, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	private, err := sign.MarshalPEM()
	require.NoError(t, err)
	env := make([]string, 0, 24)
	env = append(env,
		"IOT_ALARM_APP__ENV=test",
		"IOT_ALARM_DB__DSN=postgres://app@localhost/db",
		"IOT_ALARM_DB_PLATFORM__DSN=postgres://platform@localhost/db",
		"IOT_ALARM_DEK_DB__DSN=postgres://dek@localhost/db",
		"IOT_ALARM_NATS__SERVERS=nats://localhost:4222",
		"IOT_ALARM_NATS__PASSWORD="+idgen.NewString(),
		"IOT_ALARM_SERVICE_TOKEN__ACTIVE=alarm1",
		"IOT_ALARM_SERVICE_TOKEN__KEYS__ALARM1__PRIVATE_KEY="+string(private),
		"IOT_ALARM_PAGINATION__KEY="+idgen.NewString(),
		"IOT_ALARM_OSS__ENDPOINT=http://localhost:8333",
		"IOT_ALARM_OSS__ACCESS_KEY="+idgen.NewString(),
		"IOT_ALARM_OSS__SECRET_KEY="+idgen.NewString(),
		"IOT_ALARM_KMS__LOCAL__PRIMARY=1",
		"IOT_ALARM_KMS__LOCAL__KEYS="+crypto.FormatKeyringEntry(1, crypto.GenerateKey()),
	)
	for _, svc := range []string{"apigw", "rule", "notify"} {
		key, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
		require.NoError(t, err)
		prefix := "IOT_ALARM_PRINCIPAL_TOKEN__KEYS__" + strings.ToUpper(svc) + "1__"
		types := "service"
		if svc == "apigw" {
			types = "app,user"
		}
		env = append(env, prefix+"PUBLIC_KEY="+string(pub), prefix+"SERVICE="+svc, prefix+"PRINCIPAL_TYPES="+types)
	}
	return env
}

func TestLoad(t *testing.T) {
	env := runtimeEnv(t)
	get := pkgconf.WithEnviron(func() []string { return env })
	c, err := LoadConfig("", get)
	require.NoError(t, err)
	require.False(t, c.IsProd())
	require.Zero(t, c.Features)
	require.Equal(t, int32(24), c.DB.MaxConns)
	require.Equal(t, 120*time.Second, c.App.Shutdown.Timeout)
	require.Len(t, c.PrincipalToken.Keys, 3)
	env = append(env, "IOT_ALARM_APP__ENV=prod")
	_, err = LoadConfig("", get)
	require.Error(t, err)
	env = append(env[:0],
		"IOT_ALARM_APP__ENV=test",
		"IOT_ALARM_MIGRATE__DSN=postgres://migrator@localhost/db",
		"IOT_ALARM_DB__PASSWORD_FILE=missing-app-file",
	)
	m, err := LoadMigration("", get)
	require.NoError(t, err)
	require.False(t, m.IsProd())
	require.Equal(t, "alarm_platform", m.Migrate.PlatformRole)
	env = append(env, "IOT_ALARM_MIGRATE__PLATFORM_ROLE=alarm_app")
	_, err = LoadMigration("", get)
	require.Error(t, err)
}

func TestLimits(t *testing.T) {
	env := runtimeEnv(t)
	for name, change := range map[string]func(*Config){
		"mixed pool": func(c *Config) { c.DEKDB.AllowPlatform = true },
		"budget":     func(c *Config) { c.DB.MaxConns = 23 },
		"grace":      func(c *Config) { c.App.Shutdown.Timeout = 119 * time.Second },
		"dek":        func(c *Config) { c.Envelope.LoadTimeout = 0 },
		"server":     func(c *Config) { c.GRPC.GracefulTimeout = 0 },
		"retry":      func(c *Config) { c.Rule.MaxAttempts = 2 },
		"token":      func(c *Config) { c.PrincipalToken.TTL = 2 * time.Minute },
		"verifier":   func(c *Config) { c.PrincipalToken.Keys = nil },
		"signer":     func(c *Config) { c.ServiceToken.Active = "" },
		"rotation":   func(c *Config) { c.Pagination.PreviousKey = "x" },
		"bad issuer": func(c *Config) {
			k := c.PrincipalToken.Keys["rule1"]
			k.PrincipalTypes = []string{"user"}
			c.PrincipalToken.Keys["rule1"] = k
		},
		"unknown issuer": func(c *Config) {
			k := c.PrincipalToken.Keys["rule1"]
			k.Service = "unknown"
			c.PrincipalToken.Keys["rule1"] = k
		},
		"gateway missing": func(c *Config) { delete(c.PrincipalToken.Keys, "apigw1") },
		"unknown caller":  func(c *Config) { c.Internal.Callers["unknown"] = []string{"alarm:signal:read"} },
		"cross caller":    func(c *Config) { c.Internal.Callers["notify"] = []string{"alarm:signal:read"} },
		"stale grant":     func(c *Config) { c.Grant.MaxAge = 6 * time.Second },
		"slow dispatch":   func(c *Config) { c.Grant.DispatchTTL = 2 * time.Second },
		"timer":           func(c *Config) { c.Timer.BatchSize = 501 },
		"signal":          func(c *Config) { c.Signal.MaxBytes++ },
		"gap":             func(c *Config) { c.Signal.MaxGapPerKey++ },
		"storm":           func(c *Config) { c.Storm.Window++ },
		"retention":       func(c *Config) { c.Retention.Schedule = 89 },
		"repair":          func(c *Config) { c.Repairs = []biz.Repair{{}} },
		"repair cap":      func(c *Config) { c.Repairs = make([]biz.Repair, 65) },
	} {
		t.Run(name, func(t *testing.T) {
			c, err := LoadConfig("", pkgconf.WithEnviron(func() []string { return env }))
			require.NoError(t, err)
			change(&c)
			require.Error(t, c.Validate())
		})
	}
}
