package conf

import (
	"crypto/sha256"
	"encoding/pem"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/conf"
)

const localConfig = "../../../configs/ota.yaml"

func pair(t *testing.T) Key {
	t.Helper()
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	private, err := k.MarshalPEM()
	require.NoError(t, err)
	public, err := authn.MarshalPublicKeyPEM(k.Public().Key)
	require.NoError(t, err)
	return Key{PrivateKey: string(private), PublicKey: string(public)}
}

func TestEnvironment(t *testing.T) {
	dir := t.TempDir()
	signer, caller := pair(t), pair(t)
	var vars []string
	for name, v := range map[string]string{
		"SIGNING__KEYS__OTA202601__PRIVATE_KEY":     signer.PrivateKey,
		"SIGNING__KEYS__OTA202601__PUBLIC_KEY":      signer.PublicKey,
		"SERVICE_TOKEN__KEYS__OTADEV1__PRIVATE_KEY": caller.PrivateKey,
		"NATS__PASSWORD":        "dev-nats-ota",
		"DB__PASSWORD":          "dev-pg-app",
		"DB_PLATFORM__PASSWORD": "dev-pg-platform",
		"PURGE__DB__PASSWORD":   "dev-pg-purge",
	} {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, []byte(v), 0o600))
		vars = append(vars, EnvPrefix+name+"_FILE="+path)
	}
	vars = append(vars, EnvPrefix+"MIGRATE__PASSWORD_FILE=/missing/secret")
	source := conf.WithEnviron(func() []string { return vars })
	cfg, err := LoadConfig(localConfig, source)
	require.NoError(t, err)
	require.EqualValues(t, 16, cfg.DB.MaxConns)
	require.EqualValues(t, 2, cfg.DBPlatform.MaxConns)
	require.Equal(t, "ota", cfg.NATS.User)
	require.Equal(t, "dev-pg-purge", cfg.Purge.DB.Password)
	require.Equal(t, "ota202601", cfg.Signing.Active)
	require.Equal(t, "otadev1", cfg.ServiceToken.Active)
	require.Equal(t, strings.TrimSpace(signer.PrivateKey), cfg.Signing.Keys[cfg.Signing.Active].PrivateKey)

	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.TrimSpace(signer.PrivateKey))))
	vars = append(vars, EnvPrefix+"APP__DEV_SECRET_SHA256="+digest, "")
	for _, environment := range []string{"prod", "staging"} {
		vars[len(vars)-1] = EnvPrefix + "APP__ENV=" + environment
		_, err = LoadConfig(localConfig, source)
		require.ErrorContains(t, err, "signing.keys.ota202601.private_key")
		for _, name := range []string{"nats.password", "db.password", "db_platform.password", "purge.db.password"} {
			require.ErrorContains(t, err, name)
		}
		require.NotContains(t, err.Error(), signer.PrivateKey)
	}
}

func TestInvalidConfiguration(t *testing.T) {
	signer, caller := pair(t), pair(t)
	env := conf.WithEnviron(func() []string {
		return []string{
			EnvPrefix + "SIGNING__KEYS__OTA202601__PRIVATE_KEY=" + signer.PrivateKey,
			EnvPrefix + "SERVICE_TOKEN__KEYS__OTADEV1__PRIVATE_KEY=" + caller.PrivateKey,
			EnvPrefix + "NATS__PASSWORD=dev-nats-ota",
		}
	})
	for name, mutate := range map[string]func(*Config){
		"只含公钥的当前密钥": func(c *Config) { c.Signing.Keys[c.Signing.Active] = Key{PublicKey: signer.PublicKey} },
		"kid 非法":    func(c *Config) { c.Signing.Keys["BAD!"] = signer },
		"公私钥不配对": func(c *Config) {
			c.Signing.Keys[c.Signing.Active] = Key{PublicKey: caller.PublicKey, PrivateKey: signer.PrivateKey}
		},
		"私钥格式": func(c *Config) { c.Signing.Keys["bad"] = Key{PrivateKey: signer.PublicKey} },
		"公钥格式": func(c *Config) {
			c.Signing.Keys["bad"] = Key{PublicKey: signer.PrivateKey, PrivateKey: signer.PrivateKey}
		},
		"密钥复用":  func(c *Config) { c.ServiceToken.Keys[c.ServiceToken.Active] = signer },
		"平台模式":  func(c *Config) { c.DB.AllowPlatform = true },
		"无口令":   func(c *Config) { c.NATS.Password = "" },
		"启用收件箱": func(c *Config) { c.Outbox.InboxRetention = 0 },
	} {
		t.Run(name, func(t *testing.T) {
			c, err := LoadConfig(localConfig, env)
			require.NoError(t, err)
			c.Signing.Keys["next"] = Key{PublicKey: pair(t).PublicKey}
			require.NoError(t, c.Validate())
			mutate(&c)
			require.Error(t, c.Validate())
		})
	}
}

func TestPublishedDevelopmentKey(t *testing.T) {
	published := pair(t).PublicKey
	der, _ := pem.Decode([]byte(published))
	require.NotNil(t, der)
	for _, environment := range []string{"prod", "staging"} {
		vars := []string{
			EnvPrefix + "APP__ENV=" + environment,
			EnvPrefix + "NATS__PASSWORD=" + fmt.Sprintf("%x", sha256.Sum256([]byte(pair(t).PublicKey))),
			EnvPrefix + "SERVICE_TOKEN__KEYS__OTADEV1__PRIVATE_KEY=" + pair(t).PrivateKey,
			EnvPrefix + "SIGNING__KEYS__OTA202601__PRIVATE_KEY=" + pair(t).PrivateKey,
			EnvPrefix + "SIGNING__KEYS__OLD__PUBLIC_KEY=" + published,
			EnvPrefix + "APP__DEV_SECRET_SHA256=" + fmt.Sprintf("%x", sha256.Sum256(der.Bytes)),
		}
		source := conf.WithEnviron(func() []string { return vars })
		_, err := LoadConfig(localConfig, source)
		require.ErrorContains(t, err, "signing.keys.old.public_key")
		// 确认其余凭据在相同环境下有效。
		vars = vars[:len(vars)-1]
		_, err = LoadConfig(localConfig, source)
		require.NoError(t, err)
	}
}

func TestMigration(t *testing.T) {
	vars := make([]string, 1, 3)
	vars[0] = EnvPrefix + "NATS__PASSWORD_FILE=/missing/secret"
	source := conf.WithEnviron(func() []string { return vars })
	m, err := LoadMigration(localConfig, source)
	require.NoError(t, err)
	require.Equal(t, "ota_app", m.Migrate.AppRole)
	require.Equal(t, "ota_platform", m.Migrate.PlatformRole)
	m.Migrate.PlatformRole = m.Migrate.AppRole
	require.Error(t, m.Validate())
	vars = append(vars, EnvPrefix+"APP__ENV=prod", EnvPrefix+"MIGRATE__PASSWORD=dev-pg-migrator")
	_, err = LoadMigration(localConfig, source)
	require.ErrorContains(t, err, "migrate.password")
}
