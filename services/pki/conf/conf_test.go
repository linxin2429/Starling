package conf

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
)

// validConfig 返回能通过校验的开发配置。
func validConfig(t *testing.T) Config {
	t.Helper()
	c := DefaultConfig()
	c.DB.DSN = "postgres://pki_app@localhost/iot_pki"
	c.DBPlatform.DSN = "postgres://pki_platform@localhost/iot_pki"
	c.Purge.DB.Password = rand.Text()
	c.NATS.Servers = []string{"nats://localhost:4222"}
	c.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = ServiceTokenConfig{Active: "pkidev1", Keys: map[string]ServiceKey{
		"pkidev1": {PrivateKey: string(pem)},
	}}
	gw, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(gw.Public().Key)
	require.NoError(t, err)
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		"gw": {PublicKey: string(pub), Service: "apigw", PrincipalTypes: []string{"user", "app", "service"}},
	}
	c.Pagination.Key = strings.Repeat("g", 32)
	return c
}

// 本地全栈的文件位置（相对本包目录）。
const (
	envExamplePath = "../../../deploy/compose/.env.example"
	pkiYAMLPath    = "../../../configs/pki.yaml"
)

// devSecretVars 是 .env.example 中注入 pki 的固定开发值（与 DevSecretFingerprints 一一对应）。
var devSecretVars = []string{"IOT_PG_APP_PASSWORD", "IOT_PG_PLATFORM_PASSWORD", "IOT_PG_MIGRATOR_PASSWORD"}

// readEnvExample 解析 .env.example 的 KEY=VALUE 行（忽略注释与空行）。
func readEnvExample(t *testing.T) map[string]string {
	t.Helper()
	b, err := os.ReadFile(envExamplePath)
	require.NoError(t, err)
	vals := map[string]string{}
	for line := range strings.Lines(string(b)) {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		require.True(t, ok, "非法的行：%s", line)
		vals[k] = v
	}
	return vals
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func TestDevSecretFingerprintsMatchEnvExample(t *testing.T) {
	t.Parallel()
	vals := readEnvExample(t)
	got := make([]string, 0, len(devSecretVars))
	for _, name := range devSecretVars {
		v, ok := vals[name]
		require.True(t, ok, ".env.example 缺少 %s", name)
		require.NotEmpty(t, v, name)
		got = append(got, sha256Hex(v))
	}
	// 双向一致：.env.example 中的开发值都已登记，登记的指纹也都对应现存的开发值（没有过期条目）
	assert.ElementsMatch(t, got, DevSecretFingerprints)
}

func TestConfigBoundaries(t *testing.T) {
	t.Parallel()
	c := validConfig(t)
	require.NoError(t, c.Validate())
	assert.Equal(t, 90*24*time.Hour, c.DefaultValidity)
	assert.Equal(t, 1, c.Device.MaxAttempts)
	assert.True(t, c.DBPlatform.AllowPlatform)
	assert.Equal(t, []string{PermBinding, PermCRL}, c.Internal.Callers["connector"])
	for _, tc := range []struct {
		name   string
		mutate func(*Config)
	}{
		{"runtime platform", func(c *Config) { c.DB.AllowPlatform = true }},
		{"缺少清理口令", func(c *Config) { c.Purge.DB.Password = "" }},
		{"no platform", func(c *Config) { c.DBPlatform.AllowPlatform = false }},
		{"address", func(c *Config) { c.GRPC.Addr = "" }},
		{"iam", func(c *Config) { c.IAM.Target = "" }},
		{"device", func(c *Config) { c.Device.MaxAttempts = 2 }},
		{"timeout", func(c *Config) { c.Device.Timeout = 2 * time.Second }},
		{"page key", func(c *Config) { c.Pagination.Key = "" }},
		{"default lifetime", func(c *Config) { c.DefaultValidity = time.Second }},
		{"interval", func(c *Config) { c.ExpiryInterval = 2 * time.Hour }},
		{"broadcast", func(c *Config) { c.Broadcast.MaxVersionJump = 0 }},
		{"rate", func(c *Config) { c.RateLimit.Burst = 0 }},
		{"caller", func(c *Config) { c.Internal.Callers["other"] = []string{PermBinding} }},
		{"permission", func(c *Config) { c.Internal.Callers["connector"] = []string{"pki:*:*"} }},
		{"issuer", func(c *Config) { c.PrincipalToken.Issuer = "" }},
		{"issuer audience", func(c *Config) { c.PrincipalToken.Audience = "iot-internal-iam" }},
		{"unknown kid", func(c *Config) { c.ServiceToken.Active = "missing" }},
		{"bad signing key", func(c *Config) { c.ServiceToken.Keys["BAD"] = ServiceKey{} }},
		{"missing keys", func(c *Config) { c.PrincipalToken.Keys = nil }},
		{"invalid signer", func(c *Config) {
			k := c.PrincipalToken.Keys["gw"]
			k.Service = "device"
			c.PrincipalToken.Keys["gw"] = k
		}},
		{"connector user", func(c *Config) {
			k := c.PrincipalToken.Keys["gw"]
			k.Service = "connector"
			c.PrincipalToken.Keys["gw"] = k
		}},
		{"device on gateway", func(c *Config) {
			k := c.PrincipalToken.Keys["gw"]
			k.PrincipalTypes = []string{"device"}
			c.PrincipalToken.Keys["gw"] = k
		}},
		{"prod local kms", func(c *Config) { c.App.Env = "prod" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig(t)
			tc.mutate(&c)
			require.Error(t, c.Validate())
		})
	}
}

func TestIsolatedSecrets(t *testing.T) {
	t.Parallel()
	m, err := LoadMigration(pkiYAMLPath, pkgconf.WithEnviron(func() []string { return nil }))
	require.NoError(t, err)
	require.Equal(t, "pki_importer", m.Migrate.ImportRole)
	_, err = LoadMigration("", pkgconf.WithEnviron(func() []string { return nil }))
	require.Error(t, err)
	_, err = LoadImport(pkiYAMLPath, pkgconf.WithEnviron(func() []string { return nil }))
	require.Error(t, err)
	_, err = LoadConfig(pkiYAMLPath, pkgconf.WithEnviron(func() []string { return nil }))
	require.Error(t, err)
	c := validConfig(t)
	temp := t.TempDir()
	values := map[string]string{
		"PURGE__DB__PASSWORD":                              c.Purge.DB.Password,
		"KMS__LOCAL__KEYS":                                 c.KMS.Local.Keys,
		"SERVICE_TOKEN__KEYS__PKIDEV1__PRIVATE_KEY":        c.ServiceToken.Keys["pkidev1"].PrivateKey,
		"PAGINATION__KEY":                                  crypto.RandomToken(32),
		"PRINCIPAL_TOKEN__KEYS__APIGWDEV1__PUBLIC_KEY":     c.PrincipalToken.Keys["gw"].PublicKey,
		"PRINCIPAL_TOKEN__KEYS__CONNECTORDEV1__PUBLIC_KEY": validConfig(t).PrincipalToken.Keys["gw"].PublicKey,
	}
	env := make([]string, 0, len(values)+1)
	for k, v := range values {
		path := filepath.Join(temp, k)
		require.NoError(t, os.WriteFile(path, []byte(v), 0o600))
		env = append(env, EnvPrefix+k+"_FILE="+path)
	}
	opt := pkgconf.WithEnviron(func() []string { return env })
	cfg, err := LoadConfig(pkiYAMLPath, opt)
	require.NoError(t, err)
	require.Equal(t, "pkidev1", cfg.ServiceToken.Active)
	require.Equal(t, "pki", cfg.NATS.User)
	require.Equal(t, "dns:///device:9000", cfg.Device.Target)
	// 加入只含服务身份私钥指纹的真实部署清单，保持其他材料可用。
	key := cfg.ServiceToken.Keys[cfg.ServiceToken.Active].PrivateKey
	fpPath := filepath.Join(temp, "dev-secret.sha256")
	require.NoError(t, os.WriteFile(fpPath, []byte(sha256Hex(key)+"\n"), 0o600))
	stage := pkgconf.WithEnviron(func() []string {
		return append(env, EnvPrefix+"APP__DEV_SECRET_SHA256_FILE="+fpPath)
	})
	env = append(env, EnvPrefix+"APP__ENV=staging")
	_, err = LoadConfig(pkiYAMLPath, opt)
	require.NoError(t, err)
	_, err = LoadConfig(pkiYAMLPath, stage)
	require.ErrorContains(t, err, "service_token.keys.pkidev1.private_key: 命中禁止使用的密钥指纹")
	assert.NotContains(t, err.Error(), key)
	imp, err := LoadImport(pkiYAMLPath, opt)
	require.NoError(t, err)
	require.Contains(t, imp.DB.DSN, "pki_importer")
	imp.DB.AllowPlatform = true
	require.Error(t, imp.Validate())
	env[len(env)-1] = EnvPrefix + "APP__ENV=prod"
	_, err = LoadImport(pkiYAMLPath, opt)
	require.Error(t, err)
}

// 迁移作业可共用服务 YAML，文件读取、强口令和指纹检查只针对作业配置。
func TestLoadMigration(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	secret, deny := filepath.Join(dir, "migration"), filepath.Join(dir, "deny")
	strong := rand.Text()
	dev := readEnvExample(t)["IOT_PG_MIGRATOR_PASSWORD"]
	require.NotEmpty(t, dev)
	for _, env := range []string{"staging", "prod"} {
		require.NoError(t, os.WriteFile(deny, []byte(sha256Hex(dev)+"\n"), 0o600))
		source := pkgconf.WithEnviron(func() []string {
			return []string{
				EnvPrefix + "APP__ENV=" + env,
				EnvPrefix + "APP__DEV_SECRET_SHA256_FILE=" + deny,
				EnvPrefix + "MIGRATE__PASSWORD_FILE=" + secret,
				EnvPrefix + "MIGRATE__APP_ROLE=custom_app",
				EnvPrefix + "MIGRATE__PLATFORM_ROLE=custom_platform",
				EnvPrefix + "DB__PASSWORD_FILE=" + secret + "-missing",
				EnvPrefix + "NATS__PASSWORD_FILE=" + secret + "-missing",
				EnvPrefix + "KMS__LOCAL__KEYS_FILE=" + secret + "-missing",
				EnvPrefix + "MIGRATE_OTHER__TOKEN_FILE=" + secret + "-missing",
			}
		})
		require.NoError(t, os.WriteFile(secret, []byte(strong+"\n"), 0o600))
		cfg, err := LoadMigration(pkiYAMLPath, source)
		require.NoError(t, err)
		assert.Equal(t, env == "prod", cfg.IsProd())
		assert.Equal(t, Name, cfg.App.Name)
		assert.Equal(t, strong, cfg.Migrate.Password)
		assert.Equal(t, "custom_app", cfg.Migrate.AppRole)
		assert.Equal(t, "custom_platform", cfg.Migrate.PlatformRole)
		assert.Contains(t, cfg.Migrate.DSN, Name+"_migrator")
		// 强口令也须遵守部署时附加的密钥指纹清单。
		require.NoError(t, os.WriteFile(deny, []byte(sha256Hex(strong)+"\n"), 0o600))
		_, err = LoadMigration(pkiYAMLPath, source)
		require.ErrorContains(t, err, "指纹")
		assert.NotContains(t, err.Error(), strong)
		for _, pw := range []string{"short", dev} {
			require.NoError(t, os.WriteFile(secret, []byte(pw), 0o600))
			_, err := LoadMigration(pkiYAMLPath, source)
			require.ErrorContains(t, err, "密钥检查")
			assert.NotContains(t, err.Error(), pw)
		}
	}
}
