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
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// validConfig 返回能通过校验的开发配置。
func validConfig(t *testing.T) Config {
	t.Helper()
	c := DefaultConfig()
	c.Script.Pools = map[string]grpcx.ClientConfig{"p0": {Target: "dns:///script-p0:9000", MaxAttempts: 1}}
	c.DB.DSN = "postgres://product_app@localhost/iot_product"
	c.Migrate.DSN = "postgres://product_migrator@localhost/iot_product"
	c.NATS.Servers = []string{"nats://localhost:4222"}
	c.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	c.ServiceToken = ServiceTokenConfig{Active: "productdev1", Keys: map[string]ServiceKey{
		"productdev1": {PrivateKey: string(pem)},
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

func TestDefaultsAndValid(t *testing.T) {
	t.Parallel()
	d := DefaultConfig()
	assert.Equal(t, "iot-internal", d.PrincipalToken.Audience)
	assert.Equal(t, "dns:///iam:9000", d.IAM.Target)
	assert.Equal(t, "product", d.NATS.User)
	assert.Equal(t, time.Second, d.IAM.Timeout)
	assert.Equal(t, "dns:///device:9000", d.Device.Target)
	assert.Equal(t, time.Second, d.Device.Timeout)
	assert.Equal(t, 1, d.Device.MaxAttempts)
	assert.Equal(t, "product_app", d.Migrate.AppRole)
	assert.Equal(t, "product_platform", d.Migrate.PlatformRole)
	assert.Equal(t, 1024, d.TSL.TextExtThreshold)
	assert.Equal(t, 1000, d.Quota.ProductsPerTenant)
	assert.Equal(t, int64(1)<<30, d.Quota.TSLBytesPerTenant)
	assert.Equal(t, 500, d.Quota.ThingModelVersionsPerProduct)
	assert.Equal(t, 2, d.RateLimit.TSLCompute.Rate)
	assert.Equal(t, 10, d.RateLimit.TSLCompute.Burst)
	assert.Equal(t, time.Second, d.RateLimit.TSLCompute.Period)
	assert.Equal(t, 10, d.RateLimit.TSLPublish.Rate)
	assert.Equal(t, time.Minute, d.RateLimit.TSLPublish.Period)
	assert.Equal(t, []string{PermResolveProductConfig, PermVerifyProductSecret}, d.Internal.Callers["device"])
	assert.Equal(t, []string{PermResolveProductConfig, PermResolveThingModel, PermResolveStorageSchema},
		d.Internal.Callers["data"])
	assert.Len(t, d.Internal.Callers, 8)
	for _, svc := range []string{"rule", "alarm"} {
		assert.Equal(t, []string{PermResolveProductConfig, PermResolveThingModel}, d.Internal.Callers[svc])
	}
	assert.Equal(t, []string{PermResolveProductScript}, d.Internal.Callers["script"])
	assert.Equal(t, 500, d.Quota.ScriptVersionsPerProduct)
	assert.Equal(t, d.RateLimit.TSLCompute, d.RateLimit.ScriptDraft)
	assert.Equal(t, d.RateLimit.TSLPublish, d.RateLimit.ScriptPublish)
	require.Error(t, d.Validate(), "默认配置缺少密钥与连接，不能通过校验")

	c := validConfig(t)
	require.NoError(t, c.Validate())
	assert.False(t, c.IsProd())
}

func TestValidateErrors(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(c *Config)
	}{
		{"missing_grpc_addr", func(c *Config) { c.GRPC.Addr = "" }},
		{"missing_iam_target", func(c *Config) { c.IAM.Target = "" }},
		{"missing_device_target", func(c *Config) { c.Device.Target = "" }},
		{"device_no_deadline", func(c *Config) { c.Device.Timeout = 0 }},
		{"device_long_timeout", func(c *Config) { c.Device.Timeout = 2 * time.Second }},
		{"device_retry", func(c *Config) { c.Device.MaxAttempts = 2 }},
		{"business_pool_allow_platform", func(c *Config) { c.DB.AllowPlatform = true }},
		{"invalid_app_role", func(c *Config) { c.Migrate.AppRole = "bad-role" }},
		{"empty_platform_role", func(c *Config) { c.Migrate.PlatformRole = "" }},
		{"short_pagination_key", func(c *Config) { c.Pagination.Key = "short" }},
		{"missing_token_issuer", func(c *Config) { c.PrincipalToken.Issuer = "" }},
		{"token_ttl_too_long", func(c *Config) { c.PrincipalToken.TTL = 2 * time.Minute }},
		{"wrong_audience", func(c *Config) { c.PrincipalToken.Audience = "iot-internal-iam" }},
		{"invalid_verifier_key", func(c *Config) {
			c.PrincipalToken.Keys["bad"] = authn.VerifierKeyConfig{PublicKey: "x", Service: "device"}
		}},
		{"active_service_key_missing", func(c *Config) { c.ServiceToken.Active = "none" }},
		{"invalid_service_kid", func(c *Config) { c.ServiceToken.Keys["Bad-Kid"] = ServiceKey{PrivateKey: "x"} }},
		{"service_key_without_private", func(c *Config) { c.ServiceToken.Keys["old1"] = ServiceKey{} }},
		{"unknown_internal_perm", func(c *Config) { c.Internal.Callers["device"] = []string{"product:product:read"} }},
		{"verify_secret_to_non_device", func(c *Config) {
			c.Internal.Callers["data"] = []string{PermVerifyProductSecret}
		}},
		{"schema_not_rule", func(c *Config) { c.Internal.Callers["rule"] = []string{PermResolveStorageSchema} }},
		{"script_not_processor", func(c *Config) { c.Internal.Callers["processor"] = []string{PermResolveProductScript} }},
		{"missing_pools", func(c *Config) { c.Script.Pools = nil }},
		{"empty_pools", func(c *Config) { clear(c.Script.Pools) }},
		{"script_attempts", func(c *Config) {
			c.Script.Pools["p0"] = grpcx.ClientConfig{Target: "dns:///script-p0:9000", MaxAttempts: 2}
		}},
		{"bad_script_draft_limit", func(c *Config) { c.RateLimit.ScriptDraft.Rate = 0 }},
		{"bad_script_publish_limit", func(c *Config) { c.RateLimit.ScriptPublish.Period = 0 }},
		{"script_quota_too_small", func(c *Config) { c.Quota.ScriptVersionsPerProduct = 9 }},
		{"script_quota_too_large", func(c *Config) { c.Quota.ScriptVersionsPerProduct = 10001 }},
		{"empty_caller_name", func(c *Config) { c.Internal.Callers[""] = []string{PermResolveProductConfig} }},
		{"text_threshold_too_small", func(c *Config) { c.TSL.TextExtThreshold = 63 }},
		{"text_threshold_too_large", func(c *Config) { c.TSL.TextExtThreshold = 4097 }},
		{"product_quota_zero", func(c *Config) { c.Quota.ProductsPerTenant = 0 }},
		{"product_quota_too_large", func(c *Config) { c.Quota.ProductsPerTenant = 100001 }},
		{"tsl_bytes_quota_too_small", func(c *Config) { c.Quota.TSLBytesPerTenant = 64*mib - 1 }},
		{"tsl_bytes_quota_too_large", func(c *Config) { c.Quota.TSLBytesPerTenant = 64*gib + 1 }},
		{"version_quota_too_small", func(c *Config) { c.Quota.ThingModelVersionsPerProduct = 9 }},
		{"version_quota_too_large", func(c *Config) { c.Quota.ThingModelVersionsPerProduct = 10001 }},
		{"invalid_compute_limit", func(c *Config) { c.RateLimit.TSLCompute.Rate = 0 }},
		{"invalid_publish_limit", func(c *Config) { c.RateLimit.TSLPublish.Period = 0 }},
		{"zero_max_version_jump", func(c *Config) { c.Broadcast.MaxVersionJump = 0 }},
		{"missing_nats", func(c *Config) { c.NATS.Servers = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig(t)
			tt.mutate(&c)
			assert.Error(t, c.Validate())
		})
	}
}

func TestValidateBoundaries(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		mutate func(c *Config)
	}{
		{"lower_bounds", func(c *Config) {
			c.TSL.TextExtThreshold, c.Quota.TSLBytesPerTenant = 64, 64*mib
			c.Quota.ProductsPerTenant, c.Quota.ThingModelVersionsPerProduct = 1, 10
		}},
		{"upper_bounds", func(c *Config) {
			c.TSL.TextExtThreshold, c.Quota.TSLBytesPerTenant = 4096, 64*gib
			c.Quota.ProductsPerTenant, c.Quota.ThingModelVersionsPerProduct = 100000, 10000
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validConfig(t)
			tt.mutate(&c)
			require.NoError(t, c.Validate())
		})
	}
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	_, err := LoadConfig("", conf2Environ(map[string]string{}))
	require.Error(t, err, "缺少必填配置")
	assert.Equal(t, DevSecretFingerprints, SecretPolicy().DenySHA256)
}

// 本地全栈的文件位置（相对本包目录）。
const (
	envExamplePath  = "../../../deploy/compose/.env.example"
	productYAMLPath = "../../../configs/product.yaml"
)

// devSecretVars 是 .env.example 中注入 product 的固定开发值（与 DevSecretFingerprints 一一对应）。
var devSecretVars = []string{
	"IOT_PG_APP_PASSWORD", "IOT_PG_MIGRATOR_PASSWORD", "IOT_NATS_PRODUCT_PASSWORD", "IOT_PRODUCT_KEK",
	"IOT_PRODUCT_PAGINATION_KEY",
}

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
	// .env.example 中 product 段的变量都在 devSecretVars 中（新增 product 密钥时不会漏登记指纹）
	for name := range vals {
		if strings.HasPrefix(name, "IOT_PRODUCT_") && !strings.HasSuffix(name, "_PORT") {
			assert.Contains(t, devSecretVars, name, "%s 未登记指纹", name)
		}
	}
}

// composeEnviron 按 compose 的写法以 *_FILE 注入 secret：值取自 .env.example，密钥对临时生成
// （对应 make env 调用 iotctl jwt keypair 生成的文件）。
func composeEnviron(t *testing.T) map[string]string {
	t.Helper()
	vals := readEnvExample(t)
	dir := t.TempDir()
	files := map[string]string{
		"DB__PASSWORD":      vals["IOT_PG_APP_PASSWORD"],
		"MIGRATE__PASSWORD": vals["IOT_PG_MIGRATOR_PASSWORD"],
		"NATS__PASSWORD":    vals["IOT_NATS_PRODUCT_PASSWORD"],
		"KMS__LOCAL__KEYS":  vals["IOT_PRODUCT_KEK"],
		"PAGINATION__KEY":   vals["IOT_PRODUCT_PAGINATION_KEY"],
	}
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := k.MarshalPEM()
	require.NoError(t, err)
	files["SERVICE_TOKEN__KEYS__PRODUCTDEV1__PRIVATE_KEY"] = string(priv)
	for _, kid := range []string{
		"APIGWDEV1", "DEVICEDEV1", "DATADEV1",
		"SCRIPTDEV1", "CONNECTORDEV1", "PROCESSORDEV1", "COMMANDDEV1", "RULEDEV1", "ALARMDEV1",
	} {
		sk, err := authn.GenerateSigningKey()
		require.NoError(t, err)
		pub, err := authn.MarshalPublicKeyPEM(sk.Public().Key)
		require.NoError(t, err)
		files["PRINCIPAL_TOKEN__KEYS__"+kid+"__PUBLIC_KEY"] = string(pub)
	}
	environ := map[string]string{}
	for key, v := range files {
		path := filepath.Join(dir, strings.ToLower(key))
		require.NoError(t, os.WriteFile(path, []byte(v), 0o600))
		environ[EnvPrefix+key+"_FILE"] = path
	}
	return environ
}

func TestComposeConfigAndDevSecretsRejectedInProd(t *testing.T) {
	t.Parallel()
	vars := composeEnviron(t)
	cfg, err := LoadConfig(productYAMLPath, conf2Environ(vars))
	require.NoError(t, err, "configs/product.yaml 与 compose 注入的 secret 应能通过开发环境校验")
	assert.False(t, cfg.IsProd())
	vars[EnvPrefix+"APP__ENV"] = "staging"
	_, err = LoadConfig(productYAMLPath, conf2Environ(vars))
	require.ErrorContains(t, err, "预发布环境密钥检查未通过")
	assert.Contains(t, err.Error(), "nats.password")
	assert.NotEmpty(t, cfg.ServiceToken.Keys[cfg.ServiceToken.Active].PrivateKey)
	require.Len(t, cfg.PrincipalToken.Keys, 9)
	for _, svc := range []string{"script", "connector", "processor", "command", "data", "device", "rule", "alarm"} {
		key := cfg.PrincipalToken.Keys[svc+"dev1"]
		assert.Equal(t, svc, key.Service)
		assert.Equal(t, []string{"service"}, key.PrincipalTypes)
	}
	require.Len(t, cfg.Script.Pools, 2)
	for _, pool := range []string{"p0", "p1"} {
		p := cfg.Script.Pools[pool]
		assert.Equal(t, "dns:///script-"+pool+":9000", p.Target)
		assert.Equal(t, 1, p.MaxAttempts)
		assert.Equal(t, 2*time.Second, p.Timeout)
	}
	assert.Equal(t, "apigw", cfg.PrincipalToken.Keys["apigwdev1"].Service)
	assert.Equal(t, []string{"service"}, cfg.PrincipalToken.Keys["devicedev1"].PrincipalTypes)
	assert.Equal(t, "product", cfg.NATS.User)
	assert.Equal(t, DefaultConfig().Device, cfg.Device)

	// 生产环境由 conf.Load 执行同样的检查：.env.example 的开发值全部被拒绝。KEK 没有开发前缀，只能由指纹拦截
	err = pkgconf.CheckSecrets(cfg, SecretPolicy())
	require.Error(t, err)
	for _, path := range []string{"db.password", "migrate.password", "nats.password", "kms.local.keys", "pagination.key"} {
		assert.Contains(t, err.Error(), path+": ", path)
	}
	assert.Contains(t, err.Error(), "kms.local.keys: 命中禁止使用的密钥指纹")

	// 对照：随机 KEK 不会被指纹拦截
	cfg.KMS.Local.Keys = crypto.FormatKeyringEntry(1, crypto.GenerateKey())
	err = pkgconf.CheckSecrets(cfg, SecretPolicy())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "kms.local.keys")
}

// conf2Environ 返回只包含给定变量的环境（隔离测试进程的真实环境变量）。
func conf2Environ(vars map[string]string) pkgconf.Option {
	return pkgconf.WithEnviron(func() []string {
		out := make([]string, 0, len(vars))
		for k, v := range vars {
			out = append(out, k+"="+v)
		}
		return out
	})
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
		cfg, err := LoadMigration(productYAMLPath, source)
		require.NoError(t, err)
		assert.Equal(t, env == "prod", cfg.IsProd())
		assert.Equal(t, Name, cfg.App.Name)
		assert.Equal(t, strong, cfg.Migrate.Password)
		assert.Equal(t, "custom_app", cfg.Migrate.AppRole)
		assert.Equal(t, "custom_platform", cfg.Migrate.PlatformRole)
		assert.Contains(t, cfg.Migrate.DSN, Name+"_migrator")
		// 强口令也须遵守部署时附加的密钥指纹清单。
		require.NoError(t, os.WriteFile(deny, []byte(sha256Hex(strong)+"\n"), 0o600))
		_, err = LoadMigration(productYAMLPath, source)
		require.ErrorContains(t, err, "指纹")
		assert.NotContains(t, err.Error(), strong)
		for _, pw := range []string{"short", dev} {
			require.NoError(t, os.WriteFile(secret, []byte(pw), 0o600))
			_, err := LoadMigration(productYAMLPath, source)
			require.ErrorContains(t, err, "密钥检查")
			assert.NotContains(t, err.Error(), pw)
		}
	}
}

func TestMigrationConfig(t *testing.T) {
	t.Parallel()
	empty := conf2Environ(nil)
	cfg, err := LoadMigration(productYAMLPath, empty)
	require.NoError(t, err)
	assert.Equal(t, Name+"_app", cfg.Migrate.AppRole)
	assert.Equal(t, Name+"_platform", cfg.Migrate.PlatformRole)
	assert.Equal(t, 15*time.Minute, cfg.Migrate.StatementTimeout)
	_, err = LoadMigration("", empty)
	require.ErrorContains(t, err, "dsn")
	for _, key := range []string{"APP__ENV", "MIGRATE__APP_ROLE", "MIGRATE__PLATFORM_ROLE", "MIGRATE__PASSWORD_FILE"} {
		_, err = LoadMigration(productYAMLPath, conf2Environ(map[string]string{EnvPrefix + key: "invalid-value"}))
		require.Error(t, err, key)
	}
}
