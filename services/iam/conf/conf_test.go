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

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
)

// validConfig 返回能通过校验的开发配置。
func validConfig(t *testing.T) Config {
	t.Helper()
	c := DefaultConfig()
	c.DB.DSN = "postgres://iam_app@localhost/iot_iam"
	c.DBDEK.DSN = c.DB.DSN
	c.Migrate.DSN = "postgres://iam_migrator@localhost/iot_iam"
	c.NATS.Servers = []string{"nats://localhost:4222"}
	c.KMS.Local = crypto.LocalKMSConfig{Primary: 1, Keys: crypto.FormatKeyringEntry(1, crypto.GenerateKey())}
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pem, err := k.MarshalPEM()
	require.NoError(t, err)
	c.JWT = JWTConfig{Active: "k1", Keys: map[string]JWTKey{"k1": {PrivateKey: string(pem)}}}
	gw, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	pub, err := authn.MarshalPublicKeyPEM(gw.Public().Key)
	require.NoError(t, err)
	c.PrincipalToken.Keys = map[string]authn.VerifierKeyConfig{
		"gw": {PublicKey: string(pub), Service: "apigw", PrincipalTypes: []string{"user", "app", "service"}},
	}
	c.Refresh = RefreshConfig{
		Active: "r1", Keys: map[string]RefreshKey{"r1": {Key: strings.Repeat("r", 32)}},
		ReuseGrace: 5 * time.Second,
	}
	c.Captcha.Key = strings.Repeat("c", 32)
	c.PII.HMACKey = strings.Repeat("p", 32)
	c.Login.KeyHashKey = strings.Repeat("k", 32)
	c.Pagination.Key = strings.Repeat("g", 32)
	return c
}

func TestDefaultsAndValid(t *testing.T) {
	t.Parallel()
	d := DefaultConfig()
	assert.Equal(t, authn.AudienceInternalIAM, d.PrincipalToken.Audience)
	assert.Equal(t, int32(4), d.DBDEK.MaxConns)
	assert.True(t, d.DBPlatform.AllowPlatform)
	assert.False(t, d.Features.TenantPurge)
	assert.Equal(t, map[string][]string{
		"apigw":     {PermResolveAccessKey, PermListTenantStates},
		"product":   {PermResolveRolePermissions},
		"device":    {PermResolveRolePermissions, PermExpandDepartments, PermBatchGetTenantQuotas},
		"pki":       {PermResolveRolePermissions, PermExpandDepartments},
		"connector": {PermListTenantStates, PermResolveRolePermissions},
		"command":   {PermResolveRolePermissions, PermBatchCheckGrants},
		"data":      {PermListTenantStates, PermResolveRolePermissions, PermBatchCheckGrants},
		"rule":      {PermResolveRolePermissions, PermBatchCheckGrants, PermBatchGetTenantQuotas},
		"alarm":     {PermResolveRolePermissions, PermBatchCheckGrants},
		"notify":    {PermResolveRolePermissions, PermBatchCheckGrants, PermResolveNotificationRecipients},
		"push":      {PermResolveRolePermissions},
	}, d.Internal.Callers)
	require.Error(t, d.Validate(), "默认配置缺少密钥与连接，不能通过校验")

	c := validConfig(t)
	require.NoError(t, c.Validate())
	c.Audit.Consumer.HandleTimeout = 24 * time.Second
	require.NoError(t, c.Validate(), "handle_timeout 恰为 ack_wait 的 80%")
	c.Audit.Consumer.HandleTimeout = 15 * time.Second
	assert.False(t, c.PlatformPoolEnabled())
	assert.False(t, c.IsProd())
	c.DBPlatform.DSN = "postgres://iam_platform@localhost/iot_iam"
	require.NoError(t, c.Validate())
	assert.True(t, c.PlatformPoolEnabled())
}

func TestValidateErrors(t *testing.T) {
	t.Parallel()
	cases := map[string]func(c *Config){
		"缺少签名私钥":         func(c *Config) { c.JWT.Active = "none" },
		"用户令牌 ttl 过长":    func(c *Config) { c.UserToken.TTL = 2 * time.Hour },
		"内部令牌 ttl":       func(c *Config) { c.PrincipalToken.TTL = 0 },
		"受众不是 iam 专用":    func(c *Config) { c.PrincipalToken.Audience = "iot-internal" },
		"内部令牌配置私钥":       func(c *Config) { c.PrincipalToken.Keys = nil },
		"refresh 未指向密钥":  func(c *Config) { c.Refresh.Active = "x" },
		"refresh 密钥过短":   func(c *Config) { c.Refresh.Keys["r2"] = RefreshKey{Key: "short"} },
		"宽限期越界":          func(c *Config) { c.Refresh.ReuseGrace = time.Minute },
		"验证码密钥过短":        func(c *Config) { c.Captcha.Key = "x" },
		"密钥复用":           func(c *Config) { c.PII.HMACKey = c.Captcha.Key },
		"未知内部权限码":        func(c *Config) { c.Internal.Callers["device"] = []string{"iam:user:read"} },
		"网关越权读取限额":       func(c *Config) { c.Internal.Callers["apigw"] = []string{PermBatchGetTenantQuotas} },
		"AK 解析授予非 apigw": func(c *Config) { c.Internal.Callers["device"] = []string{PermResolveAccessKey} },
		"外发进程越权复核":       func(c *Config) { c.Internal.Callers["notify-egress"] = []string{PermBatchCheckGrants} },
		"告警越权读取联系方式":     func(c *Config) { c.Internal.Callers["alarm"] = []string{PermResolveNotificationRecipients} },
		"限额非法":           func(c *Config) { c.Login.IPLimit.Rate = 0 },
		"降级参数非法":         func(c *Config) { c.Login.DegradedCounterSize = 1 },
		"口令长度边界":         func(c *Config) { c.PolicyBounds.MinPasswordLength = 6 },
		"平台边界放宽":         func(c *Config) { c.PolicyBounds.Platform.MaxFailures = 10 },
		"生产未强制白名单": func(c *Config) {
			c.App.Env = app.EnvProd
			c.KMS.Provider = crypto.KMSProviderTransit
		},
		"保留期过短":       func(c *Config) { c.Audit.Retention = time.Hour },
		"审计时间下限":      func(c *Config) { c.Audit.MaxAge = time.Hour },
		"消费者参数":       func(c *Config) { c.Audit.Consumer.HandleTimeout = time.Minute },
		"处理超时超过 80%":  func(c *Config) { c.Audit.Consumer.HandleTimeout = 25 * time.Second },
		"平台池未允许平台模式":  func(c *Config) { c.DBPlatform.DSN = "postgres://x@y/z"; c.DBPlatform.AllowPlatform = false },
		"业务池启用平台模式":   func(c *Config) { c.DB.AllowPlatform = true },
		"缺少监听地址":      func(c *Config) { c.GRPC.Addr = "" },
		"argon2id 并发": func(c *Config) { c.Password.MaxConcurrency = 0 },
		"验证码有效期":      func(c *Config) { c.Captcha.TTL = time.Hour },
		"跳变上限":        func(c *Config) { c.Broadcast.MaxVersionJump = 0 },
		"会话清理":        func(c *Config) { c.Session.RetentionAfterEnd = time.Minute },
		"口令哈希参数过低":    func(c *Config) { c.Password.Hash.Iterations = 1 },
	}
	for name, mutate := range cases {
		c := validConfig(t)
		mutate(&c)
		assert.Error(t, c.Validate(), name)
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
	envExamplePath = "../../../deploy/compose/.env.example"
	iamYAMLPath    = "../../../configs/iam.yaml"
)

// devSecretVars 是 .env.example 中注入 iam 的固定开发值（与 DevSecretFingerprints 一一对应）。
var devSecretVars = []string{
	"IOT_PG_APP_PASSWORD", "IOT_PG_PLATFORM_PASSWORD", "IOT_PG_MIGRATOR_PASSWORD", "IOT_VALKEY_IAM_PASSWORD",
	"IOT_NATS_IAM_PASSWORD", "IOT_IAM_KEK", "IOT_IAM_REFRESH_KEY", "IOT_IAM_CAPTCHA_KEY", "IOT_IAM_PII_HMAC_KEY",
	"IOT_IAM_KEY_HASH_KEY", "IOT_IAM_PAGINATION_KEY", "IOT_IAM_BOOTSTRAP_PASSWORD", "IOT_IAM_SEED_PASSWORD",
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
}

// composeEnviron 按 deploy/compose 中 x-iam 的写法以 *_FILE 注入 secret：值取自 .env.example，
// 密钥对临时生成（对应 make env 调用 iotctl jwt keypair 生成的文件）。
func composeEnviron(t *testing.T) map[string]string {
	t.Helper()
	vals := readEnvExample(t)
	dir := t.TempDir()
	files := map[string]string{
		"DB__PASSWORD":                    vals["IOT_PG_APP_PASSWORD"],
		"DB_DEK__PASSWORD":                vals["IOT_PG_APP_PASSWORD"],
		"DB_PLATFORM__PASSWORD":           vals["IOT_PG_PLATFORM_PASSWORD"],
		"MIGRATE__PASSWORD":               vals["IOT_PG_MIGRATOR_PASSWORD"],
		"CACHE__PASSWORD":                 vals["IOT_VALKEY_IAM_PASSWORD"],
		"NATS__PASSWORD":                  vals["IOT_NATS_IAM_PASSWORD"],
		"KMS__LOCAL__KEYS":                vals["IOT_IAM_KEK"],
		"REFRESH__KEYS__REFRESHDEV1__KEY": vals["IOT_IAM_REFRESH_KEY"],
		"CAPTCHA__KEY":                    vals["IOT_IAM_CAPTCHA_KEY"],
		"PII__HMAC_KEY":                   vals["IOT_IAM_PII_HMAC_KEY"],
		"LOGIN__KEY_HASH_KEY":             vals["IOT_IAM_KEY_HASH_KEY"],
		"PAGINATION__KEY":                 vals["IOT_IAM_PAGINATION_KEY"],
	}
	k, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	priv, err := k.MarshalPEM()
	require.NoError(t, err)
	files["JWT__KEYS__IAMDEV1__PRIVATE_KEY"] = string(priv)
	for _, kid := range []string{
		"APIGWDEV1", "PRODUCTDEV1", "DEVICEDEV1", "PKIDEV1", "CONNECTORDEV1", "COMMANDDEV1",
		"DATADEV1", "PUSHDEV1", "RULEDEV1", "ALARMDEV1", "NOTIFYDEV1",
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

func TestTenantPurgeFeatureConfig(t *testing.T) {
	t.Parallel()
	vars := composeEnviron(t)
	vars[EnvPrefix+"FEATURES__TENANT_PURGE"] = "true"
	cfg, err := LoadConfig(iamYAMLPath, conf2Environ(vars))
	require.NoError(t, err)
	assert.True(t, cfg.Features.TenantPurge)
}

func TestComposeConfigAndDevSecretsRejectedInProd(t *testing.T) {
	t.Parallel()
	vars := composeEnviron(t)
	cfg, err := LoadConfig(iamYAMLPath, conf2Environ(vars))
	require.NoError(t, err, "configs/iam.yaml 与 compose 注入的 secret 应能通过开发环境校验")
	assert.False(t, cfg.IsProd())
	vars[EnvPrefix+"APP__ENV"] = "staging"
	_, err = LoadConfig(iamYAMLPath, conf2Environ(vars))
	require.ErrorContains(t, err, "预发布环境密钥检查未通过")
	assert.Contains(t, err.Error(), "nats.password")
	assert.NotEmpty(t, cfg.JWT.Keys[cfg.JWT.Active].PrivateKey)
	assert.Contains(t, cfg.Refresh.Keys, cfg.Refresh.Active)
	require.Len(t, cfg.PrincipalToken.Keys, len(cfg.Internal.Callers))
	for caller := range cfg.Internal.Callers {
		key := cfg.PrincipalToken.Keys[caller+"dev1"]
		assert.Equal(t, caller, key.Service)
		assert.NotEmpty(t, key.PublicKey, caller)
		if caller != "apigw" {
			assert.Equal(t, []string{"service"}, key.PrincipalTypes, caller)
		}
	}

	// 生产环境由 conf.Load 执行同样的检查：.env.example 的开发值全部被拒绝。KEK 没有开发前缀，只能由指纹拦截
	err = pkgconf.CheckSecrets(cfg, SecretPolicy())
	require.Error(t, err)
	for _, path := range []string{
		"db.password", "db_dek.password", "db_platform.password", "migrate.password", "cache.password", "nats.password",
		"kms.local.keys", "refresh.keys.refreshdev1.key", "captcha.key", "pii.hmac_key", "login.key_hash_key",
		"pagination.key",
	} {
		assert.Contains(t, err.Error(), path+": ", path)
	}
	assert.Contains(t, err.Error(), "kms.local.keys: 命中禁止使用的密钥指纹")

	// bootstrap 在生产环境以同一策略检查初始口令（server.prodPasswordGuard）
	vals := readEnvExample(t)
	for _, name := range []string{"IOT_IAM_BOOTSTRAP_PASSWORD", "IOT_IAM_SEED_PASSWORD"} {
		err := pkgconf.CheckSecrets(struct {
			AdminPassword string `koanf:"admin_password" secret:"min=12"`
		}{vals[name]}, SecretPolicy())
		assert.Error(t, err, name)
	}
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
		cfg, err := LoadMigration(iamYAMLPath, source)
		require.NoError(t, err)
		assert.Equal(t, env == "prod", cfg.IsProd())
		assert.Equal(t, Name, cfg.App.Name)
		assert.Equal(t, strong, cfg.Migrate.Password)
		assert.Equal(t, "custom_app", cfg.Migrate.AppRole)
		assert.Equal(t, "custom_platform", cfg.Migrate.PlatformRole)
		assert.Contains(t, cfg.Migrate.DSN, Name+"_migrator")
		// 强口令也须遵守部署时附加的密钥指纹清单。
		require.NoError(t, os.WriteFile(deny, []byte(sha256Hex(strong)+"\n"), 0o600))
		_, err = LoadMigration(iamYAMLPath, source)
		require.ErrorContains(t, err, "指纹")
		assert.NotContains(t, err.Error(), strong)
		for _, pw := range []string{"short", dev} {
			require.NoError(t, os.WriteFile(secret, []byte(pw), 0o600))
			_, err := LoadMigration(iamYAMLPath, source)
			require.ErrorContains(t, err, "密钥检查")
			assert.NotContains(t, err.Error(), pw)
		}
	}
}

func TestMigrationConfig(t *testing.T) {
	t.Parallel()
	empty := conf2Environ(nil)
	cfg, err := LoadMigration(iamYAMLPath, empty)
	require.NoError(t, err)
	assert.Equal(t, Name+"_app", cfg.Migrate.AppRole)
	assert.Equal(t, Name+"_platform", cfg.Migrate.PlatformRole)
	assert.Equal(t, 15*time.Minute, cfg.Migrate.StatementTimeout)
	_, err = LoadMigration("", empty)
	require.ErrorContains(t, err, "dsn")
	for _, key := range []string{"APP__ENV", "MIGRATE__APP_ROLE", "MIGRATE__PLATFORM_ROLE", "MIGRATE__PASSWORD_FILE"} {
		_, err = LoadMigration(iamYAMLPath, conf2Environ(map[string]string{EnvPrefix + key: "invalid-value"}))
		require.Error(t, err, key)
	}
}

func TestMigrationConnectionBudget(t *testing.T) {
	t.Parallel()
	_, err := LoadMigration(iamYAMLPath, conf2Environ(map[string]string{EnvPrefix + "MIGRATE__MAX_CONNS": "1"}))
	require.ErrorContains(t, err, "migrate.max_conns")
	cfg, err := LoadMigration(iamYAMLPath, conf2Environ(map[string]string{
		EnvPrefix + "MIGRATE__STATEMENT_TIMEOUT": "2h",
	}))
	require.NoError(t, err)
	require.Equal(t, 2*time.Hour, cfg.Migrate.StatementTimeout)
	require.Equal(t, 5*time.Second, cfg.Migrate.LockTimeout)
}

func TestMigrationRetention(t *testing.T) {
	t.Parallel()
	cfg, err := LoadMigration(iamYAMLPath, conf2Environ(nil))
	require.NoError(t, err)
	assert.Equal(t, 365*24*time.Hour, cfg.Audit.Retention)
	assert.Equal(t, 180*24*time.Hour, cfg.LoginLog.Retention)
	cfg, err = LoadMigration(iamYAMLPath, conf2Environ(map[string]string{
		EnvPrefix + "AUDIT__RETENTION":               "4800h",
		EnvPrefix + "LOGIN_LOG__RETENTION":           "5040h",
		EnvPrefix + "AUDIT__CONSUMER__ACK_WAIT_FILE": filepath.Join(t.TempDir(), "absent"),
	}))
	require.NoError(t, err)
	assert.Equal(t, 200*24*time.Hour, cfg.Audit.Retention)
	assert.Equal(t, 210*24*time.Hour, cfg.LoginLog.Retention)
	for _, key := range []string{"AUDIT__RETENTION", "LOGIN_LOG__RETENTION"} {
		_, err = LoadMigration(iamYAMLPath, conf2Environ(map[string]string{EnvPrefix + key: "4319h"}))
		require.ErrorContains(t, err, "180")
	}
}
