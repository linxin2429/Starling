package conf

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/pkg/authn"
	pkgconf "github.com/dengxinlin/iot-platform/pkg/conf"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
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
	assert.Equal(t, []string{PermResolveRolePermissions, PermExpandDepartments, PermResolveAccessKey, PermListTenantStates},
		d.Internal.Callers["apigw"])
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
		"AK 解析授予非 apigw": func(c *Config) { c.Internal.Callers["device"] = []string{PermResolveAccessKey} },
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
	assert.Empty(t, SecretPolicy().DenySHA256)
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
