package conf_test

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/conf"
)

// strong 根据种子生成测试用的强密钥（64 位十六进制），避免在仓库中出现密钥字面量。
func strong(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

type envConfig struct {
	Env string `koanf:"env"`
}

func (e envConfig) IsProd() bool { return e.Env == "prod" }

type creds struct {
	User     string `koanf:"user"`
	Password string `koanf:"password" secret:""`
}

type Shared struct {
	SigningKey string `koanf:"signing_key" secret:"min=32"`
}

type secretConfig struct {
	App      envConfig        `koanf:"app"`
	DB       creds            `koanf:"db"`
	Token    string           `koanf:"token" secret:"optional"`
	DSN      string           `koanf:"dsn" secret:"dsn"`
	ProxyURL string           `koanf:"proxy_url" secret:"dsn,min=32"`
	HMAC     []byte           `koanf:"hmac_key" secret:"required,min=32"`
	Sinks    []creds          `koanf:"sinks"`
	Channels map[string]creds `koanf:"channels"`
	Backup   *creds           `koanf:"backup"`
	Missing  *creds           `koanf:"missing"`
	Shared   `koanf:",squash"`
	NoTag    struct {
		Inner creds
	}
	Any      any `koanf:"any"`
	internal creds
}

func validSecretConfig() secretConfig {
	return secretConfig{
		App:      envConfig{Env: "prod"},
		DB:       creds{User: "app", Password: strong("db")},
		HMAC:     []byte(strong("hmac")),
		Sinks:    []creds{{Password: strong("sink0")}},
		Channels: map[string]creds{"sms": {Password: strong("sms")}},
		Backup:   &creds{Password: strong("backup")},
		Shared:   Shared{SigningKey: strong("sign")},
		NoTag:    struct{ Inner creds }{Inner: creds{Password: strong("inner")}},
		Any:      &creds{Password: strong("any")},
		internal: creds{Password: "不检查未导出字段"},
	}
}

func TestCheckSecrets(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(c *secretConfig)
		policy  conf.SecretPolicy
		wantErr []string
		notWant string // 错误信息中不应出现的内容：密钥的值，或不应报错的配置键
	}{
		{name: "全部合格", mutate: func(*secretConfig) {}},
		{name: "必填为空", mutate: func(c *secretConfig) { c.DB.Password = "" }, wantErr: []string{"db.password: 密钥为空"}},
		{name: "可选为空", mutate: func(c *secretConfig) { c.Token = "" }},
		{
			name: "可选非空时同样检查", mutate: func(c *secretConfig) { c.Token = "short" },
			wantErr: []string{"token: 长度不足（要求至少 16 个字符）"}, notWant: "short",
		},
		{
			name: "已知默认值，大小写不敏感", mutate: func(c *secretConfig) { c.DB.Password = "TaosData" },
			wantErr: []string{"db.password: 使用了已知的默认值或弱口令"}, notWant: "TaosData",
		},
		{
			name: "占位符标记", mutate: func(c *secretConfig) { c.Sinks[0].Password = "please-CHANGEME-before-deploy" },
			wantErr: []string{"sinks.0.password: 包含占位符标记"}, notWant: "CHANGEME",
		},
		{
			name: "开发口令前缀", mutate: func(c *secretConfig) { c.Channels["sms"] = creds{Password: "dev-valkey-connector"} },
			wantErr: []string{"channels.sms.password: 疑似开发或测试环境的口令"}, notWant: "dev-valkey-connector",
		},
		{
			name: "字符种类过少", mutate: func(c *secretConfig) { c.Backup.Password = strings.Repeat("ab", 10) },
			wantErr: []string{"backup.password: 字符种类过少"},
		},
		{
			name: "min=N 覆盖默认长度", mutate: func(c *secretConfig) { c.HMAC = []byte(strong("h")[:20]) },
			wantErr: []string{"hmac_key: 长度不足（要求至少 32 个字符）"},
		},
		{
			name: "squash 字段展开到父级", mutate: func(c *secretConfig) { c.SigningKey = "" },
			wantErr: []string{"signing_key: 密钥为空"},
		},
		{
			name: "无 koanf 标签时使用小写字段名", mutate: func(c *secretConfig) { c.NoTag.Inner.Password = "" },
			wantErr: []string{"notag.inner.password: 密钥为空"},
		},
		{
			name: "接口字段", mutate: func(c *secretConfig) { c.Any = creds{} },
			wantErr: []string{"any.password: 密钥为空"},
		},
		{name: "连接串为空", mutate: func(c *secretConfig) { c.DSN = "" }},
		{name: "连接串不含口令", mutate: func(c *secretConfig) { c.DSN = "postgres://device_app@pgbouncer:6432/iot_device" }},
		{name: "连接串内嵌强口令", mutate: func(c *secretConfig) { c.DSN = "postgres://app:" + strong("dsn") + "@pg/iot" }},
		{
			name: "连接串内嵌开发口令", mutate: func(c *secretConfig) { c.DSN = "postgres://iot_app:dev-pg-app@postgres:5432/iot_device" },
			wantErr: []string{"dsn: 内嵌口令疑似开发或测试环境的口令"}, notWant: "dev-pg-app",
		},
		{
			name: "键值对连接串内嵌默认口令", mutate: func(c *secretConfig) { c.DSN = "host=td user=root password=taosdata" },
			wantErr: []string{"dsn: 内嵌口令使用了已知的默认值或弱口令"}, notWant: "taosdata",
		},
		{
			name: "连接串格式非法", mutate: func(c *secretConfig) { c.DSN = "postgres://u:%zz@h/db" },
			wantErr: []string{"dsn: 连接串格式非法，无法检查内嵌口令"}, notWant: "%zz",
		},
		{
			name: "连接串 min=N 作用于内嵌口令", mutate: func(c *secretConfig) { c.ProxyURL = "http://u:" + strong("p")[:20] + "@proxy:3128" },
			wantErr: []string{"proxy_url: 内嵌口令长度不足（要求至少 32 个字符）"},
		},
		{
			name: "策略追加弱口令", mutate: func(c *secretConfig) { c.DB.Password = strong("db") },
			policy:  conf.SecretPolicy{Weak: []string{strings.ToUpper(strong("db"))}},
			wantErr: []string{"db.password: 使用了已知的默认值或弱口令"},
		},
		{
			name: "按指纹拒绝", mutate: func(*secretConfig) {},
			policy: func() conf.SecretPolicy {
				sum := sha256.Sum256([]byte(strong("sign")))
				return conf.SecretPolicy{DenySHA256: []string{strings.ToUpper(hex.EncodeToString(sum[:]))}}
			}(),
			wantErr: []string{"signing_key: 命中禁止使用的密钥指纹"},
		},
		{
			name: "策略提高默认长度", mutate: func(*secretConfig) {},
			policy:  conf.SecretPolicy{MinLength: 100},
			wantErr: []string{"db.password: 长度不足（要求至少 100 个字符）", "sinks.0.password"},
			notWant: "hmac_key", // min=32 单独指定，不受策略默认长度影响
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c := validSecretConfig()
			tt.mutate(&c)
			err := conf.CheckSecrets(&c, tt.policy)
			if len(tt.wantErr) == 0 {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range tt.wantErr {
				assert.Contains(t, err.Error(), want)
			}
			if tt.notWant != "" {
				assert.NotContains(t, err.Error(), tt.notWant, "错误信息不得包含密钥的值（CFG-51）或无关的键")
			}
		})
	}
}

func TestCheckSecretsInvalidTags(t *testing.T) {
	t.Parallel()
	type badMin struct {
		Key string `koanf:"key" secret:"min=abc"`
	}
	type badZero struct {
		Key string `koanf:"key" secret:"min=0"`
	}
	type badOpt struct {
		Key string `koanf:"key" secret:"bogus"`
	}
	type badCombo struct {
		DSN string `koanf:"dsn" secret:"required,dsn"`
	}
	type badFile struct {
		Key string `koanf:"key" secret:"optional,file"`
	}
	type badType struct {
		Port int `koanf:"port" secret:""`
	}
	tests := []struct {
		name    string
		target  any
		wantErr string
	}{
		{name: "min 非数字", target: &badMin{}, wantErr: "key: secret 标签非法: min 必须为正整数"},
		{name: "min 非正", target: badZero{}, wantErr: "min 必须为正整数"},
		{name: "未知选项", target: &badOpt{}, wantErr: `未知选项 "bogus"`},
		{name: "required 与 dsn 冲突", target: &badCombo{}, wantErr: "dsn: secret 标签非法: required 不能与 optional、dsn 同时使用"},
		{name: "文件标签不能混用", target: badFile{}, wantErr: "ca 和 file 必须单独使用"},
		{name: "类型不支持", target: &badType{}, wantErr: "port: secret 标签只能用于 string 或 []byte 字段"},
		{name: "空目标", target: nil, wantErr: "目标不能为空"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			require.ErrorContains(t, conf.CheckSecrets(tt.target, conf.SecretPolicy{}), tt.wantErr)
		})
	}
}

// prodRoot 自身实现 Environment。
type prodRoot struct {
	Prod     bool   `koanf:"prod"`
	Password string `koanf:"password" secret:""`
}

func (p prodRoot) IsProd() bool { return p.Prod }

// withAppConfig 以 app.Config 作为顶层字段，模拟服务配置。
type withAppConfig struct {
	App   app.Config `koanf:"app"`
	Valid *envConfig `koanf:"valid"`
	DB    creds      `koanf:"db"`
}

// allInOneConfig 模拟聚合配置：app.Config 嵌套在下一层（指针与值两种形式），密钥在另一个子配置中。
type allInOneConfig struct {
	Device *withAppConfig `koanf:"device"`
	Rule   struct {
		Inner struct {
			App app.Config `koanf:"app"`
		} `koanf:"inner"`
		DB creds `koanf:"db"`
	} `koanf:"rule"`
}

// ptrEnv 以指针接收者实现 Environment。
type ptrEnv struct {
	Env string `koanf:"env"`
}

func (p *ptrEnv) IsProd() bool { return p.Env == "prod" }

// ptrEnvConfig 以值字段持有指针接收者实现的 Environment。
type ptrEnvConfig struct {
	Runtime ptrEnv `koanf:"runtime"`
	Token   string `koanf:"token" secret:""`
}

type badTagConfig struct {
	Key string `koanf:"key" secret:"bogus"`
}

func TestLoadSecretCheck(t *testing.T) {
	t.Parallel()
	pwd := strong("load")
	tests := []struct {
		name    string
		target  any
		env     []string
		opts    []conf.Option
		wantErr []string
	}{
		{
			name:    "生产环境拒绝默认口令",
			target:  &withAppConfig{App: app.DefaultConfig("device")},
			env:     []string{"IOT_T_APP__ENV=prod", "IOT_T_DB__PASSWORD=postgres"},
			wantErr: []string{"生产环境密钥检查未通过，拒绝启动", "db.password: 使用了已知的默认值或弱口令"},
		},
		{
			name:    "生产环境拒绝空密钥",
			target:  &withAppConfig{App: app.DefaultConfig("device")},
			env:     []string{"IOT_T_APP__ENV=prod"},
			wantErr: []string{"db.password: 密钥为空"},
		},
		{
			name:   "生产环境强密钥通过",
			target: &withAppConfig{App: app.DefaultConfig("device")},
			env:    []string{"IOT_T_APP__ENV=prod", "IOT_T_DB__PASSWORD=" + pwd},
		},
		{
			name:   "开发环境允许默认口令",
			target: &withAppConfig{App: app.DefaultConfig("device")},
			env:    []string{"IOT_T_APP__ENV=dev", "IOT_T_DB__PASSWORD=postgres"},
		},
		{
			name:    "自定义策略",
			target:  &withAppConfig{App: app.DefaultConfig("device")},
			env:     []string{"IOT_T_APP__ENV=prod", "IOT_T_DB__PASSWORD=" + pwd},
			opts:    []conf.Option{conf.WithSecretPolicy(conf.SecretPolicy{MinLength: 128})},
			wantErr: []string{"长度不足（要求至少 128 个字符）"},
		},
		{
			name:    "目标自身实现 Environment",
			target:  &prodRoot{},
			env:     []string{"IOT_T_PROD=true", "IOT_T_PASSWORD=admin"},
			wantErr: []string{"password: 使用了已知的默认值或弱口令"},
		},
		{
			name:   "目标自身为非生产",
			target: &prodRoot{},
			env:    []string{"IOT_T_PASSWORD=admin"},
		},
		{
			name:    "聚合配置中嵌套的 app.Config（指针）",
			target:  &allInOneConfig{Device: &withAppConfig{App: app.DefaultConfig("device")}},
			env:     []string{"IOT_T_DEVICE__APP__ENV=prod", "IOT_T_DEVICE__DB__PASSWORD=" + pwd},
			wantErr: []string{"rule.db.password: 密钥为空"},
		},
		{
			name:    "聚合配置中深层嵌套的 app.Config（值）",
			target:  &allInOneConfig{Device: &withAppConfig{}},
			env:     []string{"IOT_T_RULE__INNER__APP__ENV=prod", "IOT_T_RULE__DB__PASSWORD=postgres"},
			wantErr: []string{"rule.db.password: 使用了已知的默认值或弱口令", "device.db.password: 密钥为空"},
		},
		{
			name:   "聚合配置非生产",
			target: &allInOneConfig{Device: &withAppConfig{App: app.DefaultConfig("device")}},
			env:    []string{"IOT_T_RULE__DB__PASSWORD=postgres"},
		},
		{
			name:    "指针接收者实现 Environment",
			target:  &ptrEnvConfig{},
			env:     []string{"IOT_T_RUNTIME__ENV=prod", "IOT_T_TOKEN=changeme"},
			wantErr: []string{"token: 使用了已知的默认值或弱口令"},
		},
		{
			name:   "指针接收者实现 Environment 且非生产",
			target: &ptrEnvConfig{},
			env:    []string{"IOT_T_RUNTIME__ENV=dev", "IOT_T_TOKEN=changeme"},
		},
		{
			name:    "非生产环境也校验标签写法",
			target:  &badTagConfig{},
			wantErr: []string{`key: secret 标签非法: 未知选项 "bogus"`},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			opts := append([]conf.Option{conf.WithEnvPrefix("IOT_T_"), environ(tt.env...)}, tt.opts...)
			err := conf.Load(tt.target, opts...)
			if len(tt.wantErr) == 0 {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range tt.wantErr {
				assert.Contains(t, err.Error(), want)
			}
			assert.NotContains(t, err.Error(), "postgres", "错误信息不得包含密钥的值")
		})
	}
}
