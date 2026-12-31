package conf

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/rollout"
)

// Name 是审批、接管、入箱与派发控制面使用的逻辑身份。
const Name = "notify"

// EnvPrefix 为通知服务的配置环境前缀。
const EnvPrefix = "IOT_NOTIFY_"

// Config 由 api 或 egress 两个相互排斥的角色加载。仅 api 进程有数据库与解密能力。
type Config struct {
	Rollout            rollout.Config        `koanf:"rollout"`
	Units              string                `koanf:"units"`
	App                app.Config            `koanf:"app"`
	GRPC               grpcx.ServerConfig    `koanf:"grpc"`
	DB                 db.Config             `koanf:"db"`
	Purge              purge.Config          `koanf:"purge"` // 仅 api 持有清理凭据，关闭清理时可省略。
	DBPlatform         db.Config             `koanf:"db_platform"`
	DEKDB              db.Config             `koanf:"dek_db"`
	Migrate            MigrateConfig         `koanf:"migrate"`
	NATS               mq.Config             `koanf:"nats"`
	Leader             leader.Config         `koanf:"leader"`
	Outbox             outbox.RelayConfig    `koanf:"outbox"`
	KMS                crypto.KMSConfig      `koanf:"kms"`
	Envelope           crypto.EnvelopeConfig `koanf:"envelope"`
	Internal           InternalConfig        `koanf:"internal"`
	PrincipalToken     PrincipalTokenConfig  `koanf:"principal_token"`
	ServiceToken       ServiceTokenConfig    `koanf:"service_token"`
	IAM                grpcx.ClientConfig    `koanf:"iam"`
	Rule               grpcx.ClientConfig    `koanf:"rule"`
	Alarm              grpcx.ClientConfig    `koanf:"alarm"`
	Notify             grpcx.ClientConfig    `koanf:"notify"`
	Pagination         PaginationConfig      `koanf:"pagination"`
	PIIHMACPreviousKey string                `koanf:"pii_hmac_previous_key" secret:"optional,min=32"`
	PIIHMACKey         string                `koanf:"pii_hmac_key" secret:"optional,min=32"`
	Delivery           DeliveryConfig        `koanf:"delivery"`
	Egress             EgressConfig          `koanf:"egress"`
	Worker             WorkerConfig          `koanf:"worker"`
}

// WorkerConfig 限制本地解析和入箱并发。外部协议另有独立工作槽。
type WorkerConfig struct {
	Parallel int           `koanf:"parallel"`
	Batch    int           `koanf:"batch"`
	Poll     time.Duration `koanf:"poll"`
}

// MigrateConfig 仅独立迁移与分区任务可持有迁移账号口令。
type MigrateConfig struct {
	db.Config    `koanf:",squash"`
	AppRole      string `koanf:"app_role"`
	PlatformRole string `koanf:"platform_role"`
}

// PrincipalTokenConfig 验签密钥只接受网关和登记的内部服务。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
	TrustedClientInfoIssuers   []string                           `koanf:"trusted_client_info_issuers"`
}

// ServiceKey 对应本角色独有的签发私钥。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// ServiceTokenConfig 指定当前签名密钥，轮换期允许并存同一角色的多把密钥。
type ServiceTokenConfig struct {
	Active string                `koanf:"active"`
	Keys   map[string]ServiceKey `koanf:"keys"`
}

// SigningKeys 将有序的密钥配置交给统一签名器解析。
func (c ServiceTokenConfig) SigningKeys() (*authn.KeySet, error) {
	cfg := authn.KeySetConfig{Active: c.Active}
	for _, id := range slices.Sorted(maps.Keys(c.Keys)) {
		cfg.Keys = append(cfg.Keys, authn.KeyConfig{ID: id, PrivateKey: c.Keys[id].PrivateKey})
	}
	return authn.NewKeySetFromConfig(cfg)
}

// InternalConfig 是每个内部调用方的最小权限清单。
type InternalConfig struct {
	Callers map[string][]string `koanf:"callers"`
}

// PaginationConfig 的签名密钥与 PII 索引密钥必须分离。
type PaginationConfig struct {
	Key         string `koanf:"key" secret:"optional,min=32"`
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

func callers() map[string][]string {
	consumer := []string{"notify:routeSnapshot:read", "notify:notificationResult:read", "notify:notification:retry"}
	return map[string][]string{
		"alarm": consumer, "rule": slices.Clone(consumer),
		"notify-egress": {
			"notify:dispatchOffer:read", "notify:dispatch:arm",
			"notify:dispatchMaterial:read", "notify:dispatch:report",
		},
	}
}

func client(target string) grpcx.ClientConfig {
	cfg := grpcx.DefaultClientConfig("dns:///" + target + ":9000")
	cfg.MaxAttempts = 1
	cfg.Timeout = time.Second
	return cfg
}

// DefaultConfig 开发环境也默认关闭所有外部渠道，且无任何预置密钥。
func DefaultConfig() Config {
	c := Config{
		Units: "api", App: app.DefaultConfig(Name), GRPC: grpcx.DefaultServerConfig(),
		DB: db.DefaultConfig(Name), DBPlatform: db.DefaultConfig("notify-platform"),
		DEKDB: db.DefaultConfig("notify-dek"),
		Migrate: MigrateConfig{
			Config: db.DefaultMigrateConfig(Name), AppRole: "notify_app",
			PlatformRole: "notify_platform",
		},
		NATS: mq.DefaultConfig(), KMS: crypto.DefaultKMSConfig(), Envelope: crypto.DefaultEnvelopeConfig(),
		Internal: InternalConfig{Callers: callers()}, PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig:     authn.DefaultPrincipalTokenConfig(),
			TrustedClientInfoIssuers: []string{"apigw"},
		},
		IAM: client("iam"), Alarm: client("alarm"), Rule: client("rule-eval"), Notify: client("notify-api"),
		Egress: DefaultEgressConfig(), Delivery: DefaultDeliveryConfig(), Worker: WorkerConfig{
			Parallel: 8, Batch: 32,
			Poll: 100 * time.Millisecond,
		},
	}
	c.DBPlatform.AllowPlatform = true
	c.DBPlatform.MaxConns, c.DEKDB.MaxConns = 2, 2
	return c
}

// Identity 仅用于服务令牌。外发角色从不持有 notify 的私钥。
func (c Config) Identity() string {
	if c.Units == "egress" {
		return "notify-egress"
	}
	return Name
}

// IsProd 指示生产模式下的配置保护。
func (c Config) IsProd() bool { return c.App.IsProd() }

// StrictSecrets 指示预发及生产均拒绝开发凭据。
func (c Config) StrictSecrets() bool { return c.App.StrictSecrets() }

// SecretPolicy 拒绝仓库公共开发口令。随机生成的运行密钥另由环境清单登记。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: []string{
		"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169",
		"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930",
		"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb",
	}}
}

// LoadConfig 按默认值、配置文件、环境和密钥文件加载指定进程。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	c := DefaultConfig()
	if err := load(&c, path, opts...); err != nil {
		return Config{}, err
	}
	if c.Units == "egress" {
		c.App.Name = c.Identity()
	} else {
		c.NATS.Name = Name
	}
	return c, nil
}

// Migration 独立作业只含进程和迁移配置。
type Migration struct {
	App     app.Config    `koanf:"app"`
	Migrate MigrateConfig `koanf:"migrate"`
}

// Migration 提取迁移配置。
func (c Config) Migration() Migration { return Migration{App: c.App, Migrate: c.Migrate} }

// IsProd 决定迁移是否只能前滚。
func (m Migration) IsProd() bool { return m.App.IsProd() }

// StrictSecrets 在预发与生产检查作业密钥。
func (m Migration) StrictSecrets() bool { return m.App.StrictSecrets() }

// Validate 检查独立作业的角色和连接。
func (m Migration) Validate() error { return errors.Join(m.App.Validate(), m.Migrate.Validate()) }

// LoadMigration 使用与业务单元相同的部署角色，跳过业务密钥和通信配置。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	m := DefaultConfig().Migration()
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate"))
	if err := load(&m, path, opts...); err != nil {
		return Migration{}, err
	}
	return m, nil
}

func load(target any, path string, opts ...conf.Option) error {
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix),
		conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(target, all...); err != nil {
		return fmt.Errorf("notify: 加载配置: %w", err)
	}
	return nil
}
