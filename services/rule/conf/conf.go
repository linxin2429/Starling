// Package conf 校验规则执行单元和受限外发单元各自的运行时凭据与连接。
package conf

import (
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/pkg/scriptclient"
)

// Name 为镜像、CLI 和执行单元的逻辑身份。
const Name = "rule"

// EnvPrefix 用于加载规则服务的环境变量。
const EnvPrefix = "IOT_RULE_"

// Config 的两个单元互斥，sink 只有本组 PG、NATS 和回调签名凭据。
type Config struct {
	Rollout            rollout.Config       `koanf:"rollout"`
	AdvancedRules      bool                 `koanf:"advanced_rules"`
	Units              string               `koanf:"units"`
	App                app.Config           `koanf:"app"`
	DB                 db.Config            `koanf:"db"`
	Purge              purge.Config         `koanf:"purge"` // 仅 eval 持有清理凭据，关闭清理时可省略。
	DBPlatform         db.Config            `koanf:"db_platform"`
	DEKDB              db.Config            `koanf:"dek_db"`
	Migrate            MigrateConfig        `koanf:"migrate"`
	NATS               mq.Config            `koanf:"nats"`
	GRPC               grpcx.ServerConfig   `koanf:"grpc"`
	Leader             leader.Config        `koanf:"leader"`
	Outbox             outbox.RelayConfig   `koanf:"outbox"`
	ArchiveOutbox      outbox.RelayConfig   `koanf:"archive_outbox"`
	KMS                crypto.KMSConfig     `koanf:"kms"`
	Cache              *cache.Config        `koanf:"cache"`
	QuotaCache         QuotaCacheConfig     `koanf:"quota_cache"`
	PrincipalToken     PrincipalTokenConfig `koanf:"principal_token"`
	ServiceToken       ServiceTokenConfig   `koanf:"service_token"`
	Internal           InternalConfig       `koanf:"internal"`
	Pagination         PaginationConfig     `koanf:"pagination"`
	IAM                grpcx.ClientConfig   `koanf:"iam"`
	Device             grpcx.ClientConfig   `koanf:"device"`
	Product            grpcx.ClientConfig   `koanf:"product"`
	Command            grpcx.ClientConfig   `koanf:"command"`
	Alarm              grpcx.ClientConfig   `koanf:"alarm"`
	Scheduler          grpcx.ClientConfig   `koanf:"scheduler"`
	Notify             grpcx.ClientConfig   `koanf:"notify"`
	Data               grpcx.ClientConfig   `koanf:"data"`
	Rule               grpcx.ClientConfig   `koanf:"rule"`
	Script             scriptclient.Config  `koanf:"script"`
	Latest             LatestConfig         `koanf:"latest"`
	RuleCommandTargets rulecommand.Targets  `koanf:"rule_command_targets"`
	Sink               Sink                 `koanf:"sink"`
	Subscription       Subscription         `koanf:"subscription"`
	Workflow           Workflow             `koanf:"workflow"`
	Telemetry          Telemetry            `koanf:"telemetry"`
}

// MigrateConfig 独立于运行账号，分区维护也只使用此连接。
type MigrateConfig struct {
	db.Config    `       koanf:",squash"`
	AppRole      string `koanf:"app_role"`
	PlatformRole string `koanf:"platform_role"`
	SinkRole     string `koanf:"sink_role"`
}

// InternalConfig 将入站 SERVICE 身份限制到方法。
type InternalConfig struct {
	Callers map[string][]string `koanf:"callers"`
}

// PrincipalTokenConfig 保留各调用方的签名公钥与网关客户端信息信任范围。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
	TrustedClientInfoIssuers   []string                           `koanf:"trusted_client_info_issuers"`
}

// ServiceTokenConfig 轮换时只有 Active 密钥用于签名。
type ServiceTokenConfig struct {
	Active string                `koanf:"active"`
	Keys   map[string]ServiceKey `koanf:"keys"`
}

// ServiceKey 为工作负载专用签名密钥。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// PaginationConfig 的旧密钥仅用于验签。
type PaginationConfig struct {
	Key         string `koanf:"key"          secret:"optional,min=32"`
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// LatestConfig 将规则侧最新值读取约束到 data-writer 的证明代。
type LatestConfig struct {
	ProofEpoch string `koanf:"proof_epoch"`
}

// QuotaCacheConfig 是每个执行副本共用的套餐限额缓存参数。
type QuotaCacheConfig struct {
	TTL      time.Duration `koanf:"ttl"`
	Capacity int           `koanf:"capacity"`
}

// DefaultConfig 仅给出连接与运行参数，所有凭据及命令白名单均须显式提供。
func DefaultConfig() Config {
	c := Config{
		Units: "eval",
		App:   app.DefaultConfig(Name),
		GRPC:  grpcx.DefaultServerConfig(),
		DB: db.DefaultConfig(
			Name,
		),
		DBPlatform: db.DefaultConfig(Name + "-platform"),
		DEKDB:      db.DefaultConfig(Name + "-dek"),
		Migrate: MigrateConfig{
			Config:       db.DefaultMigrateConfig(Name),
			AppRole:      "rule_app",
			PlatformRole: "rule_platform",
			SinkRole:     "rule_sink_app",
		},
		KMS:        crypto.DefaultKMSConfig(),
		NATS:       mq.DefaultConfig(),
		Cache:      new(cache.DefaultConfig(Name)),
		QuotaCache: QuotaCacheConfig{TTL: 5 * time.Minute, Capacity: 20_000},
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig:     authn.DefaultPrincipalTokenConfig(),
			TrustedClientInfoIssuers: []string{"apigw"},
		},
		Outbox:        outbox.RelayConfig{BatchSize: 2000},
		ArchiveOutbox: outbox.RelayConfig{BatchSize: 500},
		IAM: client(
			"iam",
			time.Second,
		),
		Device:  client("device", 5*time.Second),
		Product: client("product", 2*time.Second),
		Command: client(
			"command",
			3*time.Second,
		),
		Scheduler: client("scheduler", time.Second),
		Alarm:     client("alarm", 3*time.Second),
		Notify: client(
			"notify-api",
			3*time.Second,
		),
		Data: client("data-api", 5*time.Second),
		Rule: client("rule-eval", time.Second),
		Script: scriptclient.Config{
			DraftTimeout: 5 * time.Second, MaxInFlightPerTenant: 2,
			Pools: map[string]grpcx.ClientConfig{"r0": client("script-r0", 2*time.Second)},
		},
		Sink:         defaultSink(),
		Workflow:     defaultWorkflow(),
		Subscription: defaultSubscription(),
	}
	c.App.Shutdown.Timeout = 45 * time.Second
	c.GRPC.GracefulTimeout, c.GRPC.MaxConnectionAgeGrace = 40*time.Second, 40*time.Second
	c.DB.MaxConns, c.DBPlatform.MaxConns, c.DEKDB.MaxConns = 32, 2, 3
	c.DBPlatform.AllowPlatform = true
	c.NATS.Name, c.NATS.User = "rule-eval", "rule-eval"
	c.Cache.Username, c.Cache.MaxRetries = Name, -1
	return c
}

func client(service string, timeout time.Duration) grpcx.ClientConfig {
	c := grpcx.DefaultClientConfig("dns:///" + service + ":9000")
	c.Timeout, c.MaxAttempts = timeout, 1
	return c
}

// Identity 取独立工作负载的 SERVICE 身份。
func (c Config) Identity() string {
	if c.Units == "sink" {
		return "rule-sink-" + c.Sink.Group
	}
	return Name
}

// IsProd 决定是否启用生产密钥检查。
func (c Config) IsProd() bool { return c.App.IsProd() }
