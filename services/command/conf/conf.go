// Package conf 提供 command 运行和迁移配置，环境变量使用 IOT_COMMAND_ 前缀。
package conf

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/rulecommand"
	"github.com/linxin2429/Starling/pkg/scriptclient"
)

// Name 标识服务、内部调用者和消息发布者。
const Name = "command"

// EnvPrefix 是配置加载器的环境变量前缀。
const EnvPrefix = "IOT_COMMAND_"

// Config 是 command 运行时配置。
type Config struct {
	Grant              GrantConfig          `koanf:"grant"`
	App                app.Config           `koanf:"app"`
	GRPC               grpcx.ServerConfig   `koanf:"grpc"`
	DB                 db.Config            `koanf:"db"`
	Purge              purge.Config         `koanf:"purge"` // 指令清理专用凭据，关闭清理时可省略。
	DBPlatform         db.Config            `koanf:"db_platform"`
	QueryDB            PoolConfig           `koanf:"query_db"`
	Query              QueryConfig          `koanf:"query"`
	Migrate            MigrateConfig        `koanf:"migrate"`
	NATS               mq.Config            `koanf:"nats"`
	Leader             leader.Config        `koanf:"leader"`
	Outbox             outbox.RelayConfig   `koanf:"outbox"`
	Cache              cache.Config         `koanf:"cache"`
	Rule               grpcx.ClientConfig   `koanf:"rule"`
	Internal           InternalConfig       `koanf:"internal"`
	RuleAction         RuleActionConfig     `koanf:"rule_action"`
	Jobs               JobsConfig           `koanf:"jobs"`
	RuleCommandTargets rulecommand.Targets  `koanf:"rule_command_targets"`
	Rollout            rollout.Config       `koanf:"rollout"`
	IAM                grpcx.ClientConfig   `koanf:"iam"`
	Device             grpcx.ClientConfig   `koanf:"device"`
	Product            grpcx.ClientConfig   `koanf:"product"`
	ProductCache       ProductCacheConfig   `koanf:"product_cache"`
	Scheduler          SchedulerConfig      `koanf:"scheduler"`
	Script             scriptclient.Config  `koanf:"script"`
	PrincipalToken     PrincipalTokenConfig `koanf:"principal_token"`
	ServiceToken       ServiceTokenConfig   `koanf:"service_token"`
	Pagination         PaginationConfig     `koanf:"pagination"`
	Sync               SyncConfig           `koanf:"sync"`
	Async              AsyncConfig          `koanf:"async"`
	Queue              QueueConfig          `koanf:"queue"`
	Resend             ResendConfig         `koanf:"resend"`
	Finalize           FinalizeConfig       `koanf:"finalize"`
	TimerRegister      TimerConfig          `koanf:"timer_register"`
	QueueRebuild       RebuildConfig        `koanf:"queue_rebuild"`
	Stats              StatsConfig          `koanf:"stats"`
	Broadcast          BroadcastConfig      `koanf:"broadcast"`
	Retention          time.Duration        `koanf:"retention"`
}

// PoolConfig 是由业务池派生的查询池参数。
type PoolConfig struct {
	MaxConns int32 `koanf:"max_conns"`
}

// QueryConfig 设定列表查询的预算。
type QueryConfig struct {
	StatementTimeout     time.Duration `koanf:"statement_timeout"`
	ConcurrencyPerTenant int           `koanf:"concurrency_per_tenant"`
}

// MigrateConfig 是迁移与月分区维护共用的直连配置。
type MigrateConfig struct {
	db.Config    `koanf:",squash"`
	AppRole      string `koanf:"app_role"`
	PlatformRole string `koanf:"platform_role"`
}

// GrantConfig 对应 P3 统一授权上限。每次规则写出仅使用单次派发许可。
type GrantConfig struct {
	RenewInterval time.Duration `koanf:"renew_interval"`
	MaxAge        time.Duration `koanf:"max_age"`
	DispatchTTL   time.Duration `koanf:"dispatch_ttl"`
}

// InternalConfig 仅允许规则服务调用两个受限命令方法。
type InternalConfig struct {
	Callers map[string][]string `koanf:"callers"`
}

// RuleActionConfig 指定不分区的规则动作凭据的最短保留时长。
type RuleActionConfig struct {
	Retention time.Duration `koanf:"retention"`
}

// JobsConfig 指定任务结束后的最短保留时长。
type JobsConfig struct {
	Retention time.Duration `koanf:"retention"`
}

// PrincipalTokenConfig 仅接收网关与规则服务的分权签名公钥。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
	TrustedClientInfoIssuers   []string                           `koanf:"trusted_client_info_issuers"`
}

// ServiceKey 是按 kid 登记的签名密钥。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// ServiceTokenConfig 指定出站身份使用的私钥。
type ServiceTokenConfig struct {
	Active string                `koanf:"active"`
	Keys   map[string]ServiceKey `koanf:"keys"`
}

// PaginationConfig 允许在轮换窗口内用旧密钥验签。
type PaginationConfig struct {
	Key         string `koanf:"key" secret:"min=32"`
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// ProductCacheConfig 控制配置复核与校验器内存上限。
type ProductCacheConfig struct {
	TTL                time.Duration `koanf:"ttl"`
	NegativeTTL        time.Duration `koanf:"negative_ttl"`
	RefreshRate        int           `koanf:"refresh_rate"`
	CompiledMaxEntries int           `koanf:"compiled_max_entries"`
	CompiledMaxBytes   int64         `koanf:"compiled_max_bytes"`
}

// SchedulerConfig 包括内部 gRPC 客户端和登记、取消共用的熔断器。
type SchedulerConfig struct {
	grpcx.ClientConfig `koanf:",squash"`
	Breaker            BreakerConfig `koanf:"breaker"`
}

// BreakerConfig 指定连续失败阈值和半开间隔。
type BreakerConfig struct {
	Failures uint32        `koanf:"failures"`
	Timeout  time.Duration `koanf:"timeout"`
}

// SyncConfig 是同步调用的默认等待时间与并发上限。
type SyncConfig struct {
	DefaultTimeout       time.Duration `koanf:"default_timeout"`
	MaxInflight          int           `koanf:"max_inflight"`
	MaxInflightPerTenant int           `koanf:"max_inflight_per_tenant"`
}

// AsyncConfig 为异步调用设置默认有效期。
type AsyncConfig struct {
	DefaultTTL time.Duration `koanf:"default_ttl"`
}

// QueueConfig 限制单设备的排队条数。
type QueueConfig struct {
	MaxLength int `koanf:"max_length"`
}

// ResendConfig 控制上线延时、单轮指令数和续批间隔。
type ResendConfig struct {
	Delay    time.Duration `koanf:"delay"`
	Batch    int           `koanf:"batch"`
	Interval time.Duration `koanf:"interval"`
}

// FinalizeConfig 是指令到期终结和重新投递参数。
type FinalizeConfig struct {
	Interval       time.Duration `koanf:"interval"`
	Grace          time.Duration `koanf:"grace"`
	MaxAttempts    int64         `koanf:"max_attempts"`
	RedispatchRate int           `koanf:"redispatch_rate"`
}

// TimerConfig 为定时器登记设置批次与每秒配额。
type TimerConfig struct {
	Batch              int `koanf:"batch"`
	RetryRatePerTenant int `koanf:"retry_rate_per_tenant"`
}

// RebuildConfig 指定键槽代标记检查和周期核对频率。
type RebuildConfig struct {
	CheckInterval     time.Duration `koanf:"check_interval"`
	ReconcileInterval time.Duration `koanf:"reconcile_interval"`
	DevicesPerSecond  int           `koanf:"devices_per_second"`
}

// StatsConfig 指定平台统计间隔。
type StatsConfig struct {
	Interval time.Duration `koanf:"interval"`
}

// BroadcastConfig 是产品广播每秒限额。
type BroadcastConfig struct {
	Rate int `koanf:"rate"`
}

// DefaultConfig 对应详细设计第 11 节。脚本池、连接地址和密钥由部署侧提供。
func DefaultConfig() Config {
	defaults := productclient.DefaultOptions()
	c := Config{
		Grant: GrantConfig{RenewInterval: 2 * time.Second, MaxAge: 5 * time.Second, DispatchTTL: time.Second},
		App:   app.DefaultConfig(Name), GRPC: grpcx.DefaultServerConfig(),
		DB: db.DefaultConfig(Name), DBPlatform: db.DefaultConfig(Name + "-platform"),
		QueryDB: PoolConfig{MaxConns: 8},
		Query:   QueryConfig{StatementTimeout: 3 * time.Second, ConcurrencyPerTenant: 2},
		Migrate: MigrateConfig{
			Config: db.DefaultMigrateConfig(Name), AppRole: "command_app", PlatformRole: "command_platform",
		},
		NATS:   mq.DefaultConfig(),
		Outbox: outbox.RelayConfig{BatchSize: 2000, Retention: 24 * time.Hour, InboxRetention: -1},
		Cache:  cache.DefaultConfig(Name),
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig: authn.DefaultPrincipalTokenConfig(), TrustedClientInfoIssuers: []string{"apigw"},
		},
		IAM: client("iam", time.Second), Device: client("device", 5*time.Second),
		Product: client("product", time.Second), Rule: client("rule-eval", time.Second),
		RuleAction: RuleActionConfig{Retention: 30 * 24 * time.Hour},
		Jobs:       JobsConfig{Retention: 90 * 24 * time.Hour},
		Scheduler: SchedulerConfig{
			ClientConfig: client("scheduler", time.Second),
			Breaker:      BreakerConfig{Failures: 5, Timeout: 5 * time.Second},
		},
		Script: scriptclient.Config{MaxInFlightPerTenant: 2, TenantWait: time.Second},
		ProductCache: ProductCacheConfig{
			TTL: defaults.TTL, NegativeTTL: defaults.NegativeTTL, RefreshRate: defaults.RefreshRate,
			CompiledMaxEntries: 2000, CompiledMaxBytes: 128 << 20,
		},
		Sync:  SyncConfig{DefaultTimeout: 5 * time.Second, MaxInflight: 2000, MaxInflightPerTenant: 200},
		Async: AsyncConfig{DefaultTTL: 24 * time.Hour}, Queue: QueueConfig{MaxLength: 100},
		Resend: ResendConfig{Delay: 5 * time.Second, Batch: 5, Interval: time.Second},
		Finalize: FinalizeConfig{
			Interval: 30 * time.Second, Grace: 30 * time.Second,
			MaxAttempts: 10, RedispatchRate: 200,
		},
		TimerRegister: TimerConfig{Batch: 500, RetryRatePerTenant: 200},
		QueueRebuild: RebuildConfig{
			CheckInterval: 30 * time.Second, ReconcileInterval: 10 * time.Minute, DevicesPerSecond: 2000,
		},
		Stats: StatsConfig{Interval: time.Minute}, Broadcast: BroadcastConfig{Rate: 1}, Retention: 30 * 24 * time.Hour,
	}
	c.Rule.MaxAttempts = 1
	c.App.Shutdown.Timeout = 40 * time.Second
	c.GRPC.GracefulTimeout, c.GRPC.MaxConnectionAgeGrace = 40*time.Second, 40*time.Second
	c.DB.MaxConns, c.DBPlatform.MaxConns, c.DBPlatform.AllowPlatform = 24, 2, true
	c.NATS.Name, c.NATS.User = Name, Name
	c.Cache.Username, c.Cache.MaxRetries = Name, -1
	c.Cache.ReadTimeout, c.Cache.WriteTimeout = 200*time.Millisecond, 200*time.Millisecond
	return c
}

func client(name string, timeout time.Duration) grpcx.ClientConfig {
	cfg := grpcx.DefaultClientConfig("dns:///" + name + ":9000")
	cfg.Timeout = timeout
	return cfg
}

// QueryPoolConfig 独立查询池使用同一租户账号，语句超时在事务内单独设置。
func (c Config) QueryPoolConfig() db.Config {
	query := c.DB
	query.MinConns, query.MaxConns = 0, c.QueryDB.MaxConns
	query.ApplicationName = Name + "-query"
	return query
}

// Partitions 返回约定的事件分区数。
func (c Config) Partitions() int {
	if c.NATS.Partitions > 0 {
		return c.NATS.Partitions
	}
	return mq.DefaultPartitions
}

// ProductCacheOptions 绑定服务时钟及注册表。
func (c Config) ProductCacheOptions(clk clock.Clock, reg prometheus.Registerer) productclient.Options {
	o := productclient.DefaultOptions()
	o.TTL, o.NegativeTTL, o.RefreshRate = c.ProductCache.TTL, c.ProductCache.NegativeTTL, c.ProductCache.RefreshRate
	o.Clock, o.Registerer = clk, reg
	return o
}

// IsProd 决定是否启用生产模式的密钥检查和保护。
func (c Config) IsProd() bool { return c.App.IsProd() }
