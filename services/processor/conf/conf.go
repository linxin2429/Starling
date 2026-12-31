package conf

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/scriptclient"
)

// Name 是服务、服务令牌与 CloudEvents 使用的名称。
const Name = "processor"

// EnvPrefix 是配置环境变量前缀。
const EnvPrefix = "IOT_PROCESSOR_"

// Config 是 processor 的进程、依赖、缓存和保护参数。
type Config struct {
	App            app.Config           `koanf:"app"`
	GRPC           grpcx.ServerConfig   `koanf:"grpc"`
	NATS           mq.Config            `koanf:"nats"`
	Cache          cache.Config         `koanf:"cache"`
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	ServiceToken   ServiceTokenConfig   `koanf:"service_token"`
	Product        grpcx.ClientConfig   `koanf:"product"`
	ProductCache   ProductCacheConfig   `koanf:"product_cache"`
	ValidatorCache ValidatorCacheConfig `koanf:"validator_cache"`
	Scheduler      grpcx.ClientConfig   `koanf:"scheduler"`
	Script         ScriptConfig         `koanf:"script"`
	Breaker        Breakers             `koanf:"breaker"`
	ScriptOverride OverrideConfig       `koanf:"script_override"`
	Ingest         IngestConfig         `koanf:"ingest"`
	Telemetry      TelemetryConfig      `koanf:"telemetry"`
}

// VerifySlot 是每个 processor 副本单独分配的关闭检查槽。
type VerifySlot int

// UnmarshalText 保留空值为未配置，避免 Kubernetes 的 pod-index 标签缺失时所有副本误用槽 0。
func (s *VerifySlot) UnmarshalText(raw []byte) error {
	if len(raw) == 0 {
		*s = -1
		return nil
	}
	n, err := strconv.ParseUint(string(raw), 10, 6)
	if err != nil || strconv.FormatUint(n, 10) != string(raw) {
		return errors.New("ingest.verify_slot 必须为规范的 0～63 十进制数")
	}
	*s = VerifySlot(n)
	return nil
}

// IngestConfig 绑定已初始化的来源代、不可变块长与本副本获准的验证槽。
// 未填写来源代时仅执行升级前的协议，不签发资格或处理凭证。
type IngestConfig struct {
	SourceEpoch  string     `koanf:"source_epoch"`
	BlockSize    int64      `koanf:"block_size"`
	VerifySlot   VerifySlot `koanf:"verify_slot"`
	Replicas     int        `koanf:"replicas"`
	BaselinePath string     `koanf:"baseline_path"`
}

// TelemetryConfig 控制遥测日志处理器。启用前须由 iotctl 建流，来源代取自 ingest.source_epoch。
type TelemetryConfig struct {
	Enabled bool `koanf:"enabled"`
}

func (c IngestConfig) validate() error {
	if c.SourceEpoch == "" {
		return nil
	}
	epoch, err := idgen.Parse(c.SourceEpoch)
	if err != nil || epoch.String() != c.SourceEpoch || epoch.Version() != 7 || epoch[8]&0xc0 != 0x80 {
		return errors.New("ingest.source_epoch 必须是规范小写 UUIDv7")
	}
	if !slices.Contains([]int64{4096, 262144, 1048576}, c.BlockSize) {
		return errors.New("ingest.block_size 应为 4096、262144 或 1048576")
	}
	if c.VerifySlot < 0 || c.VerifySlot >= 64 {
		return errors.New("ingest.verify_slot 必须显式分配 0～63")
	}
	if c.Replicas != 1 && c.Replicas != 3 {
		return errors.New("ingest.replicas 必须为 1 或 3")
	}
	if c.BaselinePath == "" {
		return errors.New("ingest.baseline_path 必须指向部署激活清单")
	}
	return nil
}

// ProductCacheConfig 控制配置容量、复核与正负缓存时限。
type ProductCacheConfig struct {
	MaxEntries  int           `koanf:"max_entries"`
	TTL         time.Duration `koanf:"ttl"`
	TTLJitter   float64       `koanf:"ttl_jitter"`
	NegativeTTL time.Duration `koanf:"negative_ttl"`
	RefreshRate int           `koanf:"refresh_rate"`
}

// ValidatorCacheConfig 控制已编译物模型的条目与字节上限。
type ValidatorCacheConfig struct {
	MaxEntries int   `koanf:"max_entries"`
	MaxBytes   int64 `koanf:"max_bytes"`
}

// OverrideConfig 是人工干预控制表同步参数。
type OverrideConfig struct {
	PollInterval time.Duration `koanf:"poll_interval"`
}

// ScriptConfig 单独保留退出中的池，避免存量重试信封失去消费者。
type ScriptConfig struct {
	scriptclient.Config `koanf:",squash"`
	DrainingPools       []string `koanf:"draining_pools"`
}

// PoolNames 返回活跃池和退出中的池，供创建每个池的重试消费组使用。
func (s ScriptConfig) PoolNames() []string {
	names := append(slices.Collect(maps.Keys(s.Pools)), s.DrainingPools...)
	slices.Sort(names)
	return names
}

// ScriptClient 使用统一的池熔断参数。退出中的池不参与新请求路由。
func (c Config) ScriptClient() scriptclient.Config {
	cfg := c.Script.Config
	b := c.Breaker.Pool
	cfg.PoolBreaker = scriptclient.PoolBreaker{
		Failures: b.Failures, CloseSuccesses: b.CloseSuccesses, ProbeInterval: b.ProbeInterval,
		MaxProbeInterval: b.MaxProbeInterval, WatchPeriod: b.WatchPeriod,
	}
	return cfg
}

// DefaultConfig 提供不含凭据和具体脚本池的默认配置。
func DefaultConfig() Config {
	opts := productclient.DefaultOptions()
	c := Config{
		App: app.DefaultConfig(Name), GRPC: grpcx.DefaultServerConfig(),
		NATS: mq.DefaultConfig(), Cache: cache.DefaultConfig(Name),
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig: authn.DefaultPrincipalTokenConfig(), TrustedClientInfoIssuers: []string{"apigw"},
		},
		Product: grpcx.DefaultClientConfig("dns:///product:9000"),
		ProductCache: ProductCacheConfig{
			MaxEntries: 20000, TTL: opts.TTL, TTLJitter: opts.TTLJitter,
			NegativeTTL: opts.NegativeTTL, RefreshRate: opts.RefreshRate,
		},
		ValidatorCache: ValidatorCacheConfig{MaxEntries: 20000, MaxBytes: 256 << 20},
		Scheduler:      grpcx.DefaultClientConfig("dns:///scheduler:9000"),
		Script: ScriptConfig{Config: scriptclient.Config{
			MaxInFlightPerTenant: 2, MaxInFlightPerPool: 32, TenantWait: 200 * time.Millisecond,
		}},
		Breaker: defaultBreakers(), ScriptOverride: OverrideConfig{PollInterval: 5 * time.Second},
		Ingest: IngestConfig{
			BlockSize: 4096, VerifySlot: -1, Replicas: 1, BaselinePath: "/var/lib/starling/ingest/baseline.json",
		},
	}
	c.Product.Timeout, c.Scheduler.Timeout = 2*time.Second, time.Second
	c.NATS.Name, c.NATS.User = Name, Name
	c.Cache.Username, c.Cache.MaxRetries = Name, 1
	c.Cache.DialTimeout, c.Cache.ReadTimeout, c.Cache.WriteTimeout = 500*time.Millisecond,
		500*time.Millisecond, 500*time.Millisecond
	return c
}

// IsProd 将进程环境传给共享密钥检查。
func (c Config) IsProd() bool { return c.App.IsProd() }

// LoadConfig 依次加载默认值、可选 YAML、环境变量和 *_FILE 注入的密钥。
func LoadConfig(file string, opts ...conf.Option) (Config, error) {
	c := DefaultConfig()
	options := append([]conf.Option{conf.WithOptionalFile(file), conf.WithEnvPrefix(EnvPrefix)}, opts...)
	if err := conf.Load(&c, options...); err != nil {
		return Config{}, fmt.Errorf("processor: 加载配置: %w", err)
	}
	return c, nil
}

// Validate 检查关键时限、容量和跨服务配置约束。
func (c Config) Validate() error {
	errs := []error{
		c.App.Validate(), c.NATS.Validate(), c.Cache.Validate(), c.validateTokens(),
		c.validateLimits(), c.validateScripts(), c.Breaker.validate(), c.Ingest.validate(),
	}
	if c.App.Name != Name || c.GRPC.Addr == "" {
		errs = append(errs, errors.New("app.name 应为 processor 且 grpc.addr 不能为空"))
	}
	if c.Product.Target == "" || c.Scheduler.Target == "" {
		errs = append(errs, errors.New("product 和 scheduler 的 target 不能为空"))
	}
	if c.NATS.AsyncMaxPending != 4096 || c.NATS.AsyncPublishTimeout <= 0 {
		errs = append(errs, errors.New("nats.async_max_pending 须为 4096 且 async_publish_timeout 必须为正"))
	}
	if c.Ingest.SourceEpoch != "" && c.App.StrictSecrets() && c.Ingest.Replicas != 3 {
		errs = append(errs, errors.New("预发及生产上行证明必须设置 ingest.replicas=3"))
	}
	if c.NATS.Partitions <= 0 {
		errs = append(errs, errors.New("nats.partitions 必须为正"))
	}
	if c.Telemetry.Enabled {
		if c.Ingest.SourceEpoch == "" {
			errs = append(errs, errors.New("telemetry.enabled 需要同时设置 ingest.source_epoch"))
		}
		errs = append(errs, mq.CheckTelemetryPartitions(c.NATS.Partitions))
	}
	return errors.Join(errs...)
}
