// Package conf 负责 data 两个部署单元的配置、安全检查与迁移作业的最小配置。
package conf

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// 两个单元共用服务身份和配置前缀，运行期凭据由部署清单按单元注入。
const (
	Name           = "data"
	EnvPrefix      = "IOT_DATA_"
	UnitWriter     = "writer"
	UnitAPI        = "api"
	HandlerTimeout = 30 * time.Second
)

// Config 是 data serve 的运行参数。units 由部署时指定，只有开发环境允许合并。
type Config struct {
	Units          []string             `koanf:"units"`
	App            app.Config           `koanf:"app"`
	Rollout        rollout.Config       `koanf:"rollout"`
	GRPC           grpcx.ServerConfig   `koanf:"grpc"`
	DB             db.Config            `koanf:"db"`
	Purge          purge.Config         `koanf:"purge"` // 仅 writer 持有清理凭据，关闭清理时可省略。
	DBPlatform     db.Config            `koanf:"db_platform"`
	Migrate        MigrateConfig        `koanf:"migrate"`
	NATS           mq.Config            `koanf:"nats"`
	Leader         leader.Config        `koanf:"leader"`
	Outbox         outbox.RelayConfig   `koanf:"outbox"`
	TDReader       tdx.Config           `koanf:"tdengine_reader"`
	TDengine       TDengineConfig       `koanf:"tdengine"`
	Writer         WriterConfig         `koanf:"writer"`
	Telemetry      TelemetryConfig      `koanf:"telemetry"`
	Schema         SchemaConfig         `koanf:"schema"`
	Latest         LatestConfig         `koanf:"latest"`
	Cache          cache.Config         `koanf:"cache"`
	Route          RouteConfig          `koanf:"route"`
	Query          QueryConfig          `koanf:"query"`
	DLQ            DLQConfig            `koanf:"dlq"`
	IAM            grpcx.ClientConfig   `koanf:"iam"`
	Product        grpcx.ClientConfig   `koanf:"product"`
	Device         grpcx.ClientConfig   `koanf:"device"`
	Scheduler      grpcx.ClientConfig   `koanf:"scheduler"`
	OSS            oss.Config           `koanf:"oss"`
	Internal       InternalConfig       `koanf:"internal"`
	Export         ExportConfig         `koanf:"export"`
	Rollup         RollupConfig         `koanf:"rollup"`
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	ServiceToken   ServiceTokenConfig   `koanf:"service_token"`
	Pagination     PaginationConfig     `koanf:"pagination"`
}

// TDengineConfig 中写端和查询端使用不同账号和端点。
type TDengineConfig struct {
	tdx.Config `koanf:",squash"`
	Breaker    BreakerConfig `koanf:"breaker"`
}

// BreakerConfig 控制连续失败熔断；Valkey 以 Window 内累计失败判定分片故障。
type BreakerConfig struct {
	Failures         int           `koanf:"failures"`
	Successes        int           `koanf:"successes"`
	ProbeInterval    time.Duration `koanf:"probe_interval"`
	ProbeMaxInterval time.Duration `koanf:"probe_max_interval"`
	Window           time.Duration `koanf:"window"`
}

// WriterConfig 为批量写入、核对指令、等待结构补偿的预算和依赖熔断参数。
type WriterConfig struct {
	Ingest             IngestConfig  `koanf:"ingest"`
	BatchTimeout       time.Duration `koanf:"batch_timeout"`
	SchemaWait         time.Duration `koanf:"schema_wait"`
	CmdlogBatchTimeout time.Duration `koanf:"cmdlog_batch_timeout"`
	CmdlogReadTimeout  time.Duration `koanf:"cmdlog_read_timeout"`
	ProductBreaker     BreakerConfig `koanf:"product_breaker"`
	SchemaBreaker      BreakerConfig `koanf:"schema_breaker"`
}

// TelemetryConfig 决定是否读取遥测日志。启用后仍须由 iotctl 登记读者才会开始处理。
// 登记之后不能只关闭它，否则窗口会漏算日志中的上报，data-writer 会拒绝启动。
type TelemetryConfig struct {
	Enabled bool `koanf:"enabled"`
}

// SchemaConfig 是超级表结构核对参数。
type SchemaConfig struct {
	CheckInterval time.Duration `koanf:"check_interval"`
}

// LatestConfig 是最新值写入与异步回填参数。
type LatestConfig struct {
	ProofEpoch          string        `koanf:"proof_epoch"`
	BackfillConcurrency int           `koanf:"backfill_concurrency"`
	BackfillQueue       int           `koanf:"backfill_queue"`
	BackfillWait        time.Duration `koanf:"backfill_wait"`
	Breaker             BreakerConfig `koanf:"breaker"`
}

// RouteConfig 是档位路由的本地刷新、全量对账和生效延迟。
type RouteConfig struct {
	RefreshInterval   time.Duration `koanf:"refresh_interval"`
	ReconcileInterval time.Duration `koanf:"reconcile_interval"`
	ActivationDelay   time.Duration `koanf:"activation_delay"`
}

// QueryConfig 是北向查询的资源预算，名额按语句读取的设备数折算。
type QueryConfig struct {
	Timeout              time.Duration      `koanf:"timeout"`
	ConcurrencyPerTenant int                `koanf:"concurrency_per_tenant"`
	RequestParallelism   int                `koanf:"request_parallelism"`
	MaxResponseBytes     int                `koanf:"max_response_bytes"`
	Breaker              QueryBreakerConfig `koanf:"breaker"`
}

// QueryBreakerConfig 只在独立探测也失败时累计查询超时。
type QueryBreakerConfig struct {
	Failures     int           `koanf:"failures"`
	OpenDuration time.Duration `koanf:"open_duration"`
	ProbeTimeout time.Duration `koanf:"probe_timeout"`
}

// DLQConfig 约束单步重放数与活动任务数。
type DLQConfig struct {
	ReplayStepSize int `koanf:"replay_step_size"`
	MaxActiveTasks int `koanf:"max_active_tasks"`
}

// PaginationConfig 为页令牌签名密钥，仅 data-api 使用。
type PaginationConfig struct {
	Key         string `koanf:"key" secret:"optional,min=32"`
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// PrincipalTokenConfig 绑定网关用户和应用令牌与 rule 服务身份。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
}

// ServiceTokenConfig 是向 iam、product、device 发起内部请求时使用的签名密钥集。
type ServiceTokenConfig struct {
	Active string                `koanf:"active"`
	Keys   map[string]ServiceKey `koanf:"keys"`
}

// ServiceKey 是一把经文件注入的 PKCS#8 PEM 私钥。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// DefaultConfig 返回共用默认值，端点、账号与密钥由部署方配置。
func DefaultConfig() Config {
	breaker := BreakerConfig{
		Failures: 3, Successes: 2, ProbeInterval: 5 * time.Second, ProbeMaxInterval: 30 * time.Second,
	}
	c := Config{
		App: app.DefaultConfig(Name), GRPC: grpcx.DefaultServerConfig(),
		DB: db.DefaultConfig(Name), DBPlatform: db.DefaultConfig(Name + "-platform"),
		Migrate: MigrateConfig{
			Config:  db.DefaultMigrateConfig(Name),
			AppRole: "data_app", PlatformRole: "data_platform", WriterRole: "data_writer_app",
		},
		NATS: mq.DefaultConfig(), Cache: cache.DefaultConfig(Name),
		TDengine: TDengineConfig{Config: tdx.DefaultConfig(), Breaker: breaker},
		Writer: WriterConfig{
			Ingest:       IngestConfig{PlanMaintainerNATS: mq.DefaultConfig()},
			BatchTimeout: 10 * time.Second, SchemaWait: 5 * time.Second,
			CmdlogBatchTimeout: 8 * time.Second, CmdlogReadTimeout: 3 * time.Second,
			ProductBreaker: breaker, SchemaBreaker: breaker,
		},
		Schema: SchemaConfig{CheckInterval: time.Hour},
		Latest: LatestConfig{
			BackfillConcurrency: 8, BackfillQueue: 20000, BackfillWait: 10 * time.Second,
			Breaker: BreakerConfig{
				Failures: 10, Window: 10 * time.Second,
				ProbeInterval: 2 * time.Second, Successes: 2,
			},
		},
		Route: RouteConfig{
			RefreshInterval: 30 * time.Second, ReconcileInterval: 10 * time.Minute,
			ActivationDelay: 2 * time.Minute,
		},
		Query: QueryConfig{
			Timeout: 4 * time.Second, ConcurrencyPerTenant: 8, RequestParallelism: 4, MaxResponseBytes: 2 << 20,
			Breaker: QueryBreakerConfig{Failures: 5, OpenDuration: 10 * time.Second, ProbeTimeout: time.Second},
		},
		DLQ: DLQConfig{ReplayStepSize: 100, MaxActiveTasks: 3},
		IAM: grpcx.DefaultClientConfig("dns:///iam:9000"), Product: grpcx.DefaultClientConfig("dns:///product:9000"),
		Device:    grpcx.DefaultClientConfig("dns:///device:9000"),
		OSS:       oss.DefaultConfig(),
		Scheduler: grpcx.DefaultClientConfig("dns:///scheduler:9000"),
		Internal: InternalConfig{Callers: map[string][]string{
			"rule": {"data:property:aggregate", "data:ruleExecution:read", "data:ruleExecution:batchCheck"},
		}},
		Export: ExportConfig{
			MaxActiveTasks: 2, MaxDailyTasks: 10, Concurrency: 2, DownloadTTL: 5 * time.Minute,
		},
		Rollup: RollupConfig{
			MaxPolicies: 100, MaxSeries: 100000, DispatchInterval: 5 * time.Second, WriteInterval: 10 * time.Second,
		},
		PrincipalToken: PrincipalTokenConfig{PrincipalTokenConfig: authn.DefaultPrincipalTokenConfig()},
	}
	c.Scheduler.Timeout = 2 * time.Second
	c.App.Shutdown.Timeout = 45 * time.Second
	c.DB.MaxConns = 10
	c.DBPlatform.MaxConns, c.DBPlatform.AllowPlatform = 2, true
	c.NATS.Name = Name
	c.TDengine.ReadTimeout = 12 * time.Second
	c.TDengine.WriteConnsPerDB, c.TDengine.MaxStmtsPerConn = 16, 256
	// 单元相关的默认连接数由 TDConfig 确定；空闲池保留 16 条，避免并发与超时下反复重建 WebSocket 连接。
	c.TDengine.MaxOpenConns, c.TDengine.MaxIdleConns = 0, 16
	c.TDReader = c.TDengine.Config
	c.TDReader.User, c.TDReader.MaxOpenConns = tdx.ReaderAccount, 32
	c.Writer.ProductBreaker.Failures, c.Writer.ProductBreaker.Successes = 5, 3
	c.IAM.Timeout, c.Product.Timeout, c.Device.Timeout = time.Second, time.Second, 5*time.Second
	return c
}

// Has 报告指定单元是否启用。
func (c *Config) Has(unit string) bool { return slices.Contains(c.Units, unit) }

// IsProd 报告配置是否用于生产。
func (c *Config) IsProd() bool { return c.App.IsProd() }

// TDConfig 返回按单元补全默认连接数的配置。api 的连接池须可容纳四个租户的名额。
func (c *Config) TDConfig() tdx.Config {
	cfg := c.TDengine.Config
	if cfg.MaxOpenConns == 0 {
		cfg.MaxOpenConns = 24
		if !c.Has(UnitWriter) {
			cfg.MaxOpenConns = 32
		}
	}
	cfg.MaxIdleConns = min(cfg.MaxIdleConns, cfg.MaxOpenConns)
	return cfg
}

// ReaderConfig 返回只读单元的独立查询连接配置。开发合并部署也通过专用实例查询。
func (c *Config) ReaderConfig() tdx.Config {
	if c.Has(UnitWriter) && c.Has(UnitAPI) {
		cfg := c.TDReader
		cfg.MaxIdleConns = min(cfg.MaxIdleConns, cfg.MaxOpenConns)
		return cfg
	}
	return c.TDConfig()
}

// Validate 核对服务身份、凭据隔离与各阶段时间预算。
func (c *Config) Validate() error {
	errs := []error{
		c.App.Validate(), c.Rollout.Validate(c.App.Env), c.DB.Validate(), c.NATS.Validate(), c.Leader.Validate(),
		c.Cache.Validate(), c.TDConfig().Validate(), c.validateAnalytics(), c.validateUnits(), c.validateTokens(),
	}
	if c.DB.AllowPlatform {
		errs = append(errs, errors.New("db 不得启用平台模式"))
	}
	if c.Route.RefreshInterval <= 0 || c.Route.ActivationDelay/3 < c.Route.RefreshInterval {
		errs = append(errs, errors.New("route.activation_delay 不得低于 refresh_interval 的三倍"))
	}
	if c.IAM.Target == "" || c.Product.Target == "" || c.IAM.Timeout <= 0 || c.Product.Timeout <= 0 {
		errs = append(errs, errors.New("iam 与 product 的 target 和 timeout 必须有效"))
	}
	if c.Has(UnitWriter) {
		errs = append(errs, c.validateWriter())
	}
	if c.Has(UnitAPI) {
		errs = append(errs, c.validateAPI())
	}
	return errors.Join(errs...)
}

func (c *Config) validateUnits() error {
	writer, api := c.Has(UnitWriter), c.Has(UnitAPI)
	if !validUnits(c.Units) {
		return errors.New("units 必须为 writer 或 api，不得重复")
	}
	if writer && api && c.App.StrictSecrets() {
		return errors.New("预发布和生产环境的 units 须单独部署")
	}
	if !writer && c.Purge.DB.Password != "" {
		return errors.New("data-api 禁止加载清理口令")
	}
	if writer && api {
		if c.TDReader.User != tdx.ReaderAccount || c.TDReader.Password == "" {
			return errors.New("合并部署须额外配置 tdengine_reader 凭据")
		}
		if err := c.TDReader.Validate(); err != nil {
			return fmt.Errorf("tdengine_reader: %w", err)
		}
	}
	return c.validateAccounts(writer)
}

func validUnits(units []string) bool {
	switch len(units) {
	case 1:
		return units[0] == UnitWriter || units[0] == UnitAPI
	case 2:
		return slices.Contains(units, UnitWriter) && slices.Contains(units, UnitAPI)
	default:
		return false
	}
}

func (c *Config) validateAccounts(writer bool) error {
	if c.IsProd() && len(slices.Compact(slices.Sorted(slices.Values(c.TDengine.Endpoints)))) < 2 {
		return errors.New("生产环境 tdengine.endpoints 须至少两个不同端点")
	}
	user, tdUser := "data-api", tdx.ReaderAccount
	if writer {
		user, tdUser = "data-writer", tdx.WriterAccount
	}
	if c.TDengine.User != tdUser || c.TDengine.Password == "" {
		return fmt.Errorf("tdengine.user 须为 %s 且须配置口令", tdUser)
	}
	if c.App.StrictSecrets() && (c.NATS.User != user || c.Cache.Username != user) {
		return fmt.Errorf("nats.user 与 cache.username 须为 %s", user)
	}
	return nil
}

func (c *Config) validateTokens() error {
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.Audience != authn.DefaultPrincipalTokenConfig().Audience || pt.Leeway < 0 ||
		pt.TTL <= 0 || pt.TTL > time.Minute {
		return errors.New("principal_token 的签发方、受众或时限无效")
	}
	if _, err := c.ServiceToken.KeySet(); err != nil {
		return err
	}
	if !c.Has(UnitAPI) {
		return nil
	}
	for _, kc := range pt.Keys {
		switch kc.Service {
		case "apigw":
		case "rule":
			if !slices.Equal(kc.PrincipalTypes, []string{"service"}) {
				return errors.New("rule 只能签发 service 令牌")
			}
		default:
			return errors.New("principal_token.keys 仅允许 apigw 和 rule 签发")
		}
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("principal_token.keys: %w", err)
	}
	return nil
}

// KeySet 加载并校验服务签名密钥，kid 与环境变量的小写键一致。
func (s ServiceTokenConfig) KeySet() (*authn.KeySet, error) {
	if s.Keys[s.Active].PrivateKey == "" || s.Active == "" {
		return nil, errors.New("service_token.active 必须指向有效的私钥")
	}
	ks := authn.KeySetConfig{Active: s.Active}
	kidPattern := regexp.MustCompile(`^[a-z0-9]{1,32}$`)
	for _, k := range slices.Sorted(maps.Keys(s.Keys)) {
		if !kidPattern.MatchString(k) {
			return nil, errors.New("service_token.keys 的 kid 必须由小写字母数字组成")
		}
		ks.Keys = append(ks.Keys, authn.KeyConfig{ID: k, PrivateKey: s.Keys[k].PrivateKey})
	}
	keys, err := authn.NewKeySetFromConfig(ks)
	if err != nil {
		return nil, fmt.Errorf("service_token.keys: %w", err)
	}
	return keys, nil
}

func (c *Config) validateWriter() error {
	w := c.Writer
	errs := []error{c.Outbox.Validate(), w.validateTimeouts(), w.Ingest.validate(c.Latest.ProofEpoch, c.IsProd())}
	if c.Telemetry.Enabled {
		if w.Ingest.SourceEpoch == "" {
			errs = append(errs, errors.New("telemetry.enabled 需要有效的 writer.ingest.source_epoch"))
		}
		if err := mq.CheckTelemetryPartitions(c.NATS.Partitions); err != nil {
			errs = append(errs, fmt.Errorf("telemetry: %w", err))
		}
	}
	for name, b := range map[string]BreakerConfig{
		"tdengine.breaker": c.TDengine.Breaker, "writer.product_breaker": w.ProductBreaker,
		"writer.schema_breaker": w.SchemaBreaker, "latest.breaker": c.Latest.Breaker,
	} {
		if b.Failures <= 0 || b.Successes <= 0 || b.ProbeInterval <= 0 ||
			name != "latest.breaker" && b.ProbeMaxInterval < b.ProbeInterval {
			errs = append(errs, fmt.Errorf("%s 的阈值和探测间隔不正确", name))
		}
	}
	l := c.Latest
	if min(l.BackfillConcurrency, l.BackfillQueue) <= 0 || l.BackfillWait <= 0 || l.Breaker.Window <= 0 {
		errs = append(errs, errors.New("latest 的回填并发、队列、等待时限及统计窗口必须为正"))
	}
	if c.Route.ReconcileInterval <= 0 || c.Schema.CheckInterval <= 0 {
		errs = append(errs, errors.New("route.reconcile_interval 与 schema.check_interval 必须为正"))
	}
	return errors.Join(errs...)
}

func (w WriterConfig) validateTimeouts() error {
	// 预留攒批及重试期间两次连接关闭的时间。
	durations := []time.Duration{w.BatchTimeout, w.CmdlogReadTimeout, w.CmdlogBatchTimeout, w.SchemaWait}
	if slices.Min(durations) <= 0 || slices.Max(durations) > HandlerTimeout {
		return errors.New("writer 的各超时须在 (0,30s] 内")
	}
	const closeBudget = 2 * time.Second
	if 100*time.Millisecond+2*(w.BatchTimeout+closeBudget)+w.SchemaWait > HandlerTimeout {
		return errors.New("writer.batch_timeout 与 schema_wait 超过处理时限")
	}
	if 200*time.Millisecond+w.CmdlogReadTimeout+2*(w.CmdlogBatchTimeout+closeBudget)+w.SchemaWait > HandlerTimeout {
		return errors.New("writer.cmdlog_read_timeout 与 cmdlog_batch_timeout 超过处理时限")
	}
	return nil
}

func (c *Config) validateAPI() error {
	errs := []error{c.DBPlatform.Validate()}
	if !c.DBPlatform.AllowPlatform {
		errs = append(errs, errors.New("db_platform 必须启用平台模式"))
	}
	if c.GRPC.Addr == "" || c.Device.Target == "" || c.Device.Timeout <= 0 {
		errs = append(errs, errors.New("grpc.addr 和 device 的 target、timeout 必须有效"))
	}
	if len(c.Pagination.Key) < 32 || c.Pagination.PreviousKey != "" && len(c.Pagination.PreviousKey) < 32 {
		errs = append(errs, errors.New("pagination 的密钥长度至少为 32 字节"))
	}
	if c.DLQ.ReplayStepSize < 1 || c.DLQ.ReplayStepSize > 100 || c.DLQ.MaxActiveTasks < 1 || c.DLQ.MaxActiveTasks > 3 {
		errs = append(errs, errors.New("dlq.replay_step_size 须为 1～100，max_active_tasks 须为 1～3"))
	}
	return errors.Join(append(errs, c.Query.validate(c.ReaderConfig().MaxOpenConns))...)
}

func (q QueryConfig) validate(maxConns int) error {
	var errs []error
	if q.Timeout <= 0 || q.Timeout >= 5*time.Second || q.MaxResponseBytes <= 0 || q.MaxResponseBytes >= 4<<20 {
		errs = append(errs, errors.New("query.timeout 须小于 5s，max_response_bytes 须小于 4 MiB，均须为正"))
	}
	if q.RequestParallelism < 1 || q.RequestParallelism > q.ConcurrencyPerTenant ||
		q.ConcurrencyPerTenant > maxConns/4 {
		errs = append(errs, errors.New("query 请求并发不得超出租户名额，租户名额不得超过查询池的四分之一"))
	}
	if q.Breaker.Failures <= 0 || q.Breaker.OpenDuration <= 0 || q.Breaker.ProbeTimeout <= 0 {
		errs = append(errs, errors.New("query.breaker 的阈值与时限必须为正"))
	}
	return errors.Join(errs...)
}

// LoadConfig 加载运行期配置，生产及预发布环境额外校验密钥。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	c := DefaultConfig()
	if err := load(&c, path, opts...); err != nil {
		return Config{}, err
	}
	c.TDengine.Config = c.TDConfig()
	return c, nil
}

func load(target any, path string, opts ...conf.Option) error {
	opt := []conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix),
		conf.WithSecretPolicy(SecretPolicy()),
	}
	if err := conf.Load(target, slices.Concat(opt, opts)...); err != nil {
		return fmt.Errorf("data: 加载配置: %w", err)
	}
	return nil
}
