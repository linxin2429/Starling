// Package conf 是 device 的配置结构（设计文档第 11 节）：默认值、校验与加载。环境变量前缀 IOT_DEVICE_，层级用 __；
// 密钥一律经 *_FILE 从 secret 文件注入（CFG-30），预发布和生产环境由 pkg/conf 检查弱口令、占位符与开发密钥指纹。
package conf

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

// Name 是服务名。
const Name = "device"

// EnvPrefix 是环境变量前缀。
const EnvPrefix = "IOT_DEVICE_"

// 内部方法的权限码（设计第 9.2、9.4 节），只能出现在 internal.callers 中。
const (
	PermAuthorizeRegistration    = "device:registration:authorize"
	PermCountProductDevices      = "device:productDevice:count"
	PermResolveDeviceAuthContext = "device:deviceAuthContext:resolve"
	PermResolveDeviceTargets     = "device:deviceTarget:resolve"
	PermResolveDeviceIdentity    = "device:deviceIdentity:resolve"
	PermReadRuleScope            = "device:ruleScope:read"
	PermReportSecurity           = "device:security:report"
	PermWriteRuleShadow          = "device:ruleShadow:write"
	PermGetRuleShadowWrite       = "device:ruleShadow:read"
	PermWriteJobShadow           = "device:jobShadow:write"
	PermBuildConfigPush          = "device:configPush:build"
	PermResolveSubDevices        = "device:subDevice:resolve"
	PermCheckAttachedProducts    = "device:subDevice:check"
	PermReadDeviceGateway        = "device:deviceGateway:read"
)

// internalPermissions 是全部内部权限码。
var internalPermissions = []string{
	PermAuthorizeRegistration,
	PermCountProductDevices, PermResolveDeviceAuthContext, PermResolveDeviceTargets, PermResolveDeviceIdentity,
	PermReadRuleScope, PermReportSecurity,
	PermWriteRuleShadow, PermGetRuleShadowWrite, PermWriteJobShadow, PermBuildConfigPush,
	PermResolveSubDevices, PermCheckAttachedProducts, PermReadDeviceGateway,
}

// exclusiveCallers 是只能授予单个调用方的内部权限码（配置校验强制，第 9.4 节）：认证上下文含明文密钥，只给 connector；
// 设备身份只给 pki，规则目录只给 rule，窗口上报只给 connector。
var exclusiveCallers = map[string]string{
	PermAuthorizeRegistration:    "connector",
	PermResolveDeviceAuthContext: "connector",
	PermResolveDeviceIdentity:    "pki",
	PermReadRuleScope:            "rule",
	PermReportSecurity:           "connector",
	PermWriteRuleShadow:          "rule",
	PermGetRuleShadowWrite:       "rule",
	PermWriteJobShadow:           "command",
	PermBuildConfigPush:          "command",
	PermResolveSubDevices:        "processor",
	PermCheckAttachedProducts:    "connector",
	PermReadDeviceGateway:        "alarm",
}

// 每副本的消费者并发（设计第 10、12 节）：T3、T5 构造 ConsumerSpec 时引用这些常量，业务池的连接预算据此校验。
const (
	// StatusConcurrencyPerPartition 是 device-status 在每个 EVENTS 分区上的并发批数。
	StatusConcurrencyPerPartition = 2
	// ProductDeletedConcurrency 是 device-dom-product 的并发。
	ProductDeletedConcurrency = 1
	// TaskImportConcurrency 与 TaskExportConcurrency 是两个任务执行者的并发（导出的计数与分页读取在其中）。
	TaskImportConcurrency = 1
	TaskExportConcurrency = 1
	// BusinessPoolReserve 是业务池在消费者之外至少留给北向点查询与写操作的连接数。
	BusinessPoolReserve = 5
)

// 由业务池派生的连接池的固定参数（设计第 12 节）。
const (
	// dekPoolMaxConns 是 DEKStore 专用连接池的上限（DEK 按租户缓存，读写很少）。
	dekPoolMaxConns = 4
	// platformPoolMaxConns 是平台池的默认上限（只供任务清理的只读列出）。
	platformPoolMaxConns = 2
	// northboundDeadline 是北向请求的截止时间（apigw 5s），查询池的语句超时必须低于它。
	northboundDeadline = 5 * time.Second
	// maxQueryConcurrencyPerTenant 是 query.concurrency_per_tenant 的上限。
	maxQueryConcurrencyPerTenant = 8
	// maxSecretBatch 是一次密钥操作按设备数扣减的最大值：BatchRevealDeviceSecretsRequest.names 的 max_items（500）。
	// ratelimit.secret_devices.burst 须不小于它，否则超过 burst 台的批量查看会稳定返回 INVALID_ARGUMENT。
	maxSecretBatch = 500
)

// 字节单位。
const (
	kib = int64(1) << 10
	mib = int64(1) << 20
)

// kidPattern 是 kid 的格式：pkg/conf 把环境变量键转为小写，kid 只能是小写字母数字。
var kidPattern = regexp.MustCompile(`^[a-z0-9]{1,32}$`)

// RequestWrites 是按设备计算的写入限额。
type RequestWrites struct {
	WriteLimit ratelimit.Limit `koanf:"write_limit"`
}

// Config 是 device 的完整配置。
type Config struct {
	// App 为进程级配置（日志、追踪、管理端口、优雅退出），默认 name=device。
	App app.Config `koanf:"app"`
	// GRPC 为 gRPC 服务端配置，默认 :9000；device 没有业务 HTTP 端口。
	GRPC grpcx.ServerConfig `koanf:"grpc"`
	// DB 为业务池（device_app，经 PgBouncer 连主库）：消费者、北向点查询与写操作共用，默认 max_conns 24。
	// 查询池、内部池与 DEKStore 池由它派生（同一账号）。
	DB db.Config `koanf:"db"`
	// Purge 为设备清理专用凭据，关闭清理时可省略。
	Purge purge.Config `koanf:"purge"`
	// DBPlatform 为平台池（device_platform，allow_platform=true），只供任务清理跨租户的只读列出（第 8.3 节）。
	DBPlatform db.Config `koanf:"db_platform"`
	// InternalDB 为内部点查询（计数、认证上下文、设备身份）的独立连接池。
	InternalDB PoolConfig `koanf:"internal_db"`
	// 设备请求单独使用连接池，避免挤占状态落库、北向与内部查询。
	RequestDB   PoolConfig    `koanf:"request_db"`
	Cache       cache.Config  `koanf:"cache"`
	Shadow      RequestWrites `koanf:"shadow"`
	ReportedTag RequestWrites `koanf:"reported_tag"`
	File        struct {
		InitLimit ratelimit.Limit `koanf:"init_limit"`
	} `koanf:"file"`
	// QueryDB 为范围查询（DSL 列表与计数、设备集合解析）的独立连接池。
	QueryDB PoolConfig `koanf:"query_db"`
	// Query 为范围查询的语句超时与按租户的并发。
	Query QueryConfig `koanf:"query"`
	// Migrate 为迁移连接（device_migrator，直连主库）与迁移中引用的部署角色名。
	Migrate MigrateConfig `koanf:"migrate"`
	// NATS 为消息总线连接（用户 device）；partitions 须与 connector 一致（MQ-12）。
	NATS mq.Config `koanf:"nats"`
	// Outbox 为 outbox relay 配置（每批 500 条，优先发布 access_revoked）。
	Outbox outbox.RelayConfig `koanf:"outbox"`
	// Leader 为选主配置（outbox.device、task-cleanup.device）。
	Leader leader.Config `koanf:"leader"`
	// KMS 为密钥加密密钥（KEK）配置。
	KMS crypto.KMSConfig `koanf:"kms"`
	// Envelope 为信封加密配置（deviceSecret）。
	Envelope crypto.EnvelopeConfig `koanf:"envelope"`
	// OSS 为对象存储配置（bucket 固定 iot-exports，凭据为 device 独立的 S3 身份）。
	OSS oss.Config `koanf:"oss"`
	// PrincipalToken 为内部主体令牌的校验配置（受众 iot-internal，只含公钥与 kid 策略，ADR-0027）。
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	// ServiceToken 为 device 自身的服务身份签名密钥（调用 iam 与 product 的内部接口）。
	ServiceToken ServiceTokenConfig `koanf:"service_token"`
	// IAM 为 iam 内部接口的客户端配置（角色权限、部门展开），默认 dns:///iam:9000。
	IAM grpcx.ClientConfig `koanf:"iam"`
	// Product 为 product 内部接口的客户端配置（产品配置），默认 dns:///product:9000。
	Product grpcx.ClientConfig `koanf:"product"`
	// ProductCache 为产品配置缓存参数（pkg/productclient）。
	ProductCache ProductCacheConfig `koanf:"product_cache"`
	// Internal 为内部接口的调用方白名单。
	Internal InternalConfig `koanf:"internal"`
	// Scope 控制规则目录日志的保留期限。
	Scope ScopeConfig `koanf:"scope"`
	// Pagination 为 page_token 签名密钥。
	Pagination PaginationConfig `koanf:"pagination"`
	// Quota 为部署级配额（D16）。
	Quota      QuotaConfig      `koanf:"quota"`
	QuotaCache QuotaCacheConfig `koanf:"quota_cache"`
	// Import 为导入文件的上限。
	Import ImportConfig `koanf:"import"`
	// Export 为导出的行数上限。
	Export ExportConfig `koanf:"export"`
	// Task 为导入导出任务的保留、卡住判定与预签名 URL 有效期。
	Task TaskConfig `koanf:"task"`
	// RateLimit 为批量类操作、密钥操作和调试注入的按租户限流（每副本，D16）。
	RateLimit RateLimitConfig `koanf:"ratelimit"`
	// Registration 为验签前跨副本共用的注册限额。
	Registration RegistrationConfig `koanf:"registration"`
	// Broadcast 为 iam 权限变更广播订阅参数。
	Broadcast BroadcastConfig `koanf:"broadcast"`
}

// PoolConfig 是由业务池派生的连接池参数（账号与其余设置同业务池）。
type PoolConfig struct {
	// MaxConns 为连接数上限，默认 8。
	MaxConns int32 `koanf:"max_conns"`
}

// QueryConfig 是范围查询的参数。
type QueryConfig struct {
	// StatementTimeout 为查询池上的语句超时，默认 3s，须低于北向 5s 截止时间；由查询池的 Transactor 在每个事务内
	// 以 SET LOCAL 语义设置（不经连接启动参数）。
	StatementTimeout time.Duration `koanf:"statement_timeout"`
	// ConcurrencyPerTenant 为每副本每租户同时执行（含等待连接）的范围查询数，北向列表与设备集合解析分别计数，
	// 超出返回 RATE_LIMITED；1～8，不超过 query_db.max_conns，默认 2。
	ConcurrencyPerTenant int `koanf:"concurrency_per_tenant"`
}

// MigrateConfig 是迁移连接与迁移中引用的部署角色名。
type MigrateConfig struct {
	db.Config `koanf:",squash"`
	// AppRole 为运行时账号的角色名，默认 device_app（撤销设备与产品状态行的物理删除）。
	AppRole string `koanf:"app_role"`
	// PlatformRole 为平台账号的角色名，默认 device_platform（tenant_data_key 与 device_task 的平台只读策略）。
	PlatformRole string `koanf:"platform_role"`
}

// Validate 校验迁移连接和供迁移 SQL 使用的部署角色名。
func (c MigrateConfig) Validate() error {
	errs := []error{c.Config.Validate()}
	if err := db.ValidateIdentifier(c.AppRole); err != nil {
		errs = append(errs, fmt.Errorf("migrate.app_role: %w", err))
	}
	if err := db.ValidateIdentifier(c.PlatformRole); err != nil {
		errs = append(errs, fmt.Errorf("migrate.platform_role: %w", err))
	}
	return errors.Join(errs...)
}

// PrincipalTokenConfig 是内部主体令牌的校验配置。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	// Keys 为 kid → 公钥与签发策略（只含公钥，配置校验拒绝私钥）：apigw 允许 user / app / service，
	// 下游服务只允许 service 且 sub 等于登记的服务名（ADR-0027）。
	Keys map[string]authn.VerifierKeyConfig `koanf:"keys"`
	// TrustedClientInfoIssuers 为可信的客户端信息来源（签发方服务名），默认 apigw（SEC-67）。
	TrustedClientInfoIssuers []string `koanf:"trusted_client_info_issuers"`
}

// ServiceKey 是一把服务身份签名密钥（map 的键为 kid）。
type ServiceKey struct {
	// PrivateKey 为 PKCS#8 PEM 私钥（经 *_FILE 注入）。
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

// ServiceTokenConfig 是 device 的服务身份签名密钥集；签发参数（iss、ttl、leeway）沿用 principal_token。
type ServiceTokenConfig struct {
	// Active 为当前签名密钥的 kid（小写字母数字），必须配置私钥；本地为 devicedev1。
	Active string `koanf:"active"`
	// Keys 为 kid → 私钥；用 map 而非切片（切片元素无法经环境变量注入）。
	Keys map[string]ServiceKey `koanf:"keys"`
}

// ProductCacheConfig 是产品配置缓存的可配置参数，其余取 pkg/productclient 的默认值。
type ProductCacheConfig struct {
	// TTL 为缓存条目的存活时间（广播丢失时的兜底），默认 5 分钟。
	TTL time.Duration `koanf:"ttl"`
	// NegativeTTL 为「产品不存在」的缓存时间，取值 (0, 30s] 且不超过 ttl，默认 30 秒。
	NegativeTTL time.Duration `koanf:"negative_ttl"`
	// RefreshRate 为重连后待复核条目每秒的回源次数上限（每副本），默认 50。
	RefreshRate int `koanf:"refresh_rate"`
}

// ScopeConfig 指定设备目录的连续日志保留期限。
type ScopeConfig struct {
	// ChangeRetention 不得小于七天，清理按完整事务推进。
	ChangeRetention time.Duration `koanf:"change_retention"`
}

// InternalConfig 是内部接口的调用方白名单。
type InternalConfig struct {
	// Callers 为服务名 → 允许的内部权限码；device:deviceAuthContext:resolve 只能授予 connector，
	// device:deviceIdentity:resolve 只能授予 pki（配置校验强制）。
	Callers map[string][]string `koanf:"callers"`
}

// PaginationConfig 是 page_token 签名密钥。
type PaginationConfig struct {
	// Key 为签名密钥（≥ 32 字符）。
	Key string `koanf:"key" secret:"min=32"`
	// PreviousKey 为轮换过渡期的旧密钥（只验签）。
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// QuotaCacheConfig 是每个副本的有效套餐限额缓存参数。
type QuotaCacheConfig struct {
	TTL      time.Duration `koanf:"ttl"`
	Capacity int           `koanf:"capacity"`
}

// QuotaConfig 是部署级配额（按套餐区分的配额随 P4，D-N-11）。
type QuotaConfig struct {
	// DevicesPerTenant 为每租户未删除的设备数上限（1～10000000，默认 100000）。
	DevicesPerTenant int `koanf:"devices_per_tenant"`
	// DeviceGroupsPerTenant 为每租户未删除的分组数上限（1～100000，默认 1000）。
	DeviceGroupsPerTenant int `koanf:"device_groups_per_tenant"`
	// DevicesPerStaticGroup 为每个静态分组的成员数上限（1～1000000，默认 100000）。
	DevicesPerStaticGroup int `koanf:"devices_per_static_group"`
	// ActiveTasksPerTenant 为每租户排队与运行中的导入导出任务合计上限（1～100，默认 5）。
	ActiveTasksPerTenant int `koanf:"active_tasks_per_tenant"`
	// ImportUploadsPerTenantPerDay 为每租户每个 UTC 日签发的导入上传地址数上限（1～10000，默认 50）。
	ImportUploadsPerTenantPerDay int `koanf:"import_uploads_per_tenant_per_day"`
	// ExportTasksPerTenantPerDay 为每租户每个 UTC 日创建的导出任务数上限（1～10000，默认 20）。
	ExportTasksPerTenantPerDay int `koanf:"export_tasks_per_tenant_per_day"`
}

// ImportConfig 是导入文件的上限。
type ImportConfig struct {
	// MaxRows 为数据行数上限（1～100000，默认 10000）。
	MaxRows int `koanf:"max_rows"`
	// MaxBytes 为文件字节数上限（64 KiB～64 MiB，默认 5 MiB）。
	MaxBytes int64 `koanf:"max_bytes"`
}

// ExportConfig 是导出的上限。
type ExportConfig struct {
	// MaxRows 为导出行数上限（1～1000000，默认 100000），超过时任务失败。
	MaxRows int `koanf:"max_rows"`
}

// TaskConfig 是导入导出任务的参数。
type TaskConfig struct {
	// Retention 为终态任务的保留期，默认 30 天。
	Retention time.Duration `koanf:"retention"`
	// StuckAfter 为排队中或运行中的任务超过多久未推进即由清理任务置为失败，默认 1 小时。
	StuckAfter time.Duration `koanf:"stuck_after"`
	// URLTTL 为预签名 URL 的有效期（1 分钟～1 小时，默认 15 分钟）。
	URLTTL time.Duration `koanf:"url_ttl"`
}

// RateLimitConfig 是按租户的限流（每副本）。
type RateLimitConfig struct {
	// Batch 为批量类操作（批量创建、批量查看密钥、分组成员增删、生成上传地址、创建导入与导出任务）的限额，
	// 默认每秒 5 次、突发 10。
	Batch ratelimit.Limit `koanf:"batch"`
	// SecretDevices 为密钥操作（单台与批量的查看、重置）按设备数扣减的限额，默认每秒 20 台、突发 2000。
	SecretDevices ratelimit.Limit `koanf:"secret_devices"`
	// Debug 为在线调试注入的限额，每租户每秒 2 次、突发 10 次。
	Debug ratelimit.Limit `koanf:"debug"`
}

// RegistrationConfig 对同一个来源网络按分钟、同一个产品按秒限速。
type RegistrationConfig struct {
	PerIP      ratelimit.Limit `koanf:"per_ip"`
	PerProduct ratelimit.Limit `koanf:"per_product"`
}

// BroadcastConfig 是 iam 权限变更广播订阅参数。
type BroadcastConfig struct {
	// MaxVersionJump 为单次版本跳变上限，超出只清缓存不提升版本，默认 1000。
	MaxVersionJump int64 `koanf:"max_version_jump"`
}

// DefaultConfig 返回默认配置。
func DefaultConfig() Config {
	cacheDefaults := productclient.DefaultOptions()
	c := Config{
		App:         app.DefaultConfig(Name),
		GRPC:        grpcx.DefaultServerConfig(),
		DB:          db.DefaultConfig(Name),
		DBPlatform:  db.DefaultConfig(Name + "-platform"),
		InternalDB:  PoolConfig{MaxConns: 8},
		RequestDB:   PoolConfig{MaxConns: 16},
		Cache:       cache.DefaultConfig(Name),
		Shadow:      RequestWrites{WriteLimit: ratelimit.Limit{Rate: 1, Burst: 20, Period: time.Second}},
		ReportedTag: RequestWrites{WriteLimit: ratelimit.Limit{Rate: 10, Burst: 20, Period: time.Minute}},
		QueryDB:     PoolConfig{MaxConns: 8},
		Query:       QueryConfig{StatementTimeout: 3 * time.Second, ConcurrencyPerTenant: 2},
		Migrate: MigrateConfig{
			Config: db.DefaultMigrateConfig(Name), AppRole: "device_app", PlatformRole: "device_platform",
		},
		NATS: mq.DefaultConfig(),
		Outbox: outbox.RelayConfig{
			BatchSize: 500, PrioritySubjects: []string{"dom.device.device.access_revoked"},
		},
		Leader:   leader.Config{},
		KMS:      crypto.DefaultKMSConfig(),
		Envelope: crypto.DefaultEnvelopeConfig(),
		OSS:      oss.DefaultConfig(),
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig:     authn.DefaultPrincipalTokenConfig(),
			TrustedClientInfoIssuers: []string{"apigw"},
		},
		IAM:     clientConfig("dns:///iam:9000"),
		Product: clientConfig("dns:///product:9000"),
		ProductCache: ProductCacheConfig{
			TTL: cacheDefaults.TTL, NegativeTTL: cacheDefaults.NegativeTTL, RefreshRate: cacheDefaults.RefreshRate,
		},
		Scope: ScopeConfig{ChangeRetention: 7 * 24 * time.Hour},
		Internal: InternalConfig{Callers: map[string][]string{
			"product":   {PermCountProductDevices},
			"connector": {PermResolveDeviceAuthContext, PermResolveDeviceTargets, PermReportSecurity},
			"rule":      {PermResolveDeviceTargets, PermReadRuleScope, PermWriteRuleShadow, PermGetRuleShadowWrite},
			"alarm":     {PermResolveDeviceTargets},
			"command":   {PermResolveDeviceTargets, PermWriteJobShadow, PermBuildConfigPush},
			"data":      {PermResolveDeviceTargets},
			"push":      {PermResolveDeviceTargets},
			"pki":       {PermResolveDeviceIdentity},
		}},
		Quota: QuotaConfig{
			DevicesPerTenant: 100000, DeviceGroupsPerTenant: 1000, DevicesPerStaticGroup: 100000,
			ActiveTasksPerTenant: 5, ImportUploadsPerTenantPerDay: 50, ExportTasksPerTenantPerDay: 20,
		},
		QuotaCache: QuotaCacheConfig{TTL: 5 * time.Minute, Capacity: 20000},
		Import:     ImportConfig{MaxRows: 10000, MaxBytes: 5 * mib},
		Export:     ExportConfig{MaxRows: 100000},
		Task:       TaskConfig{Retention: 30 * 24 * time.Hour, StuckAfter: time.Hour, URLTTL: 15 * time.Minute},
		RateLimit: RateLimitConfig{
			Batch:         ratelimit.Limit{Rate: 5, Burst: 10, Period: time.Second},
			SecretDevices: ratelimit.Limit{Rate: 20, Burst: 2000, Period: time.Second},
			Debug:         ratelimit.Limit{Rate: 2, Burst: 10, Period: time.Second},
		},
		Broadcast: BroadcastConfig{MaxVersionJump: 1000},
		Registration: RegistrationConfig{
			PerIP:      ratelimit.PerMinute(5),
			PerProduct: ratelimit.Limit{Rate: 10, Burst: 50, Period: time.Second},
		},
	}
	c.DB.MaxConns = 24
	c.Cache.Username, c.Cache.MaxRetries = Name, -1
	c.File.InitLimit = ratelimit.Limit{Rate: 6, Burst: 10, Period: time.Minute}
	c.DBPlatform.MaxConns = platformPoolMaxConns
	c.DBPlatform.AllowPlatform = true
	c.NATS.Name, c.NATS.User = Name, Name
	return c
}

// clientConfig 返回内部接口客户端的默认配置：单次调用超时 1s（设计第 13 节）。
func clientConfig(target string) grpcx.ClientConfig {
	c := grpcx.DefaultClientConfig(target)
	c.Timeout = time.Second
	return c
}

// IsProd 实现 conf.Environment：生产环境下 conf.Load 检查密钥强度（SEC-05）。
func (c Config) IsProd() bool { return c.App.IsProd() }

// QueryPoolConfig 返回查询池配置：由业务池派生，上限取 query_db.max_conns，min_conns 置 0（按需建立，业务池任意合法的
// min_conns 都不会使它非法）。连接参数与业务池相同；query.statement_timeout 由查询池的 Transactor 在每个事务内设置
// （data.NewQueryTransactor）：同一账号不能用 ALTER ROLE 区分，经 PgBouncer 事务池时启动参数也不可靠（L-24）。
func (c Config) QueryPoolConfig() db.Config { return derivePool(c.DB, c.QueryDB.MaxConns) }

// InternalPoolConfig 返回内部池配置：由业务池派生，上限取 internal_db.max_conns，min_conns 置 0。
func (c Config) InternalPoolConfig() db.Config { return derivePool(c.DB, c.InternalDB.MaxConns) }

// RequestPoolConfig 派生设备请求池，不复用平台账号。
func (c Config) RequestPoolConfig() db.Config { return derivePool(c.DB, c.RequestDB.MaxConns) }

// DEKPoolConfig 返回 DEKStore 专用连接池配置：由业务池派生，上限固定为 4，min_conns 置 0。
func (c Config) DEKPoolConfig() db.Config { return derivePool(c.DB, dekPoolMaxConns) }

func derivePool(business db.Config, maxConns int32) db.Config {
	p := business
	p.MaxConns, p.MinConns = maxConns, 0
	return p
}

// Partitions 返回 EVENTS 的分区数（nats.partitions，未配置时取 pkg/mq 的默认值）。
func (c Config) Partitions() int {
	if c.NATS.Partitions > 0 {
		return c.NATS.Partitions
	}
	return mq.DefaultPartitions
}

// ConsumerConcurrency 返回每副本消费者的并发合计（都占用业务池）：每个分区两个 device-status、device-dom-product
// 与两个任务执行者。
func (c Config) ConsumerConcurrency() int {
	return c.Partitions()*StatusConcurrencyPerPartition + ProductDeletedConcurrency + TaskImportConcurrency +
		TaskExportConcurrency
}

// ProductCacheOptions 返回 pkg/productclient 的缓存选项：可配置参数取自 product_cache，其余为包默认值。
func (c Config) ProductCacheOptions(clk clock.Clock, reg prometheus.Registerer) productclient.Options {
	o := productclient.DefaultOptions()
	o.TTL, o.NegativeTTL, o.RefreshRate = c.ProductCache.TTL, c.ProductCache.NegativeTTL, c.ProductCache.RefreshRate
	o.Clock, o.Registerer = clk, reg
	return o
}

// Validate 实现 conf.Validator。
func (c Config) Validate() error {
	prod := c.IsProd()
	errs := []error{
		c.App.Validate(), c.validatePools(), c.Migrate.Validate(), c.NATS.Validate(), c.Outbox.Validate(),
		c.KMS.Validate(prod), c.OSS.Validate(), c.validateTokens(), c.validateInternal(), c.validateLimits(),
		c.validateRequests(),
	}
	if c.GRPC.Addr == "" {
		errs = append(errs, errors.New("grpc.addr 不能为空"))
	}
	if c.IAM.Target == "" {
		errs = append(errs, errors.New("iam.target 不能为空"))
	}
	if c.Product.Target == "" {
		errs = append(errs, errors.New("product.target 不能为空"))
	}
	if len(c.Pagination.Key) < 32 {
		errs = append(errs, errors.New("pagination.key 长度须 ≥ 32"))
	}
	return errors.Join(errs...)
}

func (c Config) validateRequests() error {
	errs := []error{c.Cache.Validate(), c.RequestPoolConfig().Validate()}
	if n := int(c.RequestDB.MaxConns); n < max(12, c.Partitions()+4) || n > 64 {
		errs = append(errs, errors.New("request_db.max_conns 须在 12～64 且不小于分区数 + 4"))
	}
	if c.Cache.ReadOnly || c.Cache.RouteRandomly || c.Cache.RouteByLatency || c.Cache.MaxRetries != -1 {
		errs = append(errs, errors.New("cache 须直读主节点且 max_retries 为 -1，防止会话读旧值或重复扣减"))
	}
	for name, limit := range map[string]ratelimit.Limit{
		"shadow.write_limit": c.Shadow.WriteLimit, "reported_tag.write_limit": c.ReportedTag.WriteLimit,
		"file.init_limit": c.File.InitLimit,
	} {
		if err := limit.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	if l := c.Shadow.WriteLimit; l.Rate > 10 || l.Period != time.Second {
		errs = append(errs, errors.New("shadow.write_limit 须为 1～10 次/秒"))
	}
	return errors.Join(errs...)
}

// validatePools 校验既有连接池：只有平台池启用平台模式；业务池不小于消费者并发合计加北向保留（第 12 节）；
// 查询池的语句超时低于北向截止时间，按租户的并发不超过查询池。
func (c Config) validatePools() error {
	errs := []error{c.DB.Validate()}
	if err := c.DBPlatform.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("db_platform: %w", err))
	}
	if err := c.QueryPoolConfig().Validate(); err != nil {
		errs = append(errs, fmt.Errorf("query_db: %w", err))
	}
	if err := c.InternalPoolConfig().Validate(); err != nil {
		errs = append(errs, fmt.Errorf("internal_db: %w", err))
	}
	if c.DB.AllowPlatform {
		errs = append(errs, errors.New("db 不能启用平台模式（只有 db_platform 可以）"))
	}
	if !c.DBPlatform.AllowPlatform {
		errs = append(errs, errors.New("db_platform.allow_platform 必须为 true"))
	}
	if need := c.ConsumerConcurrency() + BusinessPoolReserve; int(c.DB.MaxConns) < need {
		errs = append(errs, fmt.Errorf("db.max_conns 须 ≥ 消费者并发合计 %d + %d = %d，实际 %d",
			c.ConsumerConcurrency(), BusinessPoolReserve, need, c.DB.MaxConns))
	}
	if c.Query.StatementTimeout <= 0 || c.Query.StatementTimeout >= northboundDeadline {
		errs = append(errs, fmt.Errorf("query.statement_timeout 须在 (0, %s) 内", northboundDeadline))
	}
	q := c.Query.ConcurrencyPerTenant
	if q < 1 || q > maxQueryConcurrencyPerTenant {
		errs = append(errs, fmt.Errorf("query.concurrency_per_tenant 须在 1～%d 之间，实际 %d",
			maxQueryConcurrencyPerTenant, q))
	}
	if q > int(c.QueryDB.MaxConns) {
		errs = append(errs, fmt.Errorf("query.concurrency_per_tenant 不能超过 query_db.max_conns %d，实际 %d",
			c.QueryDB.MaxConns, q))
	}
	return errors.Join(errs...)
}

// validateTokens 校验内部令牌的校验配置与服务身份签名密钥。
func (c Config) validateTokens() error {
	var errs []error
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 {
		errs = append(errs, errors.New("principal_token：issuer 不能为空，ttl 须在 (0, 60s] 内，leeway 不能为负"))
	}
	if pt.Audience != authn.DefaultPrincipalTokenConfig().Audience {
		errs = append(errs, fmt.Errorf("principal_token.audience 必须为 %s（ADR-0027）",
			authn.DefaultPrincipalTokenConfig().Audience))
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		errs = append(errs, fmt.Errorf("principal_token.keys: %w", err))
	}
	st := c.ServiceToken
	if k, ok := st.Keys[st.Active]; !ok || k.PrivateKey == "" {
		errs = append(errs, errors.New("service_token.active 必须指向配置了 private_key 的密钥"))
	}
	for kid, k := range st.Keys {
		if !kidPattern.MatchString(kid) {
			errs = append(errs, fmt.Errorf("service_token.keys 的 kid %q 须为小写字母数字", kid))
		}
		if k.PrivateKey == "" {
			errs = append(errs, fmt.Errorf("service_token.keys.%s 须配置 private_key", kid))
		}
	}
	return errors.Join(errs...)
}

// validateInternal 校验调用方白名单：只能出现内部权限码；认证与采样权限限 connector，身份解析限 pki，目录限 rule。
func (c Config) validateInternal() error {
	var errs []error
	for svc, perms := range c.Internal.Callers {
		if svc == "" {
			errs = append(errs, errors.New("internal.callers 的服务名不能为空"))
		}
		for _, p := range perms {
			if !slices.Contains(internalPermissions, p) {
				errs = append(errs, fmt.Errorf("internal.callers.%s 含非内部权限码 %s", svc, p))
			}
			if only, ok := exclusiveCallers[p]; ok && svc != only {
				errs = append(errs, fmt.Errorf("internal.callers.%s 不能授予 %s（只允许 %s）", svc, p, only))
			}
		}
	}
	return errors.Join(errs...)
}

// intRange 是一个整数配置项的取值范围。
type intRange struct {
	name     string
	value    int64
	min, max int64
}

// validateLimits 校验配额、文件上限、任务参数、缓存、限流与广播参数的取值范围。
func (c Config) validateLimits() error {
	var errs []error
	q := c.Quota
	for _, r := range []intRange{
		{"quota.devices_per_tenant", int64(q.DevicesPerTenant), 1, 10000000},
		{"quota_cache.capacity", int64(c.QuotaCache.Capacity), 1000, 200000},
		{"quota.device_groups_per_tenant", int64(q.DeviceGroupsPerTenant), 1, 100000},
		{"quota.devices_per_static_group", int64(q.DevicesPerStaticGroup), 1, 1000000},
		{"quota.active_tasks_per_tenant", int64(q.ActiveTasksPerTenant), 1, 100},
		{"quota.import_uploads_per_tenant_per_day", int64(q.ImportUploadsPerTenantPerDay), 1, 10000},
		{"quota.export_tasks_per_tenant_per_day", int64(q.ExportTasksPerTenantPerDay), 1, 10000},
		{"import.max_rows", int64(c.Import.MaxRows), 1, 100000},
		{"import.max_bytes", c.Import.MaxBytes, 64 * kib, 64 * mib},
		{"export.max_rows", int64(c.Export.MaxRows), 1, 1000000},
		{"broadcast.max_version_jump", c.Broadcast.MaxVersionJump, 1, 1 << 62},
	} {
		if r.value < r.min || r.value > r.max {
			errs = append(errs, fmt.Errorf("%s 须在 %d～%d 之间，实际 %d", r.name, r.min, r.max, r.value))
		}
	}
	if c.Scope.ChangeRetention < 7*24*time.Hour {
		errs = append(errs, errors.New("scope.change_retention 至少为 168h"))
	}
	errs = append(errs, c.QuotaCache.validateTTL())
	t := c.Task
	if t.Retention <= 0 || t.StuckAfter <= 0 {
		errs = append(errs, errors.New("task.retention 与 task.stuck_after 须大于 0"))
	}
	if t.URLTTL < time.Minute || t.URLTTL > time.Hour {
		errs = append(errs, errors.New("task.url_ttl 须在 1 分钟～1 小时之间"))
	}
	pc := c.ProductCache
	if pc.TTL <= 0 || pc.RefreshRate <= 0 {
		errs = append(errs, errors.New("product_cache.ttl 与 product_cache.refresh_rate 须大于 0"))
	}
	if pc.NegativeTTL <= 0 || pc.NegativeTTL > productclient.MaxNegativeTTL || pc.NegativeTTL > pc.TTL {
		errs = append(errs, fmt.Errorf("product_cache.negative_ttl 须在 (0, %s] 内且不超过 ttl",
			productclient.MaxNegativeTTL))
	}
	errs = append(errs, c.RateLimit.validate(), c.Registration.validate())
	return errors.Join(errs...)
}

func (r RegistrationConfig) validate() error {
	var errs []error
	if ip := r.PerIP; ip.Period != time.Minute || ip.Rate < 1 || ip.Rate > 6000 || ip.Burst < 1 {
		errs = append(errs, errors.New("registration.per_ip 速率须为每分钟 1～6000 次，突发量须为正"))
	}
	if pk := r.PerProduct; pk.Period != time.Second || pk.Rate < 1 || pk.Rate > 1000 || pk.Burst < 50 {
		errs = append(errs, errors.New("registration.per_product 速率须为每秒 1～1000 次，突发量至少 50"))
	}
	return errors.Join(errs...)
}

func (c QuotaCacheConfig) validateTTL() error {
	if c.TTL < time.Minute || c.TTL > 10*time.Minute {
		return errors.New("quota_cache.ttl 须在 1 至 10 分钟之间")
	}
	return nil
}

// validate 校验限流规则；密钥操作的突发量须容纳单次批量查看密钥的设备数。
func (r RateLimitConfig) validate() error {
	var errs []error
	for name, l := range map[string]ratelimit.Limit{
		"ratelimit.batch": r.Batch, "ratelimit.secret_devices": r.SecretDevices, "ratelimit.debug": r.Debug,
	} {
		if err := l.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	if r.SecretDevices.Burst < maxSecretBatch {
		errs = append(errs, fmt.Errorf("ratelimit.secret_devices.burst 须 ≥ 单次批量查看密钥的上限 %d，实际 %d",
			maxSecretBatch, r.SecretDevices.Burst))
	}
	return errors.Join(errs...)
}

// SecretPolicy 返回预发布和生产环境的密钥检查策略：开发用密钥按指纹拦截（L-16）。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: DevSecretFingerprints}
}

// DevSecretFingerprints 是 deploy/compose/.env.example 中 device 用到的固定开发值的 SHA-256（对注入后的最终配置值计算，
// 即 secret 文件去掉末尾换行后的内容），预发布和生产环境的配置密钥命中即拒绝。修改或新增这些开发值时同步登记，
// 由 conf_test 与 .env.example 逐项比对。make env 随机生成的材料由 app.dev_secret_sha256 追加；
// S3 的 access key 是标识而不是密钥（不带 secret 标签），不登记。
var DevSecretFingerprints = []string{
	"40596c00509f59edceb4cf560cf382af8cb784b822de06305bb67a5bba37a247", // IOT_VALKEY_DEVICE_PASSWORD
	"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD（db.password）
	"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD（db_platform）
	"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD（migrate.password）
	"e8d7901ba926fb78850c1c5fac4448f6a7389717943f8a77f2ba4d4ce9534a91", // IOT_NATS_DEVICE_PASSWORD（nats.password）
	"086d793b4ab1405d7b1df8ef85d7f5ca33df4f174e80ab7cd67b4790c6d160f1", // IOT_DEVICE_KEK（kms.local.keys）
	"b876e9456ea9647cc6c1ecd86b9cafca63aa82bf1adcc9d32ba9a0fd5ce7969b", // IOT_DEVICE_PAGINATION_KEY（pagination.key）
	"eb15a24caceabb0fd7f104240aef4ad458eb2e85c63d7dc200f04c30bf6a8b6f", // IOT_S3_DEVICE_SECRET_KEY（oss.secret_key）
}

// LoadConfig 按「默认值 → YAML（可选）→ IOT_DEVICE_ 环境变量 → *_FILE」加载配置并校验。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	cfg := DefaultConfig()
	if err := load(&cfg, path, opts...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Migration 只包含迁移作业需要的配置，不持有服务运行时凭据。
type Migration struct {
	App     app.Config    `koanf:"app"`
	Migrate MigrateConfig `koanf:"migrate"`
}

// Migration 从服务配置提取迁移参数，沿用同一套默认值和部署角色。
func (c *Config) Migration() Migration {
	m := Migration{App: c.App, Migrate: c.Migrate}
	return m
}

// IsProd 决定迁移是否只允许前滚。
func (c Migration) IsProd() bool { return c.App.IsProd() }

// Validate 校验作业所需的进程和迁移配置。
func (c Migration) Validate() error {
	return errors.Join(c.App.Validate(), c.Migrate.Validate())
}

// LoadMigration 支持独立作业配置和服务共用的 YAML，忽略无关的运行时环境变量及密钥文件。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	defaults := DefaultConfig()
	cfg := defaults.Migration()
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate"))
	if err := load(&cfg, path, opts...); err != nil {
		return Migration{}, err
	}
	return cfg, nil
}

func load(target any, path string, opts ...conf.Option) error {
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix), conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(target, all...); err != nil {
		return fmt.Errorf("device: 加载配置: %w", err)
	}
	return nil
}
