// Package conf 加载并校验 scheduler 的服务与迁移配置，口令和公钥通过 *_FILE 注入。
package conf

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/purge"
)

const (
	// Name 是部署单元和消息发布方的名字。
	Name = "scheduler"
	// EnvPrefix 是配置的环境变量前缀。
	EnvPrefix = "IOT_SCHEDULER_"
	// PermSchedule 是批量登记权限。
	PermSchedule = "scheduler:timer:schedule"
	// PermScheduleIntents 允许按稳定意图登记，与旧入口分别授权。
	PermScheduleIntents = "scheduler:timer:scheduleIntents"
	// PermCancel 是批量取消权限。
	PermCancel = "scheduler:timer:cancel"
	// PermReadTimer 是一次性等待核对权限。
	PermReadTimer = "scheduler:timer:read"
	// PermUpsertCron 是启用与换版权限。
	PermUpsertCron = "scheduler:cron:upsert"
	// PermDisableCron 是条件停用权限。
	PermDisableCron = "scheduler:cron:disable"
	// PermReadCron 是读取定义与终态流水权限。
	PermReadCron = "scheduler:cron:read"
	// CronBatch 为每批待发计划数上限。
	CronBatch = 32
	// CronConcurrency 限制每副本同时发布的周期批次。
	CronConcurrency = 2
	// CacheTimeout 限制索引与名单单次读写时间，索引不可用时由 PostgreSQL 扫描兜底。
	CacheTimeout = 50 * time.Millisecond
)

// Config 是 scheduler 服务的配置。应用账号用于登记与清理，平台账号仅限扫描、标记和统计。
type Config struct {
	App            app.Config           `koanf:"app"`
	GRPC           grpcx.ServerConfig   `koanf:"grpc"`
	DB             db.Config            `koanf:"db"`
	Purge          purge.Config         `koanf:"purge"` // 调度清理专用凭据，关闭清理时可省略。
	DBPlatform     db.Config            `koanf:"db_platform"`
	NATS           mq.Config            `koanf:"nats"`
	Cache          cache.Config         `koanf:"cache"`
	Leader         leader.Config        `koanf:"leader"`
	Outbox         outbox.RelayConfig   `koanf:"outbox"`
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	Internal       struct {
		Callers map[string][]string `koanf:"callers"`
	} `koanf:"internal"`
	Quota struct {
		PendingPerTenant int64 `koanf:"pending_per_tenant"`
		CronPerTenant    int64 `koanf:"cron_per_tenant"`
	} `koanf:"quota"`
	Register struct {
		TenantParallelism int `koanf:"tenant_parallelism"`
	} `koanf:"register"`
	Dispatch DispatchConfig `koanf:"dispatch"`
	Cron     struct {
		Enabled              bool  `koanf:"enabled"`
		SystemChecksEnabled  bool  `koanf:"system_checks_enabled"`
		SystemChecksRevision int64 `koanf:"system_checks_revision"`
	} `koanf:"cron"`
	Pagination struct {
		Key         string `koanf:"key" secret:"optional,min=32"`
		PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
	} `koanf:"pagination"`
}

// PrincipalTokenConfig 将验签公钥与签发服务绑定，scheduler 本身不持有签名私钥。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
}

// DispatchConfig 限制每页消息数、每个副本可同时发布的页数和等待确认的时长。
type DispatchConfig struct {
	BatchSize      int           `koanf:"batch_size"`
	Concurrency    int           `koanf:"concurrency"`
	PublishTimeout time.Duration `koanf:"publish_timeout"`
}

// DefaultConfig 构造运行时默认值，连接串与受信任公钥由部署提供。
func DefaultConfig() Config {
	c := Config{
		App:        app.DefaultConfig(Name),
		GRPC:       grpcx.DefaultServerConfig(),
		DB:         db.DefaultConfig(Name),
		DBPlatform: db.DefaultConfig(Name + "-platform"),
		NATS:       mq.DefaultConfig(),
		Cache:      cache.DefaultConfig(Name),
		Leader:     leader.Config{Bucket: leader.DefaultBucket, TTL: leader.DefaultTTL},
		Dispatch:   DispatchConfig{BatchSize: 500, Concurrency: 8, PublishTimeout: 5 * time.Second},
	}
	c.DBPlatform.AllowPlatform, c.DBPlatform.MaxConns = true, 8
	c.NATS.Name, c.NATS.User = Name, Name
	c.Cache.Username, c.Cache.MaxRetries = Name, -1
	c.Cache.ReadTimeout, c.Cache.WriteTimeout, c.Cache.DialTimeout = CacheTimeout, CacheTimeout, CacheTimeout
	c.PrincipalToken.PrincipalTokenConfig = authn.DefaultPrincipalTokenConfig()
	c.Internal.Callers = map[string][]string{
		"processor": {PermSchedule, PermCancel},
		"command":   {PermSchedule, PermCancel},
	}
	c.Quota.PendingPerTenant = 1_000_000
	c.Quota.CronPerTenant = 1000
	c.Cron.SystemChecksRevision = 1
	c.Register.TenantParallelism = 8
	return c
}

// IsProd 用于确定生产环境的密钥检查策略。
func (c Config) IsProd() bool { return c.App.IsProd() }

// Validate 检查连接、权限、配额和并发预算。
func (c Config) Validate() error {
	errs := []error{
		c.App.Validate(), c.DB.Validate(), c.DBPlatform.Validate(), c.Cache.Validate(),
		c.NATS.Validate(), c.Leader.Validate(), c.Outbox.Validate(), c.validateCallers(), c.validateLimits(),
		c.PrincipalToken.validate(), c.validateCache(),
	}
	if c.DB.AllowPlatform || !c.DBPlatform.AllowPlatform {
		errs = append(errs, errors.New("只有 db_platform 必须且允许平台模式"))
	}
	if c.App.InstanceID == "" {
		errs = append(errs, errors.New("app.instance_id 不能为空"))
	}
	if c.GRPC.Addr == "" {
		errs = append(errs, errors.New("grpc.addr 不能为空"))
	}
	return errors.Join(errs...)
}

func (pt PrincipalTokenConfig) validate() error {
	if pt.Issuer == "" || pt.Audience != authn.DefaultPrincipalTokenConfig().Audience ||
		pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 {
		return errors.New("principal_token 的签发者、受众、有效期或偏差非法")
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("principal_token.keys: %w", err)
	}
	return nil
}

func (c Config) validateCallers() error {
	pt := c.PrincipalToken
	// 配置只能收紧每个登记方的权限。停用业务准入不撤销核对、停用或旧计划投递能力。
	allowed := map[string][]string{
		"processor": {PermSchedule, PermScheduleIntents, PermCancel},
		"command":   {PermSchedule, PermScheduleIntents, PermCancel},
		"alarm":     {PermSchedule, PermScheduleIntents, PermCancel, PermReadTimer},
		"data":      {PermUpsertCron, PermDisableCron, PermReadCron},
		"rule": {
			PermSchedule, PermScheduleIntents, PermCancel, PermReadTimer,
			PermUpsertCron, PermDisableCron, PermReadCron,
		},
	}
	needsKey := c.Cron.Enabled
	services := make(map[string]bool, len(pt.Keys))
	for _, key := range pt.Keys {
		if allowed[key.Service] == nil || !slices.Equal(key.PrincipalTypes, []string{"service"}) {
			return errors.New("principal_token.keys 必须绑定合法签发者且只允许 service 主体")
		}
		services[key.Service] = true
	}
	for svc, perms := range c.Internal.Callers {
		if !services[svc] || svc == authz.UnknownCaller {
			return fmt.Errorf("internal.callers 的服务 %q 缺少可信签发公钥或使用保留名称", svc)
		}
		for _, perm := range perms {
			if !slices.Contains(allowed[svc], perm) {
				return fmt.Errorf("internal.callers.%s 不允许权限 %q", svc, perm)
			}
			needsKey = needsKey || perm == PermReadCron
		}
	}
	return c.validatePagination(needsKey)
}

func (c Config) validatePagination(needsKey bool) error {
	if (needsKey || c.Pagination.Key != "") && len(c.Pagination.Key) < 32 {
		return errors.New("周期计划启用或对账时 pagination.key 至少 32 字节")
	}
	if old := c.Pagination.PreviousKey; old != "" && (len(old) < 32 || c.Pagination.Key == "") {
		return errors.New("轮换时 pagination.previous_key 至少 32 字节且必须有当前密钥")
	}
	return nil
}

func (c Config) validateLimits() error {
	var errs []error
	if c.Cron.SystemChecksRevision <= 0 {
		errs = append(errs, errors.New("cron.system_checks_revision 必须为正数"))
	}
	if n := c.Quota.CronPerTenant; n < 1 || n > 1_000_000 {
		errs = append(errs, errors.New("quota.cron_per_tenant 取值 1～1000000"))
	}
	if n := c.Quota.PendingPerTenant; n < 1 || n > 3_000_000 {
		errs = append(errs, errors.New("quota.pending_per_tenant 取值 1～3000000"))
	}
	if n := c.Register.TenantParallelism; n < 1 || n > 16 || n > int(c.DB.MaxConns)/2 {
		errs = append(errs, errors.New("register.tenant_parallelism 取值 1～16，最多使用一半的应用连接池"))
	}
	return errors.Join(append(errs, c.validateDispatch())...)
}

func (c Config) validateDispatch() error {
	var errs []error
	d := c.Dispatch
	if d.BatchSize < 1 || d.BatchSize > 1000 || d.Concurrency < 1 ||
		c.NATS.AsyncMaxPending < CronBatch*CronConcurrency ||
		d.Concurrency > (c.NATS.AsyncMaxPending-CronBatch*CronConcurrency)/d.BatchSize {
		errs = append(errs, errors.New("dispatch.batch_size 须为 1～1000，并发页的消息总量加上周期投递名额不能超过 nats.async_max_pending"))
	}
	if d.PublishTimeout <= 0 || d.PublishTimeout >= c.Leader.TTL {
		errs = append(errs, errors.New("dispatch.publish_timeout 须为正且小于 leader.ttl"))
	}
	return errors.Join(errs...)
}

func (c Config) validateCache() error {
	if c.Cache.MaxRetries != -1 || c.Cache.ReadTimeout <= 0 || c.Cache.ReadTimeout > CacheTimeout ||
		c.Cache.WriteTimeout <= 0 || c.Cache.WriteTimeout > CacheTimeout {
		return errors.New("cache 读写超时须在 (0,50ms] 且 max_retries 须为 -1")
	}
	return nil
}

// Migration 是仅供一次性迁移进程加载的配置。
type Migration struct {
	App     app.Config `koanf:"app"`
	Migrate struct {
		db.Config    `koanf:",squash"`
		AppRole      string `koanf:"app_role"`
		PlatformRole string `koanf:"platform_role"`
	} `koanf:"migrate"`
}

// IsProd 决定是否拒绝回滚迁移。
func (m Migration) IsProd() bool { return m.App.IsProd() }

// Validate 校验连接和角色，防止平台账号获得应用账号的全部写权限。
func (m Migration) Validate() error {
	r := m.Migrate
	if r.AppRole == r.PlatformRole {
		return errors.New("迁移配置中的平台与应用账号不能相同")
	}
	return errors.Join(m.App.Validate(), r.Validate(),
		db.ValidateIdentifier(r.AppRole), db.ValidateIdentifier(r.PlatformRole))
}

// LoadConfig 加载并校验运行配置。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	c := DefaultConfig()
	if err := load(&c, path, opts); err != nil {
		return Config{}, err
	}
	return c, nil
}

// LoadMigration 不读取服务运行凭据。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	m := Migration{App: app.DefaultConfig(Name)}
	m.Migrate.Config = db.DefaultMigrateConfig(Name)
	m.Migrate.AppRole, m.Migrate.PlatformRole = "scheduler_app", "scheduler_platform"
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate"))
	if err := load(&m, path, opts); err != nil {
		return Migration{}, err
	}
	return m, nil
}

// SecretPolicy 拒绝本地默认凭据，部署注入的开发材料清单由 pkg/conf 追加。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: []string{
		"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD
		"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD
		"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD
		"2d368d6bbdaa76c71fce8932c6b0076f9c5b78b2be26b44ef9adf36dd2a2b5c0", // IOT_VALKEY_SCHEDULER_PASSWORD
	}}
}

func load(target any, path string, opts []conf.Option) error {
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix), conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(target, all...); err != nil {
		return fmt.Errorf("scheduler: 加载配置: %w", err)
	}
	return nil
}
