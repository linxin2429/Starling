// Package conf 是 iam 的配置结构（设计文档第 11 节）：默认值、校验与加载。环境变量前缀 IOT_IAM_，层级用 __；
// 密钥一律经 *_FILE 从 secret 文件注入（CFG-30），预发布和生产环境由 pkg/conf 检查弱口令、占位符与开发密钥指纹。
package conf

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/purge"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

// Name 是服务名。
const Name = "iam"

// EnvPrefix 是环境变量前缀。
const EnvPrefix = "IOT_IAM_"

// 权限码：内部方法的调用方白名单使用（设计第 9.2 节）。
const (
	PermResolveRolePermissions        = "iam:rolePermission:resolve"
	PermExpandDepartments             = "iam:department:expand"
	PermResolveAccessKey              = "iam:accessKey:resolve"
	PermListTenantStates              = "iam:tenantState:read"
	PermBatchGetTenantQuotas          = "iam:tenantQuota:read"
	PermBatchCheckGrants              = "iam:grant:batchCheck"
	PermResolveNotificationRecipients = "iam:notificationRecipient:resolve"
)

// Config 是 iam 的完整配置。
type Config struct {
	Units            string                  `koanf:"units"`
	ExternalIdentity *ExternalIdentityConfig `koanf:"external_identity"`
	OSS              *ObjectStoreConfig      `koanf:"oss"`
	// App 为进程级配置（日志、追踪、管理端口、优雅退出），默认 name=iam。
	App app.Config `koanf:"app"`
	// GRPC 为 gRPC 服务端配置，默认 :9000。
	GRPC grpcx.ServerConfig `koanf:"grpc"`
	// HTTP 为 HTTP 服务端配置（只提供 JWKS），默认 :8080。
	HTTP httpx.ServerConfig `koanf:"http"`
	// DB 为运行时连接（iam_app，经 PgBouncer）。
	DB db.Config `koanf:"db"`
	// Purge 为 IAM 清理专用凭据，关闭清理时可省略。
	Purge purge.Config `koanf:"purge"`
	// DBDEK 为 DEKStore 专用连接池（账号 iam_app，独立的小连接池，绝不加入业务事务，设计第 8.3 节）。
	DBDEK db.Config `koanf:"db_dek"`
	// DBPlatform 为平台任务连接池（iam_platform，allow_platform=true），只供 iam dek rewrap；dsn 为空表示未配置。
	DBPlatform db.Config `koanf:"db_platform"`
	// Migrate 为迁移连接（iam_migrator，直连主库），partman 也使用此连接。
	Migrate MigrateConfig `koanf:"migrate"`
	// Cache 为 Valkey（ACL 用户 iam），生产必须配置口令。
	Cache cache.Config `koanf:"cache"`
	// NATS 为消息总线连接。
	NATS mq.Config `koanf:"nats"`
	// Outbox 为 outbox relay 配置。
	Outbox outbox.RelayConfig `koanf:"outbox"`
	// Leader 为选主配置（outbox.iam、partman.iam、catalog.iam、cleanup.iam、access-key-cleanup.iam）。
	Leader leader.Config `koanf:"leader"`
	// KMS 为密钥加密密钥（KEK）配置。
	KMS crypto.KMSConfig `koanf:"kms"`
	// Envelope 为信封加密配置。
	Envelope crypto.EnvelopeConfig `koanf:"envelope"`
	// Password 为口令哈希配置。
	Password PasswordConfig `koanf:"password"`
	// JWT 为用户访问令牌签名密钥集（只由 iam 持有）。
	JWT JWTConfig `koanf:"jwt"`
	// UserToken 为用户访问令牌参数（15 分钟）。
	UserToken authn.UserTokenConfig `koanf:"user_token"`
	// PrincipalToken 为内部主体令牌的校验配置（受众 iot-internal-iam，只含公钥与 kid 策略，ADR-0027）。
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	// Internal 为内部接口的调用方白名单。
	Internal InternalConfig `koanf:"internal"`
	// Refresh 为 refresh token 的 MAC 密钥与宽限期（ADR-0026）。
	Refresh RefreshConfig `koanf:"refresh"`
	// Captcha 为验证码配置。
	Captcha CaptchaConfig `koanf:"captcha"`
	// PII 为个人信息盲索引配置。
	PII PIIConfig `koanf:"pii"`
	// Login 为登录限流、哈希与降级配置。
	Login LoginConfig `koanf:"login"`
	// Pagination 为 page_token 签名密钥。
	Pagination PaginationConfig `koanf:"pagination"`
	// Platform 为平台租户的补偿控制（SEC-43 偏差）。
	Platform PlatformConfig `koanf:"platform"`
	// Broadcast 为权限变更广播订阅参数。
	Broadcast BroadcastConfig `koanf:"broadcast"`
	// PolicyBounds 为平台对租户安全策略的边界与默认值。
	PolicyBounds PolicyBoundsConfig `koanf:"policy_bounds"`
	// Audit 为审计落库配置。
	Audit AuditConfig `koanf:"audit"`
	// LoginLog 为登录日志配置。
	LoginLog LoginLogConfig `koanf:"login_log"`
	// Session 为会话清理配置。
	Session SessionConfig `koanf:"session"`
	// Catalog 为平台目录同步配置。
	Catalog CatalogConfig `koanf:"catalog"`
	// Features 为部署级开关，与套餐功能和租户覆盖分离。
	Features FeatureConfig `koanf:"features"`
}

// FeatureConfig 控制租户注销的上线次序。
type FeatureConfig struct {
	// TenantPurge 控制租户注销入口，默认关闭。
	TenantPurge bool `koanf:"tenant_purge"`
}

// MigrateConfig 是迁移连接与迁移中引用的部署角色名。
type MigrateConfig struct {
	db.Config `koanf:",squash"`
	// AppRole 为运行时账号的角色名，默认 iam_app（审计表 REVOKE、分区权限使用）。
	AppRole string `koanf:"app_role"`
	// PlatformRole 为平台账号的角色名，默认 iam_platform（DEK 平台策略使用）。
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

// PasswordConfig 是口令哈希配置。
type PasswordConfig struct {
	// Hash 为 argon2id 参数，不得低于 pkg 下限（m=19456 KiB、t=2、p=1）。
	Hash crypto.PasswordParams `koanf:"hash"`
	// MaxConcurrency 为 argon2id 并发上限（内存约为并发 × m），默认 2 × GOMAXPROCS。
	MaxConcurrency int `koanf:"max_concurrency"`
	// QueueTimeout 为等待并发许可的上限，超过返回 UNAVAILABLE，默认 2s。
	QueueTimeout time.Duration `koanf:"queue_timeout"`
}

// JWTKey 是一把用户访问令牌签名密钥（map 的键为 kid）。
type JWTKey struct {
	// PrivateKey 为 PKCS#8 PEM 私钥（经 *_FILE 注入）；只验签的旧密钥可只配置 PublicKey。
	PrivateKey string `koanf:"private_key" secret:"optional"`
	// PublicKey 为 PKIX PEM 公钥。
	PublicKey string `koanf:"public_key" secret:"optional"`
}

// JWTConfig 是用户访问令牌签名密钥集；用 map 而非切片（切片元素无法经环境变量注入）。
type JWTConfig struct {
	// Active 为当前签名密钥的 kid，必须配置私钥。
	Active string `koanf:"active"`
	// Keys 为 kid → 密钥。
	Keys map[string]JWTKey `koanf:"keys"`
}

// PrincipalTokenConfig 是内部主体令牌的校验配置。
type PrincipalTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	// Keys 为 kid → 公钥与签发策略（只含公钥，配置校验拒绝私钥）：apigw 允许 user / app / service，
	// 业务服务只允许 service 且 sub 等于登记的服务名（ADR-0027）。
	Keys map[string]authn.VerifierKeyConfig `koanf:"keys"`
	// TrustedClientInfoIssuers 为可信的客户端信息来源（签发方服务名），默认 apigw（SEC-67）。
	TrustedClientInfoIssuers []string `koanf:"trusted_client_info_issuers"`
}

// InternalConfig 是内部接口的调用方白名单。
type InternalConfig struct {
	// Callers 为服务名 → 允许的权限码；iam:accessKey:resolve 只能授予 apigw（配置校验强制）。
	Callers map[string][]string `koanf:"callers"`
}

// RefreshKey 是一把 refresh MAC 密钥。
type RefreshKey struct {
	// Key 为 MAC 密钥（≥ 32 字符，经 *_FILE 注入）。
	Key string `koanf:"key" secret:"min=32"`
}

// RefreshConfig 是 refresh token 配置。
type RefreshConfig struct {
	// Active 为当前使用的密钥 kid；旧 kid 保留到会话绝对超时（最长 30 天）后移除。
	Active string `koanf:"active"`
	// Keys 为 kid → 密钥。
	Keys map[string]RefreshKey `koanf:"keys"`
	// ReuseGrace 为并发刷新的宽限期（0～30s），默认 5s。
	ReuseGrace time.Duration `koanf:"reuse_grace"`
}

// CaptchaConfig 是验证码配置。
type CaptchaConfig struct {
	// Key 为验证码答案的 HMAC 密钥（≥ 32 字符）。
	Key string `koanf:"key" secret:"min=32"`
	// TTL 为验证码有效期，默认 120s。
	TTL time.Duration `koanf:"ttl"`
}

// PIIConfig 是个人信息配置。
type PIIConfig struct {
	// HMACKey 为邮箱 / 手机号盲索引的 HMAC 密钥（≥ 32 字符，只用于盲索引）。
	HMACKey string `koanf:"hmac_key" secret:"min=32"`
}

// LoginConfig 是登录配置。
type LoginConfig struct {
	// KeyHashKey 为 Valkey 键中登录名、IP、未知租户编码的哈希密钥（≥ 32 字符，一钥一用）。
	KeyHashKey string `koanf:"key_hash_key" secret:"min=32"`
	// DefaultTenantCode 为私有化单租户部署时省略租户编码的默认值；为空表示必须提供。
	DefaultTenantCode string `koanf:"default_tenant_code"`
	// IPLimit 为每个客户端 IP 的登录限额，默认每分钟 30 次。
	IPLimit ratelimit.Limit `koanf:"ip_limit"`
	// UserLimit 为每个「租户键 + 登录名」的登录限额，默认每分钟 10 次。
	UserLimit ratelimit.Limit `koanf:"user_limit"`
	// UntrustedLimit 为未携带 apigw 有效令牌的匿名请求（未知来源）按对端地址的限额，默认每分钟 5 次。
	UntrustedLimit ratelimit.Limit `koanf:"untrusted_limit"`
	// DegradedDivisor 为 Valkey 不可用时进程内限额的除数（限额 = 正常限额 ÷ 该值），默认 5。
	DegradedDivisor int `koanf:"degraded_divisor"`
	// DegradedCounterSize 为 Valkey 不可用时进程内失败计数的 LRU 上限，默认 100000。
	DegradedCounterSize int `koanf:"degraded_counter_size"`
}

// PaginationConfig 是 page_token 签名密钥。
type PaginationConfig struct {
	// Key 为签名密钥（≥ 32 字符）。
	Key string `koanf:"key" secret:"min=32"`
	// PreviousKey 为轮换过渡期的旧密钥（只验签）。
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// PlatformConfig 是平台租户的补偿控制（SEC-43 偏差，设计第 14 节）。
type PlatformConfig struct {
	// RequireLoginAllowlist 为 true 时平台租户未配置登录 IP 白名单则拒绝平台租户登录；生产环境强制为 true。
	RequireLoginAllowlist bool `koanf:"require_login_allowlist"`
}

// BroadcastConfig 是权限变更广播订阅参数。
type BroadcastConfig struct {
	// MaxVersionJump 为单次版本跳变上限，超出只清缓存不提升版本，默认 1000。
	MaxVersionJump int64 `koanf:"max_version_jump"`
}

// PolicyBoundsConfig 是平台对租户安全策略的边界与默认值。
type PolicyBoundsConfig struct {
	// MinPasswordLength 为租户可设置的口令最小长度的下限（≥ 8），默认 8。
	MinPasswordLength int `koanf:"min_password_length"`
	// DefaultMinPasswordLength 为新租户的口令最小长度默认值，默认 12（ASVS 2.1.1）。
	DefaultMinPasswordLength int `koanf:"default_min_password_length"`
	// AllowTenantLoginPolicyOverride 为 false 时普通租户的锁定与验证码策略固定为默认值（需要隐藏租户编码是否存在的部署）。
	AllowTenantLoginPolicyOverride bool `koanf:"allow_tenant_login_policy_override"`
	// Platform 为平台租户更严的边界。
	Platform PlatformBoundsConfig `koanf:"platform"`
}

// PlatformBoundsConfig 是平台租户的安全策略边界（只能比默认值更严）。
type PlatformBoundsConfig struct {
	// MaxFailures 为锁定前允许的失败次数上限，默认 5。
	MaxFailures int `koanf:"max_failures"`
	// MinLockDuration 为锁定时长下限，默认 30m。
	MinLockDuration time.Duration `koanf:"min_lock_duration"`
	// MaxIdleTimeout 为空闲超时上限，默认 30m。
	MaxIdleTimeout time.Duration `koanf:"max_idle_timeout"`
	// MaxAbsoluteTimeout 为绝对超时上限，默认 8h。
	MaxAbsoluteTimeout time.Duration `koanf:"max_absolute_timeout"`
}

// AuditConfig 是审计落库配置。
type AuditConfig struct {
	// Retention 为审计日志保留期，默认 365 天（下限 180 天，PG-60）。
	Retention time.Duration `koanf:"retention"`
	// Consumer 为 iam-audit 消费者参数。
	Consumer AuditConsumerConfig `koanf:"consumer"`
	// MaxFutureSkew 为 occur_time 晚于接收时间的上限，默认 5m。
	MaxFutureSkew time.Duration `koanf:"max_future_skew"`
	// MaxAge 为 occur_time 早于接收时间的上限，默认 30 天（下限 15 天，覆盖 DLQ 14 天重放窗口）。
	MaxAge time.Duration `koanf:"max_age"`
}

// AuditConsumerConfig 是 iam-audit 消费者参数（设计第 10 节）。
type AuditConsumerConfig struct {
	// AckWait 默认 30s。
	AckWait time.Duration `koanf:"ack_wait"`
	// HandleTimeout 为整批消息的处理超时，默认 15s，不得超过 AckWait 的 80%（pkg/mq 为续期与确认预留 1/5）。
	HandleTimeout time.Duration `koanf:"handle_timeout"`
	// BatchSize 为每次拉取与每批处理的消息数上限，默认 64。
	BatchSize int `koanf:"batch_size"`
	// Concurrency 为并发处理的批数，默认 4。
	Concurrency int `koanf:"concurrency"`
	// MaxAckPending 默认 1024（≥ 副本数 ×（1 + 并发）× BatchSize）。
	MaxAckPending int `koanf:"max_ack_pending"`
	// MaxDeliver 默认 5，之后进入 dlq.iam.iam-audit。
	MaxDeliver int `koanf:"max_deliver"`
}

// LoginLogConfig 是登录日志配置。
type LoginLogConfig struct {
	// Retention 为登录日志保留期，默认 180 天（下限 180 天）。
	Retention time.Duration `koanf:"retention"`
}

// SessionConfig 是会话清理配置。
type SessionConfig struct {
	// CleanupInterval 为清理周期，默认 10m。
	CleanupInterval time.Duration `koanf:"cleanup_interval"`
	// RetentionAfterEnd 为会话结束后的保留时长，默认 30 天。
	RetentionAfterEnd time.Duration `koanf:"retention_after_end"`
}

// CatalogConfig 是平台目录同步配置。
type CatalogConfig struct {
	// SyncInterval 为同步周期（启动时立即执行一次），默认 10m。
	SyncInterval time.Duration `koanf:"sync_interval"`
}

func inRange[T int | time.Duration](v, lo, hi T) bool { return v >= lo && v <= hi }

// minLogRetention 是审计与登录日志保留期的下限（PG-60）。
const minLogRetention = 180 * 24 * time.Hour

// DefaultConfig 返回默认配置。
func DefaultConfig() Config {
	c := Config{
		Units:      "api",
		App:        app.DefaultConfig(Name),
		GRPC:       grpcx.DefaultServerConfig(),
		HTTP:       httpx.DefaultServerConfig(),
		DB:         db.DefaultConfig(Name),
		DBDEK:      db.DefaultConfig(Name + "-dek"),
		DBPlatform: db.DefaultConfig(Name + "-platform"),
		Migrate: MigrateConfig{
			Config: db.DefaultMigrateConfig(Name), AppRole: "iam_app", PlatformRole: "iam_platform",
		},
		Cache:    cache.DefaultConfig(Name),
		NATS:     mq.DefaultConfig(),
		Leader:   leader.Config{},
		KMS:      crypto.DefaultKMSConfig(),
		Envelope: crypto.DefaultEnvelopeConfig(),
		Password: PasswordConfig{
			Hash:           crypto.DefaultPasswordParams(),
			MaxConcurrency: 2 * runtime.GOMAXPROCS(0),
			QueueTimeout:   2 * time.Second,
		},
		UserToken: authn.DefaultUserTokenConfig(),
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig:     authn.DefaultPrincipalTokenConfig(),
			TrustedClientInfoIssuers: []string{"apigw"},
		},
		Internal: InternalConfig{Callers: map[string][]string{
			"apigw": {PermResolveAccessKey, PermListTenantStates},
			// product 不受部门数据范围约束（product 设计 D15），不调用 ExpandDepartments（最小权限）
			"product": {PermResolveRolePermissions},
			"device":  {PermResolveRolePermissions, PermExpandDepartments, PermBatchGetTenantQuotas},
			"pki":     {PermResolveRolePermissions, PermExpandDepartments},
			// 数据面服务的部门范围交由 device 展开；仅 connector 与 data 需要全量租户状态。
			"connector": {PermListTenantStates, PermResolveRolePermissions},
			"command":   {PermResolveRolePermissions, PermBatchCheckGrants},
			"data":      {PermListTenantStates, PermResolveRolePermissions, PermBatchCheckGrants},
			"rule":      {PermResolveRolePermissions, PermBatchCheckGrants, PermBatchGetTenantQuotas},
			"alarm":     {PermResolveRolePermissions, PermBatchCheckGrants},
			"notify":    {PermResolveRolePermissions, PermBatchCheckGrants, PermResolveNotificationRecipients},
			"push":      {PermResolveRolePermissions},
		}},
		Refresh: RefreshConfig{ReuseGrace: 5 * time.Second},
		Captcha: CaptchaConfig{TTL: 2 * time.Minute},
		Login: LoginConfig{
			IPLimit:         ratelimit.PerMinute(30),
			UserLimit:       ratelimit.PerMinute(10),
			UntrustedLimit:  ratelimit.PerMinute(5),
			DegradedDivisor: 5, DegradedCounterSize: 100000,
		},
		Broadcast: BroadcastConfig{MaxVersionJump: 1000},
		PolicyBounds: PolicyBoundsConfig{
			MinPasswordLength: 8, DefaultMinPasswordLength: 12, AllowTenantLoginPolicyOverride: true,
			Platform: PlatformBoundsConfig{
				MaxFailures: 5, MinLockDuration: 30 * time.Minute, MaxIdleTimeout: 30 * time.Minute,
				MaxAbsoluteTimeout: 8 * time.Hour,
			},
		},
		Audit: AuditConfig{
			Retention: 365 * 24 * time.Hour, MaxFutureSkew: 5 * time.Minute, MaxAge: 30 * 24 * time.Hour,
			Consumer: AuditConsumerConfig{
				AckWait: 30 * time.Second, HandleTimeout: 15 * time.Second, BatchSize: 64, Concurrency: 4,
				MaxAckPending: 1024, MaxDeliver: 5,
			},
		},
		LoginLog: LoginLogConfig{Retention: minLogRetention},
		Session:  SessionConfig{CleanupInterval: 10 * time.Minute, RetentionAfterEnd: 30 * 24 * time.Hour},
		Catalog:  CatalogConfig{SyncInterval: 10 * time.Minute},
	}
	c.PrincipalToken.Audience = authn.AudienceInternalIAM
	// iam 的 Valkey 只承载认证路径的小命令（计数、锁标记、验证码、限流），不可用时按进程内计数降级：
	// 读写超时取与单次调用上限（internal/data 的 authValkeyCallTimeout）相同的 250ms，使已建立连接不响应时同样快速降级。
	c.Cache.ReadTimeout = 250 * time.Millisecond
	c.Cache.WriteTimeout = 250 * time.Millisecond
	c.DBDEK.MaxConns = 4
	c.DBPlatform.MaxConns = 2
	c.DBPlatform.AllowPlatform = true
	c.NATS.Name = Name
	return c
}

// IsProd 实现 conf.Environment：生产环境下 conf.Load 检查密钥强度（SEC-05）。
func (c Config) IsProd() bool { return c.App.IsProd() }

// PlatformPoolEnabled 表示是否配置了平台连接池。
func (c Config) PlatformPoolEnabled() bool { return c.DBPlatform.DSN != "" }

// Validate 实现 conf.Validator。
func (c Config) Validate() error {
	prod := c.IsProd()
	errs := []error{
		c.App.Validate(), c.DB.Validate(), c.DBDEK.Validate(), c.Migrate.Validate(), c.NATS.Validate(),
		c.Outbox.Validate(), c.KMS.Validate(prod), c.Password.Hash.Validate(), c.validateKeys(),
		c.validateInternal(), c.validateLimits(), c.validatePolicy(prod), c.validateRetention(), c.validateDeployment(),
	}
	if c.PlatformPoolEnabled() {
		errs = append(errs, c.DBPlatform.Validate())
		if !c.DBPlatform.AllowPlatform {
			errs = append(errs, errors.New("db_platform.allow_platform 必须为 true"))
		}
	}
	if c.DBDEK.AllowPlatform || c.DB.AllowPlatform {
		errs = append(errs, errors.New("db 与 db_dek 不能启用平台模式（只有 db_platform 可以）"))
	}
	if c.GRPC.Addr == "" || c.HTTP.Addr == "" {
		errs = append(errs, errors.New("grpc.addr 与 http.addr 不能为空"))
	}
	if c.Password.MaxConcurrency < 1 || c.Password.QueueTimeout <= 0 {
		errs = append(errs, errors.New("password.max_concurrency 须 ≥ 1，password.queue_timeout 须为正数"))
	}
	if c.Captcha.TTL < 30*time.Second || c.Captcha.TTL > 10*time.Minute {
		errs = append(errs, fmt.Errorf("captcha.ttl 须在 30s～10m 之间，实际 %s", c.Captcha.TTL))
	}
	if c.Broadcast.MaxVersionJump < 1 {
		errs = append(errs, errors.New("broadcast.max_version_jump 须 ≥ 1"))
	}
	if c.Session.CleanupInterval <= 0 || c.Session.RetentionAfterEnd < 24*time.Hour || c.Catalog.SyncInterval <= 0 {
		errs = append(errs, errors.New(
			"session.cleanup_interval、catalog.sync_interval 须为正数，session.retention_after_end ≥ 24h"))
	}
	return errors.Join(errs...)
}

// validateKeys 校验令牌与 MAC 密钥配置。
func (c Config) validateKeys() error {
	return errors.Join(c.validateTokenKeys(), c.validateRefresh(), c.validateSecrets())
}

// validateTokenKeys 校验用户令牌签名密钥与内部令牌校验配置。
func (c Config) validateTokenKeys() error {
	var errs []error
	if k, ok := c.JWT.Keys[c.JWT.Active]; c.JWT.Active == "" || !ok || k.PrivateKey == "" {
		errs = append(errs, errors.New("jwt.active 必须指向配置了 private_key 的密钥"))
	}
	if c.UserToken.Issuer == "" || c.UserToken.Audience == "" || c.UserToken.TTL <= 0 || c.UserToken.TTL > time.Hour ||
		c.UserToken.Leeway < 0 {
		errs = append(errs, errors.New("user_token：issuer、audience 不能为空，ttl 须在 (0, 1h] 内"))
	}
	if pt := c.PrincipalToken; pt.Issuer == "" || pt.TTL <= 0 || pt.Leeway < 0 {
		errs = append(errs, errors.New("principal_token：issuer 不能为空，ttl 须为正数"))
	}
	if c.PrincipalToken.Audience != authn.AudienceInternalIAM {
		errs = append(errs, fmt.Errorf("principal_token.audience 必须为 %s（iam 专用受众，ADR-0027）",
			authn.AudienceInternalIAM))
	}
	if _, _, err := authn.NewVerifierKeys(c.PrincipalToken.Keys); err != nil {
		errs = append(errs, fmt.Errorf("principal_token.keys: %w", err))
	}
	return errors.Join(errs...)
}

// validateRefresh 校验 refresh MAC 密钥。
func (c Config) validateRefresh() error {
	var errs []error
	if _, ok := c.Refresh.Keys[c.Refresh.Active]; c.Refresh.Active == "" || !ok {
		errs = append(errs, errors.New("refresh.active 必须指向已配置的密钥"))
	}
	for kid, k := range c.Refresh.Keys {
		if len(k.Key) < 32 {
			errs = append(errs, fmt.Errorf("refresh.keys.%s.key 长度须 ≥ 32", kid))
		}
	}
	if c.Refresh.ReuseGrace < 0 || c.Refresh.ReuseGrace > 30*time.Second {
		errs = append(errs, errors.New("refresh.reuse_grace 须在 0～30s 之间"))
	}
	return errors.Join(errs...)
}

// validateSecrets 校验各 HMAC 密钥的长度与「一钥一用」。
func (c Config) validateSecrets() error {
	var errs []error
	for name, v := range map[string]string{
		"captcha.key": c.Captcha.Key, "pii.hmac_key": c.PII.HMACKey, "login.key_hash_key": c.Login.KeyHashKey,
		"pagination.key": c.Pagination.Key,
	} {
		if len(v) < 32 {
			errs = append(errs, fmt.Errorf("%s 长度须 ≥ 32", name))
		}
	}
	distinct := map[string]bool{}
	for _, v := range []string{c.Captcha.Key, c.PII.HMACKey, c.Login.KeyHashKey, c.Pagination.Key} {
		if v != "" && distinct[v] {
			errs = append(errs, errors.New("captcha.key、pii.hmac_key、login.key_hash_key、pagination.key 必须互不相同（一钥一用）"))
			break
		}
		distinct[v] = true
	}
	return errors.Join(errs...)
}

// validateInternal 校验内部方法的调用方白名单，敏感读取只能授权给指定的逻辑服务身份。
func (c Config) validateInternal() error {
	known := map[string][]string{
		PermResolveRolePermissions: nil,
		PermExpandDepartments:      nil,
		PermListTenantStates:       nil,
		PermBatchGetTenantQuotas: {
			"device", "product", "connector", "processor", "rule", "command", "ota", "data", "pki",
		},
		PermResolveAccessKey:              {"apigw"},
		PermBatchCheckGrants:              {"rule", "alarm", "notify", "command", "data"},
		PermResolveNotificationRecipients: {"notify"},
	}
	var errs []error
	for svc, perms := range c.Internal.Callers {
		for _, p := range perms {
			allowed, ok := known[p]
			if !ok {
				errs = append(errs, fmt.Errorf("internal.callers.%s 含未知的内部权限码 %s", svc, p))
			}
			if allowed != nil && !slices.Contains(allowed, svc) {
				errs = append(errs, fmt.Errorf("internal.callers.%s 不能授予 %s（只允许 %v）", svc, p, allowed))
			}
		}
	}
	return errors.Join(errs...)
}

func (c Config) validateLimits() error {
	var errs []error
	for name, l := range map[string]ratelimit.Limit{
		"login.ip_limit": c.Login.IPLimit, "login.user_limit": c.Login.UserLimit,
		"login.untrusted_limit": c.Login.UntrustedLimit,
	} {
		if err := l.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	if c.Login.DegradedDivisor < 1 || c.Login.DegradedCounterSize < 1000 {
		errs = append(errs, errors.New("login.degraded_divisor 须 ≥ 1，login.degraded_counter_size 须 ≥ 1000"))
	}
	return errors.Join(errs...)
}

func (c Config) validatePolicy(prod bool) error {
	b := c.PolicyBounds
	var errs []error
	if b.MinPasswordLength < 8 || b.DefaultMinPasswordLength < b.MinPasswordLength || b.DefaultMinPasswordLength > 64 {
		errs = append(errs, errors.New("policy_bounds：min_password_length ≥ 8 且 ≤ default_min_password_length ≤ 64"))
	}
	p := b.Platform
	if !inRange(p.MaxFailures, 3, 5) || !inRange(p.MinLockDuration, 30*time.Minute, 4*time.Hour) ||
		!inRange(p.MaxIdleTimeout, 5*time.Minute, 30*time.Minute) ||
		!inRange(p.MaxAbsoluteTimeout, time.Hour, 8*time.Hour) {
		errs = append(errs, errors.New("policy_bounds.platform 只能比默认边界更严"+
			"（max_failures 3～5、min_lock_duration ≥ 30m、max_idle_timeout ≤ 30m、max_absolute_timeout ≤ 8h）"))
	}
	if prod && !c.Platform.RequireLoginAllowlist {
		errs = append(errs, errors.New("生产环境 platform.require_login_allowlist 必须为 true（MFA 偏差的补偿控制）"))
	}
	return errors.Join(errs...)
}

func validateLogRetention(audit, login time.Duration) error {
	if audit < minLogRetention || login < minLogRetention {
		return errors.New("audit.retention 与 login_log.retention 不得少于 180 天（PG-60）")
	}
	return nil
}

func (c Config) validateRetention() error {
	errs := []error{validateLogRetention(c.Audit.Retention, c.LoginLog.Retention)}
	if c.Audit.MaxAge < 15*24*time.Hour || c.Audit.MaxFutureSkew <= 0 {
		errs = append(errs, errors.New("audit.max_age 不得少于 15 天，audit.max_future_skew 须为正数"))
	}
	cc := c.Audit.Consumer
	// handle_timeout 上限与 mq.ConsumerSpec 的校验一致（AckWait − AckWait/5），使超限配置在加载时即失败，而不是 serve 装配消费者时。
	if cc.AckWait <= 0 || cc.HandleTimeout <= 0 || cc.HandleTimeout > cc.AckWait-cc.AckWait/5 || cc.BatchSize < 1 ||
		cc.Concurrency < 1 || cc.MaxAckPending < cc.BatchSize*cc.Concurrency || cc.MaxDeliver < 1 {
		errs = append(errs, errors.New(
			"audit.consumer 参数非法（handle_timeout 不超过 ack_wait 的 80%，max_ack_pending ≥ batch_size × concurrency）"))
	}
	return errors.Join(errs...)
}

// SecretPolicy 返回预发布和生产环境的密钥检查策略：开发用密钥按指纹拦截（L-16）。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: DevSecretFingerprints}
}

// DevSecretFingerprints 是 deploy/compose/.env.example 中 iam 用到的固定开发值的 SHA-256（对注入后的最终配置值计算，
// 即 secret 文件去掉末尾换行后的内容），预发布和生产环境的配置密钥与 bootstrap 口令命中即拒绝。修改或新增这些开发值时同步登记，
// 由 conf_test 与 .env.example 逐项比对。make env 随机生成的材料由 app.dev_secret_sha256 追加。
var DevSecretFingerprints = []string{
	"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD（db / db_dek.password）
	"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD（db_platform）
	"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD（migrate.password）
	"f8b0cca486c4b216ebf6b0732f0109bb2942031e7fbfbbd127cf99786673c3a8", // IOT_VALKEY_IAM_PASSWORD（cache.password）
	"8547c74533b0ce33d581d26d816103e0a1e67137a0925ac4afb33004b5fc9949", // IOT_NATS_IAM_PASSWORD（nats.password）
	"5ea08641fdb348391aa2bb3e1f51a6c4c808e81864c52a274e93f3674686c595", // IOT_IAM_KEK（kms.local.keys）
	"49d6664803491e57ba907ee30241e9412531d2967caf7a1a2f524e0fb3ca6ebf", // IOT_IAM_REFRESH_KEY（refresh.keys.*.key）
	"9fa90347cf53c1c2ec5f1d8e2cdee911530cbab841601188f66582305e1e3c02", // IOT_IAM_CAPTCHA_KEY（captcha.key）
	"4e37f97bfb6f63a7d2c9cc7e750c3f833887751dfc1ef4fc8cf191c214a1d736", // IOT_IAM_PII_HMAC_KEY（pii.hmac_key）
	"2cbedfb6d2e0febc515d4a49abc8396c0fdb98dbb876f614ca0a75da90188517", // IOT_IAM_KEY_HASH_KEY（login.key_hash_key）
	"86232f9a85a482e7325a2593591083599d11e33f4592632d404f2619083a9bf7", // IOT_IAM_PAGINATION_KEY（pagination.key）
	"1c1195c21e116797075096fd1183cc38ea1b00f41045065b88a1d7d13e51d6a6", // IOT_IAM_BOOTSTRAP_PASSWORD（bootstrap 口令）
	"140bb8dcad6f51e5015612552b5ef951c654277837e73fb6b7444207d2c80279", // IOT_IAM_SEED_PASSWORD（seed demo 口令）
}

// LoadConfig 按「默认值 → YAML（可选）→ IOT_IAM_ 环境变量 → *_FILE」加载配置并校验。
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
	// 分区维护只需两项保留期，不解码审计消费者配置。
	Audit struct {
		Retention time.Duration `koanf:"retention"`
	} `koanf:"audit"`
	LoginLog LoginLogConfig `koanf:"login_log"`
}

// Migration 从服务配置提取迁移参数，沿用同一套默认值和部署角色。
func (c *Config) Migration() Migration {
	m := Migration{App: c.App, Migrate: c.Migrate}
	m.Audit.Retention, m.LoginLog = c.Audit.Retention, c.LoginLog
	return m
}

// IsProd 决定迁移是否只允许前滚。
func (c Migration) IsProd() bool { return c.App.IsProd() }

// Validate 校验作业所需的进程和迁移配置。
func (c Migration) Validate() error {
	// goose 持有迁移会话锁时，无事务的分区索引迁移还需借用一条连接。
	if c.Migrate.MaxConns < 2 {
		return errors.New("iam: migrate.max_conns 至少为 2")
	}
	return errors.Join(c.App.Validate(), c.Migrate.Validate(),
		validateLogRetention(c.Audit.Retention, c.LoginLog.Retention))
}

// LoadMigration 支持独立作业配置和服务共用的 YAML，忽略无关的运行时环境变量及密钥文件。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	defaults := DefaultConfig()
	cfg := defaults.Migration()
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate", "audit.retention", "login_log.retention"))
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
		return fmt.Errorf("iam: 加载配置: %w", err)
	}
	return nil
}
