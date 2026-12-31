// Package conf 是 pki 的配置结构（设计文档第 8、11 节）：默认值、校验与加载。环境变量前缀 IOT_PKI_，层级用 __；
// 密钥一律经 *_FILE 从 secret 文件注入（CFG-30），预发布和生产环境由 pkg/conf 检查弱口令、占位符与开发密钥指纹。
package conf

import (
	"errors"
	"fmt"
	"regexp"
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
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

// Name 是服务名。
const Name = "pki"

// EnvPrefix 是环境变量前缀。
const EnvPrefix = "IOT_PKI_"

// 内部方法权限只允许授予 connector。
const (
	PermBinding = "pki:certificateBinding:resolve"
	PermCRL     = "pki:certificateRevocationList:read"
)

// kidPattern 是 kid 的格式：pkg/conf 把环境变量键转为小写，kid 只能是小写字母数字。
var kidPattern = regexp.MustCompile(`^[a-z0-9]{1,32}$`)

// Config 是 pki 的完整配置。
type Config struct {
	// App 为进程级配置（日志、追踪、管理端口、优雅退出），默认 name=pki。
	App app.Config `koanf:"app"`
	// GRPC 为 gRPC 服务端配置，默认 :9000；pki 没有业务 HTTP 端口。
	GRPC grpcx.ServerConfig `koanf:"grpc"`
	// DB 为运行时连接（pki_app，经 PgBouncer 连主库；内部接口不读只读副本）。
	DB db.Config `koanf:"db"`
	// Purge 为清理专用凭据。证书保留期任务也需此口令，关闭注销时仍必填。
	Purge purge.Config `koanf:"purge"`
	// DBPlatform 仅供受限的 CRL 与巡检任务使用。
	DBPlatform db.Config `koanf:"db_platform"`
	// NATS 为消息总线连接（用户 pki）。
	NATS mq.Config `koanf:"nats"`
	// Outbox 为 outbox relay 配置。
	Outbox outbox.RelayConfig `koanf:"outbox"`
	// Leader 为选主配置（outbox.pki、expiry.pki）。
	Leader leader.Config `koanf:"leader"`
	// KMS 为密钥加密密钥（KEK）配置。
	KMS crypto.KMSConfig `koanf:"kms"`
	// PrincipalToken 为内部主体令牌的校验配置（受众 iot-internal，只含公钥与 kid 策略，ADR-0027）。
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	// ServiceToken 为 pki 自身的服务身份签名密钥（调用 iam 等内部接口）。
	ServiceToken ServiceTokenConfig `koanf:"service_token"`
	// IAM 为 iam 内部接口的客户端配置（角色权限解析），默认 dns:///iam:9000。
	IAM grpcx.ClientConfig `koanf:"iam"`
	// Device 为核实申请设备身份的客户端配置，单次调用最多 1s，不重试。
	Device grpcx.ClientConfig `koanf:"device"`
	// Internal 为内部接口的调用方白名单。
	Internal InternalConfig `koanf:"internal"`
	// Pagination 为 page_token 签名密钥。
	Pagination PaginationConfig `koanf:"pagination"`
	// DefaultValidity 为省略 validity 时的证书寿命。
	DefaultValidity time.Duration `koanf:"default_validity"`
	// ExpiryInterval 为领导副本巡检到期量的周期。
	ExpiryInterval time.Duration `koanf:"expiry_interval"`
	// RateLimit 为每副本按租户的签发和代生成限额。
	RateLimit ratelimit.Limit `koanf:"ratelimit"`
	// Broadcast 为 iam 权限变更广播订阅参数。
	Broadcast BroadcastConfig `koanf:"broadcast"`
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

// ServiceTokenConfig 是 pki 的服务身份签名密钥集；签发参数（iss、ttl、leeway）沿用 principal_token。
type ServiceTokenConfig struct {
	// Active 为当前签名密钥的 kid（小写字母数字），必须配置私钥；本地为 pkidev1。
	Active string `koanf:"active"`
	// Keys 为 kid → 私钥；用 map 而非切片（切片元素无法经环境变量注入）。
	Keys map[string]ServiceKey `koanf:"keys"`
}

// InternalConfig 是内部接口的调用方白名单。
type InternalConfig struct {
	// Callers 为服务名 → 允许的内部权限码；只允许 connector。
	Callers map[string][]string `koanf:"callers"`
}

// PaginationConfig 是 page_token 签名密钥。
type PaginationConfig struct {
	// Key 为签名密钥（≥ 32 字符）。
	Key string `koanf:"key" secret:"min=32"`
	// PreviousKey 为轮换过渡期的旧密钥（只验签）。
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// BroadcastConfig 是 iam 权限变更广播订阅参数。
type BroadcastConfig struct {
	// MaxVersionJump 为单次版本跳变上限，超出只清缓存不提升版本，默认 1000。
	MaxVersionJump int64 `koanf:"max_version_jump"`
}

// DefaultConfig 返回默认配置。
func DefaultConfig() Config {
	c := Config{
		App:        app.DefaultConfig(Name),
		GRPC:       grpcx.DefaultServerConfig(),
		DB:         db.DefaultConfig(Name),
		DBPlatform: db.DefaultConfig("pki-platform"),
		NATS:       mq.DefaultConfig(),
		Leader:     leader.Config{},
		KMS:        crypto.DefaultKMSConfig(),
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig:     authn.DefaultPrincipalTokenConfig(),
			TrustedClientInfoIssuers: []string{"apigw"},
		},
		IAM:    iamClientConfig(),
		Device: deviceClientConfig(),
		Internal: InternalConfig{Callers: map[string][]string{
			"connector": {PermBinding, PermCRL},
		}},
		DefaultValidity: 90 * 24 * time.Hour, ExpiryInterval: 15 * time.Minute,
		RateLimit: ratelimit.Limit{Rate: 5, Burst: 20, Period: time.Second},
		Broadcast: BroadcastConfig{MaxVersionJump: 1000},
	}
	c.DBPlatform.AllowPlatform = true
	c.DBPlatform.MaxConns = 4
	c.NATS.Name, c.NATS.User = Name, Name
	return c
}

// iamClientConfig 返回 iam 客户端的默认配置：单次调用超时 1s（设计第 13 节，在 authz 的加载超时 3s 之内）。
func iamClientConfig() grpcx.ClientConfig {
	c := grpcx.DefaultClientConfig("dns:///iam:9000")
	c.Timeout = time.Second
	return c
}

func deviceClientConfig() grpcx.ClientConfig {
	c := grpcx.DefaultClientConfig("dns:///device:9000")
	c.Timeout, c.MaxAttempts = time.Second, 1
	return c
}

// IsProd 实现 conf.Environment：生产环境下 conf.Load 检查密钥强度（SEC-05）。
func (c Config) IsProd() bool { return c.App.IsProd() }

// Validate 实现 conf.Validator。
func (c Config) Validate() error {
	prod := c.IsProd()
	errs := []error{
		c.App.Validate(), c.DB.Validate(), c.DBPlatform.Validate(), c.NATS.Validate(), c.Outbox.Validate(),
		c.KMS.Validate(prod), c.validateTokens(), c.validateInternal(), c.validateLimits(),
	}
	if c.DB.AllowPlatform || !c.DBPlatform.AllowPlatform {
		errs = append(errs, errors.New("只有 db_platform 必须且允许使用平台模式"))
	}
	if c.Purge.DB.Password == "" {
		errs = append(errs, errors.New("purge.db.password 不能为空"))
	}
	if c.GRPC.Addr == "" {
		errs = append(errs, errors.New("grpc.addr 不能为空"))
	}
	if c.IAM.Target == "" {
		errs = append(errs, errors.New("iam.target 不能为空"))
	}
	if c.Device.Target == "" || c.Device.Timeout <= 0 || c.Device.Timeout > time.Second || c.Device.MaxAttempts != 1 {
		errs = append(errs, errors.New("device.target 不能为空，timeout 须在 (0, 1s] 内，max_attempts 须为 1"))
	}
	if len(c.Pagination.Key) < 32 {
		errs = append(errs, errors.New("pagination.key 长度须 ≥ 32"))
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

// validateInternal 校验内部方法授权与入站签发方，防止服务密钥签发用户身份。
func (c Config) validateInternal() error {
	for svc, perms := range c.Internal.Callers {
		if svc != "connector" {
			return errors.New("internal.callers 仅允许 connector")
		}
		for _, p := range perms {
			if p != PermBinding && p != PermCRL {
				return errors.New("internal.callers 含未登记的权限")
			}
		}
	}
	return c.validateIssuers()
}

func (c Config) validateIssuers() error {
	for _, key := range c.PrincipalToken.Keys {
		switch key.Service {
		case "apigw":
			for _, kind := range key.PrincipalTypes {
				if !slices.Contains([]string{"user", "app", "service"}, kind) {
					return errors.New("apigw 身份策略无效")
				}
			}
		case "connector":
			if !slices.Equal(key.PrincipalTypes, []string{"service"}) {
				return errors.New("connector 只能签发服务身份")
			}
		default:
			return errors.New("principal_token 含未登记的签发方")
		}
	}
	return nil
}

// validateLimits 同时约束默认有效期和监控周期。
func (c Config) validateLimits() error {
	if c.DefaultValidity < time.Hour || c.DefaultValidity > 365*24*time.Hour {
		return errors.New("证书默认有效期超出范围")
	}
	if c.ExpiryInterval < time.Minute || c.ExpiryInterval > time.Hour {
		return errors.New("巡检周期必须在 1 分钟到 1 小时内")
	}
	if c.Broadcast.MaxVersionJump < 1 {
		return errors.New("broadcast.max_version_jump 须 ≥ 1")
	}
	return c.RateLimit.Validate()
}

// SecretPolicy 返回预发布和生产环境的密钥检查策略：开发用密钥按指纹拦截（L-16）。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: DevSecretFingerprints}
}

// DevSecretFingerprints 是 deploy/compose/.env.example 中 pki 用到的固定开发值的 SHA-256（对注入后的最终配置值计算，
// 即 secret 文件去掉末尾换行后的内容），预发布和生产环境的配置密钥命中即拒绝。修改或新增这些开发值时同步登记，
// 由 conf_test 与 .env.example 逐项比对。make env 随机生成的材料由 app.dev_secret_sha256 追加。
var DevSecretFingerprints = []string{
	"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD（db.password）
	"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD（migrate.password）
	"68f9c993f2c0456c746090f3746231fd1086f27a96021dded78cee817dbff930", // IOT_PG_PLATFORM_PASSWORD
}

// LoadConfig 按「默认值 → YAML（可选）→ IOT_PKI_ 环境变量 → *_FILE」加载配置并校验。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	cfg := DefaultConfig()
	if err := load(&cfg, path, opts...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Migration 是一次性迁移作业的配置，不需要任何运行时签名密钥或 KEK。
type Migration struct {
	App     app.Config `koanf:"app"`
	Migrate struct {
		db.Config    `koanf:",squash"`
		AppRole      string `koanf:"app_role"`
		PlatformRole string `koanf:"platform_role"`
		ImportRole   string `koanf:"import_role"`
		ReadOnlyRole string `koanf:"read_only_role"`
	} `koanf:"migrate"`
}

// IsProd 决定迁移是否只允许前滚。
func (c Migration) IsProd() bool { return c.App.IsProd() }

// Validate 校验迁移连接。
func (c Migration) Validate() error { return errors.Join(c.App.Validate(), c.Migrate.Validate()) }

// LoadMigration 只读取迁移所需凭据。
func LoadMigration(path string, opts ...conf.Option) (Migration, error) {
	c := Migration{App: app.DefaultConfig(Name)}
	c.Migrate.Config = db.DefaultMigrateConfig(Name)
	c.Migrate.AppRole, c.Migrate.PlatformRole = "pki_app", "pki_platform"
	c.Migrate.ImportRole, c.Migrate.ReadOnlyRole = "pki_importer", "pki_ro"
	opts = append(slices.Clip(opts), conf.WithEnvSections("app", "migrate"))
	if err := load(&c, path, opts...); err != nil {
		return Migration{}, err
	}
	return c, nil
}

// Import 是离线导入作业的独立配置。使用单独的受限连接，不持有迁移权限。
type Import struct {
	App app.Config       `koanf:"app"`
	DB  db.Config        `koanf:"db_import"`
	KMS crypto.KMSConfig `koanf:"kms"`
}

// IsProd 保护生产环境的密钥使用。
func (c Import) IsProd() bool { return c.App.IsProd() }

// Validate 校验导入连接和 KMS。
func (c Import) Validate() error {
	if c.DB.AllowPlatform {
		return errors.New("导入账号禁止跨租户访问")
	}
	return errors.Join(c.App.Validate(), c.DB.Validate(), c.KMS.Validate(c.IsProd()))
}

// LoadImport 加载一次性运维作业的配置。
func LoadImport(path string, opts ...conf.Option) (Import, error) {
	c := Import{App: app.DefaultConfig(Name), DB: db.DefaultConfig("pki-import"), KMS: crypto.DefaultKMSConfig()}
	c.DB.MaxConns = 1
	if err := load(&c, path, opts...); err != nil {
		return Import{}, err
	}
	return c, nil
}

func load(target any, path string, opts ...conf.Option) error {
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix),
		conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(target, all...); err != nil {
		return fmt.Errorf("pki: 加载配置: %w", err)
	}
	return nil
}
