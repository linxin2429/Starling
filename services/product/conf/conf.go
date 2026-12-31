// Package conf 是 product 的配置结构（设计文档第 11 节）：默认值、校验与加载。环境变量前缀 IOT_PRODUCT_，层级用 __；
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
	"github.com/linxin2429/Starling/pkg/scriptclient"
)

// Name 是服务名。
const Name = "product"

// EnvPrefix 是环境变量前缀。
const EnvPrefix = "IOT_PRODUCT_"

// 内部方法的权限码（设计第 9.3 节），只能出现在 internal.callers 中。
const (
	PermResolveProductConfig = "product:productConfig:resolve"
	PermResolveThingModel    = "product:thingModel:resolve"
	PermResolveStorageSchema = "product:storageSchema:resolve"
	PermResolveProductScript = "product:productScript:resolve"
	PermVerifyProductSecret  = "product:productSecret:verify"
)

// internalPermissions 是全部内部权限码。
var internalPermissions = []string{
	PermResolveProductConfig, PermResolveThingModel, PermResolveStorageSchema,
	PermVerifyProductSecret, PermResolveProductScript,
}

// 字节单位。
const (
	mib = int64(1) << 20
	gib = int64(1) << 30
)

// kidPattern 是 kid 的格式：pkg/conf 把环境变量键转为小写，kid 只能是小写字母数字。
var kidPattern = regexp.MustCompile(`^[a-z0-9]{1,32}$`)

// Config 是 product 的完整配置。
type Config struct {
	// App 为进程级配置（日志、追踪、管理端口、优雅退出），默认 name=product。
	App app.Config `koanf:"app"`
	// GRPC 为 gRPC 服务端配置，默认 :9000；product 没有业务 HTTP 端口。
	GRPC grpcx.ServerConfig `koanf:"grpc"`
	// DB 为运行时连接（product_app，经 PgBouncer 连主库；内部接口不读只读副本）。DEKStore 另开同账号的小连接池。
	DB db.Config `koanf:"db"`
	// Purge 为产品清理专用凭据，关闭清理时可省略。
	Purge purge.Config `koanf:"purge"`
	// Migrate 为迁移连接（product_migrator，直连主库）与迁移中引用的部署角色名。
	Migrate MigrateConfig `koanf:"migrate"`
	// NATS 为消息总线连接（用户 product）。
	NATS mq.Config `koanf:"nats"`
	// Outbox 为 outbox relay 配置。
	Outbox outbox.RelayConfig `koanf:"outbox"`
	// Leader 为选主配置（outbox.product）。
	Leader leader.Config `koanf:"leader"`
	// KMS 为密钥加密密钥（KEK）配置。
	KMS crypto.KMSConfig `koanf:"kms"`
	// Envelope 为信封加密配置（productSecret）。
	Envelope crypto.EnvelopeConfig `koanf:"envelope"`
	// PrincipalToken 为内部主体令牌的校验配置（受众 iot-internal，只含公钥与 kid 策略，ADR-0027）。
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	// ServiceToken 为 product 自身的服务身份签名密钥（调用 iam 等内部接口）。
	ServiceToken ServiceTokenConfig `koanf:"service_token"`
	// IAM 为 iam 内部接口的客户端配置（角色权限解析），默认 dns:///iam:9000。
	IAM grpcx.ClientConfig `koanf:"iam"`
	// Device 为删除产品前核实设备数的客户端配置，单次调用最多 1s，不重试。
	Device grpcx.ClientConfig `koanf:"device"`
	// Script 为草稿检查与调试使用的脚本池，池名与专属表须与 processor、command 一致。
	Script scriptclient.Config `koanf:"script"`
	// Internal 为内部接口的调用方白名单。
	Internal InternalConfig `koanf:"internal"`
	// Pagination 为 page_token 签名密钥。
	Pagination PaginationConfig `koanf:"pagination"`
	// TSL 为物模型规划参数。
	TSL TSLConfig `koanf:"tsl"`
	// Quota 为部署级配额（D14）。
	Quota QuotaConfig `koanf:"quota"`
	// RateLimit 为物模型与解析脚本的按租户限流（每副本，D14）。
	RateLimit RateLimitConfig `koanf:"ratelimit"`
	// Broadcast 为 iam 权限变更广播订阅参数。
	Broadcast BroadcastConfig `koanf:"broadcast"`
}

// MigrateConfig 是迁移连接与迁移中引用的部署角色名。
type MigrateConfig struct {
	db.Config `koanf:",squash"`
	// AppRole 为运行时账号的角色名，默认 product_app（路由表的列级 GRANT 使用）。
	AppRole string `koanf:"app_role"`
	// PlatformRole 为平台账号的角色名，默认 product_platform（tenant_data_key 的平台策略使用）。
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

// ServiceTokenConfig 是 product 的服务身份签名密钥集；签发参数（iss、ttl、leeway）沿用 principal_token。
type ServiceTokenConfig struct {
	// Active 为当前签名密钥的 kid（小写字母数字），必须配置私钥；本地为 productdev1。
	Active string `koanf:"active"`
	// Keys 为 kid → 私钥；用 map 而非切片（切片元素无法经环境变量注入）。
	Keys map[string]ServiceKey `koanf:"keys"`
}

// InternalConfig 是内部接口的调用方白名单。
type InternalConfig struct {
	// Callers 为服务名 → 允许的内部权限码；签名校验只授予 device，脚本读取只授予 script（配置校验强制）。
	Callers map[string][]string `koanf:"callers"`
}

// PaginationConfig 是 page_token 签名密钥。
type PaginationConfig struct {
	// Key 为签名密钥（≥ 32 字符）。
	Key string `koanf:"key" secret:"min=32"`
	// PreviousKey 为轮换过渡期的旧密钥（只验签）。
	PreviousKey string `koanf:"previous_key" secret:"optional,min=32"`
}

// TSLConfig 是物模型规划参数。
type TSLConfig struct {
	// TextExtThreshold 为 text 写入 prop_ext 的阈值（字节，64～4096，默认 1024，D10）；只影响之后首次发布的属性。
	TextExtThreshold int `koanf:"text_ext_threshold"`
}

// QuotaConfig 是部署级配额（按套餐区分的配额随 P4，P-N-16）。
type QuotaConfig struct {
	// ProductsPerTenant 为每租户未删除的产品数上限（1～100000，默认 1000）。
	ProductsPerTenant int `koanf:"products_per_tenant"`
	// TSLBytesPerTenant 为每租户物模型和脚本存储计费字节上限（64 MiB～64 GiB，默认 1 GiB）：草稿与版本文档、
	// 发布事件的存储 schema、每产品固定 4 KiB（含软删除且未清理的产品）。
	TSLBytesPerTenant int64 `koanf:"tsl_bytes_per_tenant"`
	// ScriptVersionsPerProduct 为每产品脚本版本数上限（10～10000，默认 500）。
	ScriptVersionsPerProduct int `koanf:"script_versions_per_product"`
	// ThingModelVersionsPerProduct 为每产品已发布物模型版本数上限（10～10000，默认 500）。
	ThingModelVersionsPerProduct int `koanf:"thing_model_versions_per_product"`
}

// RateLimitConfig 是物模型与解析脚本的按租户限流（每副本）。
type RateLimitConfig struct {
	// ScriptDraft 为脚本编辑、回溯、调试与发布的限额，默认每秒 2 次、突发 10。
	ScriptDraft ratelimit.Limit `koanf:"script_draft"`
	// ScriptPublish 为脚本发布的额外限额，默认每分钟 10 次。
	ScriptPublish ratelimit.Limit `koanf:"script_publish"`
	// TSLCompute 为草稿的更新、导入、回溯，试算与发布的限额，默认每秒 2 次、突发 10。
	TSLCompute ratelimit.Limit `koanf:"tsl_compute"`
	// TSLPublish 为发布物模型的限额（在 TSLCompute 之外另计），默认每分钟 10 次。
	TSLPublish ratelimit.Limit `koanf:"tsl_publish"`
}

// BroadcastConfig 是 iam 权限变更广播订阅参数。
type BroadcastConfig struct {
	// MaxVersionJump 为单次版本跳变上限，超出只清缓存不提升版本，默认 1000。
	MaxVersionJump int64 `koanf:"max_version_jump"`
}

// DefaultConfig 返回默认配置。
func DefaultConfig() Config {
	c := Config{
		App:  app.DefaultConfig(Name),
		GRPC: grpcx.DefaultServerConfig(),
		DB:   db.DefaultConfig(Name),
		Migrate: MigrateConfig{
			Config: db.DefaultMigrateConfig(Name), AppRole: "product_app", PlatformRole: "product_platform",
		},
		NATS:     mq.DefaultConfig(),
		Leader:   leader.Config{},
		KMS:      crypto.DefaultKMSConfig(),
		Envelope: crypto.DefaultEnvelopeConfig(),
		PrincipalToken: PrincipalTokenConfig{
			PrincipalTokenConfig:     authn.DefaultPrincipalTokenConfig(),
			TrustedClientInfoIssuers: []string{"apigw"},
		},
		IAM:    iamClientConfig(),
		Device: deviceClientConfig(),
		Internal: InternalConfig{Callers: map[string][]string{
			"script":    {PermResolveProductScript},
			"rule":      {PermResolveProductConfig, PermResolveThingModel},
			"alarm":     {PermResolveProductConfig, PermResolveThingModel},
			"connector": {PermResolveProductConfig},
			"processor": {PermResolveProductConfig, PermResolveThingModel},
			"device":    {PermResolveProductConfig, PermVerifyProductSecret},
			"command":   {PermResolveProductConfig, PermResolveThingModel},
			"data":      {PermResolveProductConfig, PermResolveThingModel, PermResolveStorageSchema},
		}},
		TSL: TSLConfig{TextExtThreshold: 1024},
		Quota: QuotaConfig{
			ProductsPerTenant: 1000, TSLBytesPerTenant: gib, ThingModelVersionsPerProduct: 500,
			ScriptVersionsPerProduct: 500,
		},
		RateLimit: RateLimitConfig{
			TSLCompute:    ratelimit.Limit{Rate: 2, Burst: 10, Period: time.Second},
			TSLPublish:    ratelimit.PerMinute(10),
			ScriptDraft:   ratelimit.Limit{Rate: 2, Burst: 10, Period: time.Second},
			ScriptPublish: ratelimit.PerMinute(10),
		},
		Broadcast: BroadcastConfig{MaxVersionJump: 1000},
	}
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
		c.App.Validate(), c.DB.Validate(), c.Migrate.Validate(), c.NATS.Validate(), c.Outbox.Validate(),
		c.KMS.Validate(prod), c.validateTokens(), c.validateInternal(), c.validateLimits(),
	}
	if err := c.Script.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("script.pools: %w", err))
	}
	if c.DB.AllowPlatform {
		errs = append(errs, errors.New("db 不能启用平台模式（product 在 P1 没有平台任务）"))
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

// validateInternal 校验调用方白名单：只能出现内部权限码，签名校验只授予 device，脚本读取只授予 script。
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
			if p == PermResolveStorageSchema && svc != "data" {
				errs = append(errs, fmt.Errorf("internal.callers.%s 不能授予 %s（只允许 data）", svc, p))
			}
			if p == PermResolveProductScript && svc != "script" {
				errs = append(errs, fmt.Errorf("internal.callers.%s 不能授予 %s（只允许 script）", svc, p))
			}
			if p == PermVerifyProductSecret && svc != "device" {
				errs = append(errs, fmt.Errorf("internal.callers.%s 不能授予 %s（只允许 device）", svc, p))
			}
		}
	}
	return errors.Join(errs...)
}

// validateLimits 校验物模型参数、配额、限流与广播参数的取值范围。
func (c Config) validateLimits() error {
	var errs []error
	if c.TSL.TextExtThreshold < 64 || c.TSL.TextExtThreshold > 4096 {
		errs = append(errs, fmt.Errorf("tsl.text_ext_threshold 须在 64～4096 之间，实际 %d", c.TSL.TextExtThreshold))
	}
	q := c.Quota
	if q.ProductsPerTenant < 1 || q.ProductsPerTenant > 100000 {
		errs = append(errs, errors.New("quota.products_per_tenant 须在 1～100000 之间"))
	}
	if q.TSLBytesPerTenant < 64*mib || q.TSLBytesPerTenant > 64*gib {
		errs = append(errs, errors.New("quota.tsl_bytes_per_tenant 须在 64 MiB～64 GiB 之间"))
	}
	if q.ThingModelVersionsPerProduct < 10 || q.ThingModelVersionsPerProduct > 10000 {
		errs = append(errs, errors.New("quota.thing_model_versions_per_product 须在 10～10000 之间"))
	}
	if q.ScriptVersionsPerProduct < 10 || q.ScriptVersionsPerProduct > 10000 {
		errs = append(errs, errors.New("quota.script_versions_per_product 须在 10～10000 之间"))
	}
	for name, l := range map[string]ratelimit.Limit{
		"ratelimit.script_draft": c.RateLimit.ScriptDraft, "ratelimit.script_publish": c.RateLimit.ScriptPublish,
		"ratelimit.tsl_compute": c.RateLimit.TSLCompute, "ratelimit.tsl_publish": c.RateLimit.TSLPublish,
	} {
		if err := l.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", name, err))
		}
	}
	if c.Broadcast.MaxVersionJump < 1 {
		errs = append(errs, errors.New("broadcast.max_version_jump 须 ≥ 1"))
	}
	return errors.Join(errs...)
}

// SecretPolicy 返回预发布和生产环境的密钥检查策略：开发用密钥按指纹拦截（L-16）。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: DevSecretFingerprints}
}

// DevSecretFingerprints 是 deploy/compose/.env.example 中 product 用到的固定开发值的 SHA-256（对注入后的最终配置值计算，
// 即 secret 文件去掉末尾换行后的内容），预发布和生产环境的配置密钥命中即拒绝。修改或新增这些开发值时同步登记，
// 由 conf_test 与 .env.example 逐项比对。make env 随机生成的材料由 app.dev_secret_sha256 追加。
var DevSecretFingerprints = []string{
	"b4749ad69caa0bf7b4c3e25144340eff8cfe3fa90b9b5ead3a8d9e6e208d7169", // IOT_PG_APP_PASSWORD（db.password）
	"70cfd531597dffc57d227c8fc43b87e69fe205bc28e812c09e89ca17fb82a4bb", // IOT_PG_MIGRATOR_PASSWORD（migrate.password）
	"72560519724cf0385a2f0fcf1c494b6c50c5035f331423b6dfe3181aae0c7cec", // IOT_NATS_PRODUCT_PASSWORD（nats.password）
	"5b3bb5b44ddfaea9a7c374d994c8deaf273e8910b1f4bb11cd038b334666368b", // IOT_PRODUCT_KEK（kms.local.keys）
	"7b3ef694de79c8fcf590a07411814996c485bd629a9599549df66d2063ec57b2", // IOT_PRODUCT_PAGINATION_KEY（pagination.key）
}

// LoadConfig 按「默认值 → YAML（可选）→ IOT_PRODUCT_ 环境变量 → *_FILE」加载配置并校验。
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
		return fmt.Errorf("product: 加载配置: %w", err)
	}
	return nil
}
