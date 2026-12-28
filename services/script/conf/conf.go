// Package conf 定义脚本运行服务的配置、缺省值和启动检查。
package conf

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/scriptclient"
)

const (
	// Name 与签发出的服务身份一致。
	Name = "script"
	// EnvPrefix 是环境变量前缀。
	EnvPrefix = "IOT_SCRIPT_"
)

// Config 是一个副本的配置。调用方根据租户选择池，本服务在池内按租户隔离执行。
type Config struct {
	App  app.Config         `koanf:"app"`
	GRPC grpcx.ServerConfig `koanf:"grpc"`
	Pool struct {
		Name string `koanf:"name"`
	} `koanf:"pool"`
	Product        grpcx.ClientConfig `koanf:"product"`
	Rule           grpcx.ClientConfig `koanf:"rule"`
	PrincipalToken struct {
		authn.PrincipalTokenConfig `koanf:",squash"`
		Keys                       map[string]authn.VerifierKeyConfig `koanf:"keys"`
	} `koanf:"principal_token"`
	ServiceToken struct {
		Active string                `koanf:"active"`
		Keys   map[string]ServiceKey `koanf:"keys"`
	} `koanf:"service_token"`
	Internal struct {
		Callers map[string][]string `koanf:"callers"`
	} `koanf:"internal"`
	Exec struct {
		Slots             int `koanf:"slots"`
		MaxPendingBatches int `koanf:"max_pending_batches"`
		MaxPendingBytes   int `koanf:"max_pending_bytes"`
	} `koanf:"exec"`
	Worker struct {
		MemoryLimitBytes uint64 `koanf:"memory_limit_bytes"`
	} `koanf:"worker"`
	Tenant struct {
		MaxConcurrency  int `koanf:"max_concurrency"`
		MaxQueued       int `koanf:"max_queued"`
		MaxPendingBytes int `koanf:"max_pending_bytes"`
	} `koanf:"tenant"`
	Breaker struct {
		ResourceConsecutive int           `koanf:"resource_consecutive"`
		ResourceRatio       float64       `koanf:"resource_ratio"`
		ResourceMinSamples  int           `koanf:"resource_min_samples"`
		FailureConsecutive  int           `koanf:"failure_consecutive"`
		Window              time.Duration `koanf:"window"`
		OpenTimeout         time.Duration `koanf:"open_timeout"`
	} `koanf:"breaker"`
	Cache struct {
		MaxEntries int `koanf:"max_entries"`
		MaxBytes   int `koanf:"max_bytes"`
	} `koanf:"cache"`
}

// ServiceKey 是仅供本服务签发服务令牌的一把私钥。
type ServiceKey struct {
	PrivateKey string `koanf:"private_key" secret:"optional"`
}

func permissions() map[string][]string {
	return map[string][]string{
		"processor": {"script:rawData:decode", "script:rawData:encode", "script:payload:transform"},
		"command":   {"script:rawData:encode"},
		"product":   {"script:draftScript:run"},
	}
}

// DefaultConfig 返回缺省值，池名、公钥与私钥必须在部署时提供。
func DefaultConfig() Config {
	c := Config{
		App:     app.DefaultConfig(Name),
		GRPC:    grpcx.DefaultServerConfig(),
		Product: grpcx.DefaultClientConfig("dns:///product:9000"),
		Rule:    grpcx.DefaultClientConfig("dns:///rule-eval:9000"),
	}
	c.GRPC.MaxSendMsgSize = 17 << 20
	c.Product.Timeout = time.Second
	c.Rule.Timeout, c.Rule.MaxAttempts = time.Second, 1
	c.PrincipalToken.PrincipalTokenConfig = authn.DefaultPrincipalTokenConfig()
	c.ServiceToken.Active = "scriptdev1"
	c.Internal.Callers = permissions()
	c.Exec.Slots, c.Exec.MaxPendingBatches, c.Exec.MaxPendingBytes = 4, 256, 128<<20
	c.Worker.MemoryLimitBytes = 256 << 20
	c.Tenant.MaxConcurrency, c.Tenant.MaxQueued, c.Tenant.MaxPendingBytes = 2, 32, 48<<20
	c.Breaker.ResourceConsecutive, c.Breaker.ResourceRatio, c.Breaker.ResourceMinSamples = 5, 0.5, 20
	c.Breaker.FailureConsecutive, c.Breaker.Window, c.Breaker.OpenTimeout = 100, time.Minute, 30*time.Second
	c.Cache.MaxEntries, c.Cache.MaxBytes = 4096, 64<<20
	return c
}

// IsProd 标记生产环境。
func (c Config) IsProd() bool { return c.App.IsProd() }

// StrictSecrets 在预发布和生产环境拦截开发环境生成的凭据。
func (c Config) StrictSecrets() bool { return c.App.StrictSecrets() }

// SigningKeys 解析服务私钥集，校验活动密钥存在且可用于签名。
func (c Config) SigningKeys() (*authn.KeySet, error) {
	keys := authn.KeySetConfig{Active: c.ServiceToken.Active}
	if c.ServiceToken.Keys[keys.Active].PrivateKey == "" {
		return nil, errors.New("service_token.active 必须指向已配置的签名私钥")
	}
	pattern := regexp.MustCompile("^[a-z0-9]{1,32}$")
	for kid, k := range c.ServiceToken.Keys {
		if !pattern.MatchString(kid) {
			return nil, errors.New("service_token.keys 的 kid 须为 1～32 个小写字母或数字")
		}
		keys.Keys = append(keys.Keys, authn.KeyConfig{ID: kid, PrivateKey: k.PrivateKey})
	}
	return authn.NewKeySetFromConfig(keys)
}

// IsRulePool 表示只接收规则转换、只允许回源 rule 的独立进程。
func (c Config) IsRulePool() bool { return scriptclient.IsRulePool(c.Pool.Name) }

func (c Config) validateIdentity() error {
	pt := c.PrincipalToken
	allowed := permissions()
	if c.IsRulePool() {
		allowed = map[string][]string{"rule": {"script:ruleScript:batchTransform", "script:ruleScript:runDraft"}}
		if c.ServiceToken.Active == "scriptdev1" {
			return errors.New("规则池必须配置独立服务签名密钥")
		}
	}
	if err := c.validateCallers(allowed); err != nil {
		return err
	}
	if pt.Issuer == "" || pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 ||
		pt.Audience != authn.DefaultPrincipalTokenConfig().Audience {
		return errors.New("principal_token 的 issuer、ttl、leeway 或 audience 不符合内部令牌策略")
	}
	if _, _, err := authn.NewVerifierKeys(pt.Keys); err != nil {
		return fmt.Errorf("principal_token.keys: %w", err)
	}
	if _, err := c.SigningKeys(); err != nil {
		return fmt.Errorf("service_token: %w", err)
	}
	return nil
}

func (c Config) validateCallers(allowed map[string][]string) error {
	for _, k := range c.PrincipalToken.Keys {
		if allowed[k.Service] == nil || !slices.Equal(k.PrincipalTypes, []string{"service"}) {
			return errors.New("principal_token.keys 仅允许本池登记的服务身份")
		}
	}
	for svc, perms := range c.Internal.Callers {
		if allowed[svc] == nil {
			return fmt.Errorf("internal.callers 含未登记的调用方 %q", svc)
		}
		for _, perm := range perms {
			if !slices.Contains(allowed[svc], perm) {
				return fmt.Errorf("internal.callers.%s 含未授权的权限码 %q", svc, perm)
			}
		}
	}
	return nil
}

func inRange[T cmp.Ordered](x, low, high T) bool { return x >= low && x <= high }

func (c Config) validateLimits() error {
	ex, tenant := c.Exec, c.Tenant
	switch {
	case !inRange(ex.Slots, 2, 32), !inRange(ex.MaxPendingBatches, 1, 4096), ex.MaxPendingBytes < 16<<20:
		return errors.New("exec 配置超出副本准入范围")
	case c.IsRulePool() && (ex.Slots > 4 || ex.MaxPendingBatches > 256 || ex.MaxPendingBytes > 128<<20):
		return errors.New("规则池副本不得超过 4 槽、256 批或 128 MiB")
	case c.IsRulePool() && (tenant.MaxConcurrency > 2 || tenant.MaxQueued > 32 || tenant.MaxPendingBytes > 48<<20):
		return errors.New("规则池租户不得超过 2 槽、32 批等待或 48 MiB")
	case !inRange(c.Worker.MemoryLimitBytes, 256<<20, 1<<30):
		return errors.New("worker.memory_limit_bytes 必须在 256 MiB～1 GiB 之间")
	case !inRange(tenant.MaxConcurrency, 1, ex.Slots-1), !inRange(tenant.MaxQueued, 0, 1024),
		tenant.MaxPendingBytes < 4<<20, tenant.MaxPendingBytes >= ex.MaxPendingBytes-tenant.MaxPendingBytes:
		return errors.New("tenant 配置超限，名额须少于槽位且字节数须小于副本上限的一半")
	case !inRange(c.Cache.MaxEntries, 1, 100000), c.Cache.MaxBytes < 1<<20:
		return errors.New("cache.max_entries 或 cache.max_bytes 超出允许范围")
	}
	return nil
}

func (c Config) validateBreaker() error {
	b := c.Breaker
	if !inRange(b.ResourceConsecutive, 1, 100) || !(b.ResourceRatio > 0 && b.ResourceRatio <= 1) ||
		!inRange(b.ResourceMinSamples, 1, 1000) || !inRange(b.FailureConsecutive, 10, 10000) {
		return errors.New("breaker 计数或占比阈值超出允许范围")
	}
	if !inRange(b.Window, 10*time.Second, 10*time.Minute) || !inRange(b.OpenTimeout, 5*time.Second, 10*time.Minute) {
		return errors.New("breaker.window 或 breaker.open_timeout 超出允许范围")
	}
	return nil
}

// Validate 校验运行参数与内部调用权限，拒绝调整超出发布契约的收发上限。
func (c Config) Validate() error {
	errs := []error{c.App.Validate(), c.validateIdentity(), c.validateLimits(), c.validateBreaker()}
	if c.GRPC.Addr == "" || c.GRPC.MaxRecvMsgSize != 4<<20 || c.GRPC.MaxSendMsgSize != 17<<20 {
		errs = append(errs, errors.New("grpc 必须设置监听地址、4 MiB 接收上限与 17 MiB 发送上限"))
	}
	if !regexp.MustCompile("^[a-z0-9][a-z0-9-]{0,31}$").MatchString(c.Pool.Name) {
		errs = append(errs, errors.New("pool.name 不能为空且必须符合池命名规范"))
	}
	if c.IsRulePool() {
		if c.Rule.Target == "" || c.Rule.Timeout <= 0 || c.Rule.Timeout > time.Second || c.Rule.MaxAttempts != 1 {
			errs = append(errs, errors.New("规则池需配置 rule.target、至多 1 秒的超时和单次尝试"))
		}
	} else if c.Product.Target == "" || c.Product.Timeout <= 0 || c.Product.Timeout > time.Second {
		errs = append(errs, errors.New("product.target 不能为空，timeout 须在 (0,1s] 内"))
	}
	return errors.Join(errs...)
}

// LoadConfig 加载可选 YAML、环境变量与 *_FILE 密钥，并执行启动校验。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	cfg := DefaultConfig()
	// mapstructure 默认合并映射。部署文件必须独立声明调用者，禁止把产品默认白名单并入规则池。
	cfg.Internal.Callers = nil
	all := append([]conf.Option{conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix)}, opts...)
	if err := conf.Load(&cfg, all...); err != nil {
		return Config{}, fmt.Errorf("script: 加载配置: %w", err)
	}
	return cfg, nil
}
