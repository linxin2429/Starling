// Package conf 是 apigw 的配置结构（设计文档第 10 节）：默认值、校验与加载。环境变量前缀 IOT_APIGW_，层级用 __；
// 密钥一律经 *_FILE 从 secret 文件注入（CFG-30），预发布和生产环境由 pkg/conf 检查弱口令、占位符与开发密钥指纹。
package conf

import (
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
)

// Name 是服务名。
const Name = "apigw"

// EnvPrefix 是环境变量前缀。
const EnvPrefix = "IOT_APIGW_"

// 字节单位。
const (
	KiB = 1 << 10
	MiB = 1 << 20
	GiB = 1 << 30
)

// Config 是 apigw 的完整配置（含 T2～T5 使用的键）。
type Config struct {
	// App 为进程级配置（日志、追踪、管理端口、优雅退出），默认 name=apigw、管理端口 :9090。
	App app.Config `koanf:"app"`
	// HTTP 为北向 HTTP 服务端配置，默认 :8080、write_timeout 60s（须大于全部后端的截止时间）。
	HTTP httpx.ServerConfig `koanf:"http"`
	// Gateway 为网关行为：截止时间、请求体上限、可信代理与 CORS。
	Gateway GatewayConfig `koanf:"gateway"`
	// Backends 为后端名 → gRPC 客户端配置；键集合须与后端登记表一致，max_attempts 只能为 1（北向不重试）。
	// 经 Backend 读取（补齐默认值）。
	Backends map[string]BackendConfig `koanf:"backends"`
	// IAMInternal 为调用 iam 内部接口（ResolveAccessKey、ListTenantStates）的独立连接；timeout 同时是 AK 回源的总预算。
	IAMInternal grpcx.ClientConfig `koanf:"iam_internal"`
	// JWKS 为 iam 用户令牌公钥集的拉取配置（url 必填）。
	JWKS authn.RemoteJWKSConfig `koanf:"jwks"`
	// JWKSMaxAge 为北向 /.well-known/jwks.json 的 Cache-Control max-age，默认 5m。
	JWKSMaxAge time.Duration `koanf:"jwks_max_age"`
	// UserToken 为用户访问令牌校验参数；ttl 是可接受的最长寿命（exp − iat），须不小于 iam 的 user_token.ttl。
	UserToken authn.UserTokenConfig `koanf:"user_token"`
	// PrincipalToken 为内部主体令牌的签发配置（受众按后端固定为 iot-internal-iam 或 iot-internal）。
	PrincipalToken PrincipalTokenConfig `koanf:"principal_token"`
	// AKSK 为 AK/SK 签名参数（T3）。
	AKSK AKSKConfig `koanf:"aksk"`
	// Cache 为 Valkey（ACL 用户 apigw），生产必须配置口令。
	Cache cache.Config `koanf:"cache"`
	// NATS 为消息总线连接（用户 apigw）。
	NATS mq.Config `koanf:"nats"`
	// StateStore 为 Valkey 状态表的持久性参数（T2，ADR-0031 约定 7）。
	StateStore StateStoreConfig `koanf:"state_store"`
	// Revocation 为会话吊销表参数（T2）。
	Revocation RevocationConfig `koanf:"revocation"`
	// TenantState 为租户状态表参数（T2）。
	TenantState TenantStateConfig `koanf:"tenant_state"`
	// AccessKeyCache 为 AK 进程内缓存参数（T3）。
	AccessKeyCache AccessKeyCacheConfig `koanf:"access_key_cache"`
	// RateLimit 为分层限流参数（T3、T4）。
	RateLimit RateLimitConfig `koanf:"ratelimit"`
	// Idempotency 为幂等参数（T4）。
	Idempotency IdempotencyConfig `koanf:"idempotency"`
	// Features 为功能开关。
	Features FeaturesConfig `koanf:"features"`
}

// GatewayConfig 是网关行为配置。
type GatewayConfig struct {
	// RequestTimeout 为北向请求的截止时间（经 gRPC 全链路传递），默认 5s，1s～30s（API-70 同步上限）。
	RequestTimeout time.Duration `koanf:"request_timeout"`
	// MaxBodyBytes 为请求体上限，默认 4 MiB，1 KiB～32 MiB；同时是 AK/SK 读取请求体的上限。
	MaxBodyBytes int64 `koanf:"max_body_bytes"`
	// TrustedProxies 为可信代理的 CIDR（Ingress / 负载均衡），默认空（本地直连）；生产不得含前缀长度 0。
	TrustedProxies []string `koanf:"trusted_proxies"`
	// CORS 为跨域配置；生产不得含 *，allow_credentials 必须为 false（凭据在 Authorization 头，不用 Cookie）。
	CORS httpx.CORSConfig `koanf:"cors"`
}

// SigningKeyConfig 是一把内部主体令牌签名密钥（map 的键为 kid）。
type SigningKeyConfig struct {
	// PrivateKey 为 PKCS#8 PEM 私钥（经 *_FILE 注入）；只为轮换过渡保留的旧密钥可只配置 PublicKey。
	PrivateKey string `koanf:"private_key" secret:"optional"`
	// PublicKey 为 PKIX PEM 公钥。
	PublicKey string `koanf:"public_key" secret:"optional"`
}

// PrincipalTokenConfig 是内部主体令牌的签发配置（ADR-0027）。
type PrincipalTokenConfig struct {
	// Issuer 为签发方（iss），默认 starling。
	Issuer string `koanf:"issuer"`
	// TTL 为有效期，默认 60s，不得超过 60s。
	TTL time.Duration `koanf:"ttl"`
	// Leeway 为校验方允许的时钟偏差，默认 5s。
	Leeway time.Duration `koanf:"leeway"`
	// Active 为当前签名密钥的 kid（小写字母数字），必须配置私钥；默认 apigwdev1（本地）。
	Active string `koanf:"active"`
	// Keys 为 kid → 密钥；map 形式便于 *_FILE 注入（环境变量键整体小写，kid 须为小写字母数字）。
	Keys map[string]SigningKeyConfig `koanf:"keys"`
}

// AKSKConfig 是 AK/SK 签名参数。
type AKSKConfig struct {
	// Window 为签名时间戳允许的偏差，默认 5m，1m～15m（SEC-42）；nonce 保留 2 × Window。
	Window time.Duration `koanf:"window"`
}

// StateStoreConfig 是 Valkey 状态表的持久性参数（ADR-0031 约定 7）。
type StateStoreConfig struct {
	// DurableReplicas 为 WAITAOF 要求的副本落盘数，默认 0（本地单节点），0～5；生产必须 ≥ 1。
	DurableReplicas int `koanf:"durable_replicas"`
	// WAITAOFTimeout 为 WAITAOF 的等待上限，默认 1500ms，1100ms～5s（大于 everysec 的 1 秒刷盘周期）。
	WAITAOFTimeout time.Duration `koanf:"waitaof_timeout"`
}

// ConsumerConfig 是 durable 消费者参数（mq.ConsumerSpec 的可配置子集，设计第 9 节）。
type ConsumerConfig struct {
	// AckWait 为确认等待时长。
	AckWait time.Duration `koanf:"ack_wait"`
	// HandleTimeout 为单条消息的处理超时，不得超过 AckWait 的 80%。
	HandleTimeout time.Duration `koanf:"handle_timeout"`
	// MaxDeliver 为最大投递次数，之后进入 DLQ。
	MaxDeliver int `koanf:"max_deliver"`
	// RetryBase 为普通错误重投退避的起点。
	RetryBase time.Duration `koanf:"retry_base"`
	// RetryMax 为重投退避的上限（MQ-49：不超过 5 分钟）。
	RetryMax time.Duration `koanf:"retry_max"`
	// BatchSize 为每次拉取的消息数。
	BatchSize int `koanf:"batch_size"`
	// Concurrency 为每个副本的并发处理数。
	Concurrency int `koanf:"concurrency"`
	// MaxAckPending 为在途消息上限（≥ 副本数 × 并发 × 批量）。
	MaxAckPending int `koanf:"max_ack_pending"`
}

// MinRetryWindow 返回从首次投递到第 MaxDeliver 次投递之间可保证的最短累计退避：mq.Backoff 的实际延迟取名义延迟
// min(RetryBase·2^(n−1), RetryMax) 的 50%～100%，这里按下限 50% 求和。
func (c ConsumerConfig) MinRetryWindow() time.Duration {
	var total time.Duration
	d := c.RetryBase
	for n := 1; n < c.MaxDeliver; n++ {
		total += min(d, c.RetryMax) / 2
		if d < c.RetryMax {
			d *= 2
		}
	}
	return total
}

// RevocationConfig 是会话吊销表参数。
type RevocationConfig struct {
	// EntryTTL 为吊销条目与 uv 下限的保留时长与纪元恢复窗口，默认 20m；须 ≥ user_token.ttl + user_token.leeway。
	EntryTTL time.Duration `koanf:"entry_ttl"`
	// EpochSkew 为纪元判定的时钟余量，默认 2s，0～30s。
	EpochSkew time.Duration `koanf:"epoch_skew"`
	// Consumer 为 apigw-dom-token 消费者参数（默认退避 1s～5s、MaxDeliver 500，按抖动下限累计重投仍覆盖 entry_ttl）。
	Consumer ConsumerConfig `koanf:"consumer"`
}

// TenantStateConfig 是租户状态表参数。
type TenantStateConfig struct {
	// Consumer 为 apigw-dom-tenant 消费者参数（默认退避 1s～30s、MaxDeliver 240，累计重投约 1～2 小时）。
	Consumer ConsumerConfig `koanf:"consumer"`
	// PageSize 为 ListTenantStates 的页大小，默认 1000，1～1000。
	PageSize int `koanf:"page_size"`
	// RebuildMinInterval 为每副本两次全量重建的最小间隔，默认 5s。
	RebuildMinInterval time.Duration `koanf:"rebuild_min_interval"`
	// UnknownWait 为未知租户回源的同步等待上限，默认 1s，100ms～2s（运行时另取不超过请求剩余截止时间的 20%）。
	UnknownWait time.Duration `koanf:"unknown_wait"`
	// ResyncInterval 为周期对账间隔，默认 10m，1m～1h。
	ResyncInterval time.Duration `koanf:"resync_interval"`
	// MaxVersionJump 为租户事件的版本跳变上限，默认 1000，≥ 1。
	MaxVersionJump int64 `koanf:"max_version_jump"`
}

// AccessKeyCacheConfig 是 AK 进程内缓存参数。
type AccessKeyCacheConfig struct {
	// MaxEntries 为缓存条目上限（LRU），默认 10000。
	MaxEntries int `koanf:"max_entries"`
	// TTL 为条目有效期上限（另不越过 expire_time），默认 60s，1s～60s（iam 契约上限）。
	TTL time.Duration `koanf:"ttl"`
}

// RateLimitConfig 是分层限流参数（设计第 8.6 节）。
type RateLimitConfig struct {
	// IP 为全部北向请求按客户端 IP 的限额（认证前），默认 200 / 秒、突发 400。
	IP ratelimit.Limit `koanf:"ip"`
	// AnonymousIP 为登录类匿名路由按 IP 的限额，默认 60 / 分钟、突发 20。
	AnonymousIP ratelimit.Limit `koanf:"anonymous_ip"`
	// AnonymousRefreshIP 为刷新类匿名路由按 IP 的限额，默认 1200 / 分钟、突发 300。
	AnonymousRefreshIP ratelimit.Limit `koanf:"anonymous_refresh_ip"`
	// AccessKeyResolveIP 为 AK 回源按 IP 的限额，默认 10 / 秒、突发 20。
	AccessKeyResolveIP ratelimit.Limit `koanf:"access_key_resolve_ip"`
	// AccessKeyResolveGlobal 为每副本 AK 回源的全局限额，默认 60 / 秒。
	AccessKeyResolveGlobal ratelimit.Limit `koanf:"access_key_resolve_global"`
	// Tenant 为每租户限额（代租户按目标租户），默认 1000 / 秒、突发 2000。
	Tenant ratelimit.Limit `koanf:"tenant"`
	// User 为每用户限额，默认 50 / 秒、突发 100。
	User ratelimit.Limit `koanf:"user"`
	// AppDefault 为应用未设置 rate_limit 时的限额，默认 50 / 秒、突发 100。
	AppDefault ratelimit.Limit `koanf:"app_default"`
	// ValkeyTimeout 为单次 Valkey 限流调用的超时，默认 100ms，超时降级进程内。
	ValkeyTimeout time.Duration `koanf:"valkey_timeout"`
	// DegradedDivisor 为降级到进程内时的限额除数，默认 5。
	DegradedDivisor int `koanf:"degraded_divisor"`
	// LocalCapacity 为进程内限流的键容量，默认 100000。
	LocalCapacity int `koanf:"local_capacity"`
}

// IdempotencyConfig 是幂等参数（设计第 5.5、8.6 节）。
type IdempotencyConfig struct {
	// TTL 为已完成与结果未知记录的保留时长，默认 24h，1h～72h。
	TTL time.Duration `koanf:"ttl"`
	// MaxResponseBytes 为可保存的响应体上限，默认 64 KiB，1 KiB～256 KiB。
	MaxResponseBytes int `koanf:"max_response_bytes"`
	// TenantBudget 为每租户在一个 TTL 内的记录字节预算，默认 16 MiB，1 MiB～256 MiB。
	TenantBudget int64 `koanf:"tenant_budget"`
	// GlobalBudget 为全局记录字节预算，默认 128 MiB，16 MiB～2 GiB，且不小于 tenant_budget。
	GlobalBudget int64 `koanf:"global_budget"`
}

// FeaturesConfig 是功能开关。
type FeaturesConfig struct {
	// APIDocs 为 true 时提供 /docs/openapi.json 与 Swagger UI（T5），默认 false。
	APIDocs bool `koanf:"api_docs"`
}

// BackendConfig 是一个后端的 gRPC 客户端配置与北向请求截止时间。
type BackendConfig struct {
	grpcx.ClientConfig `koanf:",squash"`
	// RequestTimeout 为北向截止时间，1s～35s。省略时 command 取 33s，其余后端取 gateway.request_timeout。
	RequestTimeout time.Duration `koanf:"request_timeout"`
}

// command 最长等待设备应答 30 秒，另留 3 秒用于认证、转码与下发。
const commandRequestTimeout = 33 * time.Second

func defaultBackend(target string) BackendConfig {
	b := grpcx.DefaultClientConfig(target)
	b.MaxAttempts = 1
	return BackendConfig{ClientConfig: b}
}

// DefaultConfig 返回默认配置。
func DefaultConfig() Config {
	iamInternal := grpcx.DefaultClientConfig("dns:///iam:9000")
	iamInternal.Timeout = time.Second
	c := Config{
		App:  app.DefaultConfig(Name),
		HTTP: httpx.DefaultServerConfig(),
		Gateway: GatewayConfig{
			RequestTimeout: 5 * time.Second, MaxBodyBytes: 4 * MiB,
			CORS: httpx.CORSConfig{
				AllowedHeaders: []string{
					"Authorization", "Content-Type", "Accept-Language", "Idempotency-Key", "If-Match", "X-Request-Id",
					"X-Tenant-Id", authn.HeaderAccessKey, authn.HeaderTimestamp, authn.HeaderNonce,
					authn.HeaderSignature, authn.HeaderSignatureVersion, "traceparent", "tracestate",
				},
				ExposedHeaders: []string{httpx.HeaderRequestID, "Retry-After", "Idempotent-Replayed"},
			},
		},
		Backends: map[string]BackendConfig{
			"iam":       defaultBackend("dns:///iam:9000"),
			"product":   defaultBackend("dns:///product:9000"),
			"device":    defaultBackend("dns:///device:9000"),
			"pki":       defaultBackend("dns:///pki:9000"),
			"connector": defaultBackend("dns:///connector:9000"),
			"processor": defaultBackend("dns:///processor:9000"),
			"data":      defaultBackend("dns:///data-api:9000"),
			"command":   defaultBackend("dns:///command:9000"),
			"rule":      defaultBackend("dns:///rule-eval:9000"),
			"alarm":     defaultBackend("dns:///alarm:9000"),
			"notify":    defaultBackend("dns:///notify-api:9000"),
		},
		IAMInternal: iamInternal,
		JWKS:        authn.DefaultRemoteJWKSConfig(""),
		JWKSMaxAge:  5 * time.Minute,
		UserToken:   authn.DefaultUserTokenConfig(),
		PrincipalToken: PrincipalTokenConfig{
			Issuer: "starling", TTL: time.Minute, Leeway: 5 * time.Second, Active: "apigwdev1",
		},
		AKSK:       AKSKConfig{Window: 5 * time.Minute},
		Cache:      cache.DefaultConfig(Name),
		NATS:       mq.DefaultConfig(),
		StateStore: StateStoreConfig{WAITAOFTimeout: 1500 * time.Millisecond},
		Revocation: RevocationConfig{
			EntryTTL: 20 * time.Minute, EpochSkew: 2 * time.Second,
			Consumer: ConsumerConfig{
				AckWait: 30 * time.Second, HandleTimeout: 10 * time.Second, MaxDeliver: 500,
				RetryBase: time.Second, RetryMax: 5 * time.Second, BatchSize: 64, Concurrency: 2, MaxAckPending: 512,
			},
		},
		TenantState: TenantStateConfig{
			Consumer: ConsumerConfig{
				AckWait: 30 * time.Second, HandleTimeout: 10 * time.Second, MaxDeliver: 240,
				RetryBase: time.Second, RetryMax: 30 * time.Second, BatchSize: 64, Concurrency: 1, MaxAckPending: 256,
			},
			PageSize: 1000, RebuildMinInterval: 5 * time.Second, UnknownWait: time.Second,
			ResyncInterval: 10 * time.Minute, MaxVersionJump: 1000,
		},
		AccessKeyCache: AccessKeyCacheConfig{MaxEntries: 10000, TTL: time.Minute},
		RateLimit: RateLimitConfig{
			IP:                     burst(ratelimit.PerSecond(200), 400),
			AnonymousIP:            burst(ratelimit.PerMinute(60), 20),
			AnonymousRefreshIP:     burst(ratelimit.PerMinute(1200), 300),
			AccessKeyResolveIP:     burst(ratelimit.PerSecond(10), 20),
			AccessKeyResolveGlobal: ratelimit.PerSecond(60),
			Tenant:                 burst(ratelimit.PerSecond(1000), 2000),
			User:                   burst(ratelimit.PerSecond(50), 100),
			AppDefault:             burst(ratelimit.PerSecond(50), 100),
			ValkeyTimeout:          100 * time.Millisecond, DegradedDivisor: 5, LocalCapacity: 100000,
		},
		Idempotency: IdempotencyConfig{
			TTL: 24 * time.Hour, MaxResponseBytes: 64 * KiB, TenantBudget: 16 * MiB, GlobalBudget: 128 * MiB,
		},
	}
	c.HTTP.ShutdownTimeout = 36 * time.Second
	c.App.Shutdown.Timeout = 40 * time.Second
	// 状态表的每次 Valkey 调用由 data 层 200ms 的 context 截断（D4）；读写超时取相同值，已建立的连接不响应时同样快速失败。
	c.Cache.ReadTimeout = 200 * time.Millisecond
	c.Cache.WriteTimeout = 200 * time.Millisecond
	c.Cache.Username = Name
	c.NATS.Name = Name
	c.NATS.User = Name
	return c
}

func burst(l ratelimit.Limit, b int) ratelimit.Limit {
	l.Burst = b
	return l
}

// Backend 返回后端 name 的客户端配置：max_attempts 固定为 1（北向请求不重试），未配置的 timeout 与 keepalive_time
// 取 grpcx 默认值。配置文件或环境变量只给出 backends.<名>.target 时，整个条目会替换默认值（map 按条目解码），
// 因此在使用时补齐，而不依赖 DefaultConfig 中的条目。
func (c Config) Backend(name string) (BackendConfig, bool) {
	b, ok := c.Backends[name]
	if !ok {
		return BackendConfig{}, false
	}
	if b.RequestTimeout == 0 {
		b.RequestTimeout = c.Gateway.RequestTimeout
		if name == "command" {
			b.RequestTimeout = commandRequestTimeout
		}
	}
	d := grpcx.DefaultClientConfig(b.Target)
	if b.Timeout == 0 {
		b.Timeout = d.Timeout
	}
	if b.KeepaliveTime == 0 {
		b.KeepaliveTime = d.KeepaliveTime
	}
	b.MaxAttempts = 1
	return b, true
}

// MaxRequestTimeout 返回补齐默认值后全部后端的最长北向请求截止时间。
func (c Config) MaxRequestTimeout() time.Duration {
	var longest time.Duration
	for name := range c.Backends {
		b, _ := c.Backend(name)
		longest = max(longest, b.RequestTimeout)
	}
	return longest
}

// IsProd 实现 conf.Environment：生产环境下 conf.Load 检查密钥强度（SEC-05）。
func (c Config) IsProd() bool { return c.App.IsProd() }

// Validate 实现 conf.Validator。后端登记表与 backends 键集合的一致性在装配时校验（server.backends）。
func (c Config) Validate() error {
	prod := c.IsProd()
	return errors.Join(
		c.App.Validate(), c.Cache.Validate(), c.NATS.Validate(), c.validateHTTP(), c.validateGateway(prod),
		c.validateUpstreams(), c.validateTokens(), c.validateState(prod), c.validateConsumers(), c.validateLimits(),
		c.validateIdempotency(),
	)
}

func inRange[T int | int64 | time.Duration](v, lo, hi T) bool { return v >= lo && v <= hi }

func (c Config) validateHTTP() error {
	var errs []error
	if c.HTTP.Addr == "" {
		errs = append(errs, errors.New("http.addr 不能为空"))
	}
	longest := c.MaxRequestTimeout()
	if c.HTTP.WriteTimeout <= longest {
		errs = append(errs, fmt.Errorf("http.write_timeout（%s）须大于最大后端截止时间（%s）", c.HTTP.WriteTimeout, longest))
	}
	if c.HTTP.ShutdownTimeout <= longest || c.HTTP.ShutdownTimeout >= c.App.Shutdown.Timeout {
		errs = append(errs, fmt.Errorf("最大后端截止时间（%s）须小于 http.shutdown_timeout（%s），且后者须小于 app.shutdown.timeout（%s）",
			longest, c.HTTP.ShutdownTimeout, c.App.Shutdown.Timeout))
	}
	return errors.Join(errs...)
}

func (c Config) validateGateway(prod bool) error {
	g := c.Gateway
	var errs []error
	if !inRange(g.RequestTimeout, time.Second, 30*time.Second) {
		errs = append(errs, errors.New("gateway.request_timeout 须在 1s～30s 之间（API-70）"))
	}
	if !inRange(g.MaxBodyBytes, KiB, 32*MiB) {
		errs = append(errs, errors.New("gateway.max_body_bytes 须在 1 KiB～32 MiB 之间"))
	}
	for _, cidr := range g.TrustedProxies {
		p, err := netip.ParsePrefix(strings.TrimSpace(cidr))
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("gateway.trusted_proxies 含非法 CIDR %q", cidr))
		case prod && p.Bits() == 0:
			errs = append(errs, fmt.Errorf("生产环境 gateway.trusted_proxies 不得信任全部地址（%s）", cidr))
		}
	}
	if prod && slices.Contains(g.CORS.AllowedOrigins, "*") {
		errs = append(errs, errors.New("生产环境 gateway.cors.allowed_origins 不得含 *"))
	}
	if g.CORS.AllowCredentials {
		errs = append(errs, errors.New("gateway.cors.allow_credentials 必须为 false（凭据在 Authorization 头，不用 Cookie）"))
	}
	return errors.Join(errs...)
}

// validateUpstreams 校验后端、iam 内部接口与 JWKS 的连接配置。
func (c Config) validateUpstreams() error {
	var errs []error
	if len(c.Backends) == 0 {
		errs = append(errs, errors.New("backends 不能为空"))
	}
	for name, b := range c.Backends {
		effective, _ := c.Backend(name)
		if !inRange(effective.RequestTimeout, time.Second, 35*time.Second) {
			errs = append(errs, fmt.Errorf("backends.%s.request_timeout 须在 1s～35s 之间", name))
		}
		if b.Target == "" || b.MaxAttempts < 0 || b.MaxAttempts > 1 || b.Timeout < 0 || b.KeepaliveTime < 0 {
			errs = append(errs, fmt.Errorf("backends.%s：target 不能为空，max_attempts 只能为 1（北向请求不重试，可省略），"+
				"超时不能为负", name))
		}
	}
	if c.IAMInternal.Target == "" || c.IAMInternal.Timeout <= 0 || c.IAMInternal.MaxAttempts < 1 {
		errs = append(errs, errors.New("iam_internal：target 不能为空，timeout 须为正数，max_attempts ≥ 1"))
	}
	return errors.Join(append(errs, c.validateJWKS())...)
}

// validateJWKS 校验 iam JWKS 的拉取配置与北向缓存时长。
func (c Config) validateJWKS() error {
	var errs []error
	j := c.JWKS
	if j.URL == "" || j.RefreshInterval <= 0 || j.MinRefreshInterval <= 0 || j.MaxStale <= 0 || j.Timeout <= 0 {
		errs = append(errs, errors.New("jwks：url 必填，刷新周期、最小间隔、最长沿用与超时须为正数"))
	}
	if c.JWKSMaxAge <= 0 {
		errs = append(errs, errors.New("jwks_max_age 须为正数"))
	}
	return errors.Join(errs...)
}

// kidPattern 是 kid 的格式：环境变量键整体转小写，kid 须为小写字母数字才能经 *_FILE 注入。
var kidPattern = regexp.MustCompile(`^[a-z0-9]+$`)

// validateTokens 校验用户令牌、内部主体令牌与 AK/SK 参数。
func (c Config) validateTokens() error {
	var errs []error
	u := c.UserToken
	if u.Issuer == "" || u.Audience == "" || u.TTL <= 0 || u.TTL > time.Hour || u.Leeway < 0 {
		errs = append(errs, errors.New("user_token：issuer、audience 不能为空，ttl 须在 (0, 1h] 内，leeway 不能为负"))
	}
	if !inRange(c.AKSK.Window, time.Minute, 15*time.Minute) {
		errs = append(errs, errors.New("aksk.window 须在 1m～15m 之间（SEC-42）"))
	}
	return errors.Join(append(errs, c.validatePrincipalToken())...)
}

// validatePrincipalToken 校验内部主体令牌的签发参数与密钥。
func (c Config) validatePrincipalToken() error {
	var errs []error
	pt := c.PrincipalToken
	if pt.Issuer == "" || pt.TTL <= 0 || pt.TTL > time.Minute || pt.Leeway < 0 {
		errs = append(errs, errors.New("principal_token：issuer 不能为空，ttl 须在 (0, 60s] 内，leeway 不能为负"))
	}
	if k, ok := pt.Keys[pt.Active]; !ok || k.PrivateKey == "" {
		errs = append(errs, errors.New("principal_token.active 必须指向配置了 private_key 的密钥"))
	}
	for kid, k := range pt.Keys {
		if !kidPattern.MatchString(kid) {
			errs = append(errs, fmt.Errorf("principal_token.keys 的 kid %q 须为小写字母数字", kid))
		}
		if k.PrivateKey == "" && k.PublicKey == "" {
			errs = append(errs, fmt.Errorf("principal_token.keys.%s 须配置 private_key 或 public_key", kid))
		}
	}
	return errors.Join(errs...)
}

// validateState 校验状态表、吊销表、租户状态表与 AK 缓存参数。
func (c Config) validateState(prod bool) error {
	return errors.Join(c.validateStateStore(prod), c.validateTenantState())
}

// validateStateStore 校验 Valkey 状态表的持久性、连接池与吊销表参数。
func (c Config) validateStateStore(prod bool) error {
	var errs []error
	s := c.StateStore
	if !inRange(s.DurableReplicas, 0, 5) || (prod && s.DurableReplicas < 1) {
		errs = append(errs, errors.New("state_store.durable_replicas 须在 0～5 之间，生产环境 ≥ 1（ADR-0031 约定 7）"))
	}
	if !inRange(s.WAITAOFTimeout, 1100*time.Millisecond, 5*time.Second) {
		errs = append(errs, errors.New("state_store.waitaof_timeout 须在 1100ms～5s 之间"))
	}
	r := c.Revocation
	if r.EntryTTL < c.UserToken.TTL+c.UserToken.Leeway {
		errs = append(errs, fmt.Errorf("revocation.entry_ttl（%s）须 ≥ user_token.ttl + user_token.leeway（%s）",
			r.EntryTTL, c.UserToken.TTL+c.UserToken.Leeway))
	}
	if !inRange(r.EpochSkew, 0, 30*time.Second) {
		errs = append(errs, errors.New("revocation.epoch_skew 须在 0～30s 之间"))
	}
	// 状态写入客户端（valkey-state-writer）沿用 cache.pool_size（见 server 的 stateWriterConfig）
	consumers := r.Consumer.Concurrency + c.TenantState.Consumer.Concurrency
	if c.Cache.PoolSize != 0 && c.Cache.PoolSize <= consumers {
		errs = append(errs, fmt.Errorf("cache.pool_size（%d）须大于两个消费者的并发之和（%d）：状态写入客户端"+
			"（valkey-state-writer）沿用该连接池大小，等待 WAITAOF 的写入会占用其连接", c.Cache.PoolSize, consumers))
	}
	return errors.Join(errs...)
}

// validateTenantState 校验租户状态表与 AK 缓存参数。
func (c Config) validateTenantState() error {
	var errs []error
	t := c.TenantState
	if !inRange(t.PageSize, 1, 1000) || t.RebuildMinInterval <= 0 {
		errs = append(errs, errors.New("tenant_state.page_size 须在 1～1000 之间，rebuild_min_interval 须为正数"))
	}
	if !inRange(t.UnknownWait, 100*time.Millisecond, 2*time.Second) {
		errs = append(errs, errors.New("tenant_state.unknown_wait 须在 100ms～2s 之间"))
	}
	if !inRange(t.ResyncInterval, time.Minute, time.Hour) || t.MaxVersionJump < 1 {
		errs = append(errs, errors.New("tenant_state.resync_interval 须在 1m～1h 之间，max_version_jump ≥ 1"))
	}
	a := c.AccessKeyCache
	if a.MaxEntries < 1 || !inRange(a.TTL, time.Second, time.Minute) {
		errs = append(errs, errors.New("access_key_cache.max_entries ≥ 1，ttl 须在 1s～60s 之间（iam 契约上限）"))
	}
	return errors.Join(errs...)
}

// validateConsumers 校验两个 durable 消费者参数；apigw-dom-token 的累计重投须覆盖 revocation.entry_ttl（超过即视为过期跳过）。
func (c Config) validateConsumers() error {
	var errs []error
	for name, cc := range map[string]ConsumerConfig{
		"revocation.consumer": c.Revocation.Consumer, "tenant_state.consumer": c.TenantState.Consumer,
	} {
		// handle_timeout 上限与 mq.ConsumerSpec 的校验一致（AckWait − AckWait/5），使超限配置在加载时即失败。
		if cc.AckWait <= 0 || cc.HandleTimeout <= 0 || cc.HandleTimeout > cc.AckWait-cc.AckWait/5 ||
			cc.MaxDeliver < 1 || cc.BatchSize < 1 || cc.Concurrency < 1 ||
			cc.MaxAckPending < cc.BatchSize*cc.Concurrency ||
			cc.RetryBase <= 0 || cc.RetryMax < cc.RetryBase || cc.RetryMax > 5*time.Minute {
			errs = append(errs, fmt.Errorf("%s 参数非法（handle_timeout 不超过 ack_wait 的 80%%，max_ack_pending ≥ "+
				"batch_size × concurrency，retry_base ≤ retry_max ≤ 5m）", name))
		}
	}
	if w := c.Revocation.Consumer.MinRetryWindow(); w < c.Revocation.EntryTTL {
		errs = append(errs, fmt.Errorf("revocation.consumer 的最短累计重投退避（%s，按退避抖动下限计算）须 ≥ "+
			"revocation.entry_ttl（%s）", w, c.Revocation.EntryTTL))
	}
	return errors.Join(errs...)
}

func (c Config) validateLimits() error {
	rl := c.RateLimit
	var errs []error
	for name, l := range map[string]ratelimit.Limit{
		"ip": rl.IP, "anonymous_ip": rl.AnonymousIP, "anonymous_refresh_ip": rl.AnonymousRefreshIP,
		"access_key_resolve_ip": rl.AccessKeyResolveIP, "access_key_resolve_global": rl.AccessKeyResolveGlobal,
		"tenant": rl.Tenant, "user": rl.User, "app_default": rl.AppDefault,
	} {
		if err := l.Validate(); err != nil {
			errs = append(errs, fmt.Errorf("ratelimit.%s: %w", name, err))
		}
	}
	if rl.ValkeyTimeout <= 0 || rl.DegradedDivisor < 1 || rl.LocalCapacity < 1 {
		errs = append(errs, errors.New("ratelimit.valkey_timeout 须为正数，degraded_divisor 与 local_capacity ≥ 1"))
	}
	return errors.Join(errs...)
}

func (c Config) validateIdempotency() error {
	i := c.Idempotency
	var errs []error
	if !inRange(i.TTL, time.Hour, 72*time.Hour) {
		errs = append(errs, errors.New("idempotency.ttl 须在 1h～72h 之间"))
	}
	if !inRange(i.MaxResponseBytes, KiB, 256*KiB) {
		errs = append(errs, errors.New("idempotency.max_response_bytes 须在 1 KiB～256 KiB 之间"))
	}
	if !inRange(i.TenantBudget, MiB, 256*MiB) || !inRange(i.GlobalBudget, 16*MiB, 2*GiB) ||
		i.GlobalBudget < i.TenantBudget {
		errs = append(errs, errors.New("idempotency：tenant_budget 须在 1 MiB～256 MiB 之间，global_budget 须在 "+
			"16 MiB～2 GiB 之间且不小于 tenant_budget"))
	}
	return errors.Join(errs...)
}

// SecretPolicy 返回预发布和生产环境的密钥检查策略：开发用口令按指纹拦截（L-16）。
func SecretPolicy() conf.SecretPolicy {
	return conf.SecretPolicy{DenySHA256: DevSecretFingerprints}
}

// DevSecretFingerprints 是 deploy/compose/.env.example 中 apigw 用到的固定开发值的 SHA-256（对注入后的最终配置值计算，
// 即 secret 文件去掉末尾换行后的内容），预发布和生产环境命中即拒绝。修改或新增这些开发值时同步登记，由 conf_test 与
// .env.example 逐项比对。make env 随机生成的材料由 app.dev_secret_sha256 追加。
var DevSecretFingerprints = []string{
	"ebef68513910b3fbe7ed233343b5181a5fd5d407a104947fc932a059561e6b0b", // IOT_NATS_APIGW_PASSWORD（nats.password）
	"ea76fbe7578e4e813f3ee380a53a4a587171f6257825812055437209b2f47cfb", // IOT_VALKEY_APIGW_PASSWORD（cache.password）
}

// LoadConfig 按「默认值 → YAML（可选）→ IOT_APIGW_ 环境变量 → *_FILE」加载配置并校验。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	cfg := DefaultConfig()
	all := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix), conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(&cfg, all...); err != nil {
		return Config{}, fmt.Errorf("apigw: 加载配置: %w", err)
	}
	return cfg, nil
}
