package cache

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/metrics"
)

// 部署模式。
const (
	ModeStandalone = "standalone"
	ModeCluster    = "cluster"
	ModeSentinel   = "sentinel"
)

// Config 是 Valkey 客户端配置，通常内嵌在服务配置的 cache 键下。
type Config struct {
	// Mode 为部署模式：standalone（默认）| cluster | sentinel。
	Mode string `koanf:"mode"`
	// Addrs 为节点地址（host:port）：单节点填 1 个；Cluster 填若干种子节点；Sentinel 填哨兵地址。
	Addrs []string `koanf:"addrs"`
	// MasterName 为 Sentinel 模式下的主节点名称。
	MasterName string `koanf:"master_name"`
	// Username 为 ACL 用户名（每个服务一个用户，按 key 前缀授权）。
	Username string `koanf:"username"`
	// Password 为 ACL 口令，通过 IOT_<SVC>_CACHE__PASSWORD_FILE 注入；生产环境必填并执行密钥检查。
	Password string `koanf:"password" secret:""`
	// SentinelUsername 为哨兵的 ACL 用户名（Sentinel 模式）。
	SentinelUsername string `koanf:"sentinel_username"`
	// SentinelPassword 为哨兵口令（Sentinel 模式），通过 *_FILE 注入；非空时生产环境执行密钥检查。
	SentinelPassword string `koanf:"sentinel_password" secret:"optional"`
	// DB 为逻辑库编号，Cluster 模式只能为 0，默认 0。
	DB int `koanf:"db"`
	// ClientName 为 CLIENT SETNAME 名称，便于在 CLIENT LIST 中定位来源，默认取服务名。
	ClientName string `koanf:"client_name"`
	// PoolSize 为每个节点的连接池上限，默认 10 × GOMAXPROCS（0 表示使用 go-redis 默认值）。
	PoolSize int `koanf:"pool_size"`
	// MinIdleConns 为每个节点保持的最少空闲连接数，默认 0。
	MinIdleConns int `koanf:"min_idle_conns"`
	// MaxIdleConns 为每个节点的最大空闲连接数，0 表示不限制。
	MaxIdleConns int `koanf:"max_idle_conns"`
	// MaxActiveConns 为每个节点的最大活跃连接数，0 表示不限制。
	MaxActiveConns int `koanf:"max_active_conns"`
	// PoolTimeout 为连接池耗尽时等待空闲连接的超时，默认 ReadTimeout + 1s；
	// 使用 WithContextTimeout 时默认为 ReadTimeout 的 40%。
	PoolTimeout time.Duration `koanf:"pool_timeout"`
	// ConnMaxIdleTime 为空闲连接的最长保留时间，默认 30m。
	ConnMaxIdleTime time.Duration `koanf:"conn_max_idle_time"`
	// ConnMaxLifetime 为连接的最长存活时间，0 表示不限制。
	ConnMaxLifetime time.Duration `koanf:"conn_max_lifetime"`
	// DialTimeout 为建连超时，默认 5s。
	DialTimeout time.Duration `koanf:"dial_timeout"`
	// ReadTimeout 为读超时，默认 3s。
	ReadTimeout time.Duration `koanf:"read_timeout"`
	// WriteTimeout 为写超时，默认 3s。
	WriteTimeout time.Duration `koanf:"write_timeout"`
	// MaxRetries 为网络错误时的最大重试次数（不含首次），默认 3；-1 表示不重试。
	MaxRetries int `koanf:"max_retries"`
	// ReadOnly 为 true 时只读命令可路由到副本（Cluster / Sentinel）。
	ReadOnly bool `koanf:"read_only"`
	// RouteByLatency 为 true 时只读命令路由到延迟最低的节点（隐含 ReadOnly）。
	RouteByLatency bool `koanf:"route_by_latency"`
	// RouteRandomly 为 true 时只读命令随机路由（隐含 ReadOnly）。
	RouteRandomly bool `koanf:"route_randomly"`
	// TLS 为传输层安全配置。
	TLS TLSConfig `koanf:"tls"`
}

// TLSConfig 是 Valkey 客户端的 TLS 配置（文件路径用 _path 后缀，CFG-12）。
type TLSConfig struct {
	// Enabled 为 true 时使用 TLS（最低 TLS 1.2）。
	Enabled bool `koanf:"enabled"`
	// CAPath 为校验服务端证书的 CA 文件；为空时使用系统根证书。
	CAPath string `koanf:"ca_path" secret:"ca"`
	// CertPath 为客户端证书（双向 TLS），须与 KeyPath 同时配置。
	CertPath string `koanf:"cert_path"`
	// KeyPath 为客户端私钥。
	KeyPath string `koanf:"key_path" secret:"file"`
	// ServerName 为校验证书时使用的服务端名称；为空时取连接地址的主机名。
	ServerName string `koanf:"server_name"`
}

// DefaultConfig 返回本地开发用的默认配置（单节点 localhost:6379），addrs 与凭据需由服务配置覆盖。
func DefaultConfig(clientName string) Config {
	return Config{
		Mode:            ModeStandalone,
		Addrs:           []string{"localhost:6379"},
		ClientName:      clientName,
		ConnMaxIdleTime: 30 * time.Minute,
		DialTimeout:     5 * time.Second,
		ReadTimeout:     3 * time.Second,
		WriteTimeout:    3 * time.Second,
		MaxRetries:      3,
	}
}

// Validate 校验配置，返回全部问题。
func (c Config) Validate() error {
	errs := c.validateTopology()
	if c.PoolSize < 0 || c.MinIdleConns < 0 || c.MaxIdleConns < 0 || c.MaxActiveConns < 0 {
		errs = append(errs, errors.New("cache 连接池参数不能为负"))
	}
	for _, d := range []time.Duration{
		c.PoolTimeout, c.ConnMaxIdleTime, c.ConnMaxLifetime, c.DialTimeout, c.ReadTimeout, c.WriteTimeout,
	} {
		if d < 0 {
			errs = append(errs, errors.New("cache 超时参数不能为负"))
			break
		}
	}
	if c.MaxRetries < -1 {
		errs = append(errs, errors.New("cache.max_retries 不能小于 -1"))
	}
	if (c.TLS.CertPath == "") != (c.TLS.KeyPath == "") {
		errs = append(errs, errors.New("cache.tls.cert_path 与 key_path 必须同时配置"))
	}
	return errors.Join(errs...)
}

// validateTopology 校验部署模式、地址与逻辑库。
func (c Config) validateTopology() []error {
	var errs []error
	switch c.Mode {
	case "", ModeStandalone:
		if len(c.Addrs) != 1 {
			errs = append(errs, fmt.Errorf("cache.addrs 在 standalone 模式下必须恰好 1 个，实际为 %d", len(c.Addrs)))
		}
	case ModeCluster:
		if c.DB != 0 {
			errs = append(errs, errors.New("cache.db 在 cluster 模式下只能为 0"))
		}
	case ModeSentinel:
		if c.MasterName == "" {
			errs = append(errs, errors.New("cache.master_name 在 sentinel 模式下不能为空"))
		}
	default:
		errs = append(errs, fmt.Errorf("cache.mode 取值非法：%q", c.Mode))
	}
	if len(c.Addrs) == 0 {
		errs = append(errs, errors.New("cache.addrs 不能为空"))
	}
	for _, a := range c.Addrs {
		if _, _, err := net.SplitHostPort(a); err != nil {
			errs = append(errs, fmt.Errorf("cache.addrs 地址非法：%q", a))
		}
	}
	if c.DB < 0 {
		errs = append(errs, errors.New("cache.db 不能为负"))
	}
	return errs
}

// tlsConfig 构造 TLS 配置；未启用时返回 nil。
func (t TLSConfig) tlsConfig() (*tls.Config, error) {
	if !t.Enabled {
		return nil, nil //nolint:nilnil // 未启用 TLS 时不需要配置，也不是错误
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: t.ServerName}
	if t.CAPath != "" {
		pem, err := os.ReadFile(t.CAPath)
		if err != nil {
			return nil, fmt.Errorf("cache: 读取 CA 文件: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("cache: CA 文件中没有合法证书")
		}
		cfg.RootCAs = pool
	}
	if t.CertPath != "" {
		cert, err := tls.LoadX509KeyPair(t.CertPath, t.KeyPath)
		if err != nil {
			return nil, fmt.Errorf("cache: 加载客户端证书: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

// universalOptions 根据配置构造 go-redis 选项。
func (c Config) universalOptions() (*redis.UniversalOptions, error) {
	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("cache: 配置非法: %w", err)
	}
	tlsCfg, err := c.TLS.tlsConfig()
	if err != nil {
		return nil, err
	}
	o := &redis.UniversalOptions{
		Addrs:            c.Addrs,
		ClientName:       c.ClientName,
		DB:               c.DB,
		Username:         c.Username,
		Password:         c.Password,
		SentinelUsername: c.SentinelUsername,
		SentinelPassword: c.SentinelPassword,
		MaxRetries:       c.MaxRetries,
		DialTimeout:      c.DialTimeout,
		ReadTimeout:      c.ReadTimeout,
		WriteTimeout:     c.WriteTimeout,
		PoolSize:         c.PoolSize,
		PoolTimeout:      c.PoolTimeout,
		MinIdleConns:     c.MinIdleConns,
		MaxIdleConns:     c.MaxIdleConns,
		MaxActiveConns:   c.MaxActiveConns,
		ConnMaxIdleTime:  c.ConnMaxIdleTime,
		ConnMaxLifetime:  c.ConnMaxLifetime,
		TLSConfig:        tlsCfg,
		ReadOnly:         c.ReadOnly,
		RouteByLatency:   c.RouteByLatency,
		RouteRandomly:    c.RouteRandomly,
	}
	switch c.Mode {
	case ModeCluster:
		o.IsClusterMode = true
	case ModeSentinel:
		o.MasterName = c.MasterName
	}
	return o, nil
}

// Client 是 Valkey 客户端，内嵌 redis.UniversalClient，可直接调用全部命令。
type Client struct {
	redis.UniversalClient
	name string
}

type settings struct {
	contextTimeout bool
	name           string
	registerer     prometheus.Registerer
	tracer         trace.TracerProvider
}

// Option 定制 Open。
type Option func(*settings)

// WithContextTimeout 使每次网络读写使用调用方 ctx 的截止时间与客户端超时中更早的一个。
// 连接池等待、退避与重试共享传入命令的 ctx。调用方应在整个操作外设置截止时间。
// 等待连接的上限须明显短于 ctx 的时限：过载时若排队用完时限，命令一发出就超时，
// 连接随之关闭重建，处理能力会持续下降。
// 仅取消 ctx 不会打断已经阻塞的网络读写。非幂等写入应禁用自动重试，超时后按结果未知处理。
func WithContextTimeout() Option { return func(s *settings) { s.contextTimeout = true } }

// WithName 指定客户端名称，用作指标标签 pool 与检查项名称，默认 valkey。
func WithName(name string) Option { return func(s *settings) { s.name = name } }

// WithRegisterer 把连接池指标注册到 reg（通常为 app.Metrics()）。
func WithRegisterer(reg prometheus.Registerer) Option {
	return func(s *settings) { s.registerer = reg }
}

// WithTracerProvider 指定追踪器提供者；默认使用全局提供者。
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(s *settings) { s.tracer = tp }
}

// Open 按配置创建客户端。连接按需建立，可用性由 Checker 反映到就绪检查。
func Open(cfg Config, opts ...Option) (*Client, error) {
	o, err := cfg.universalOptions()
	if err != nil {
		return nil, err
	}
	s := settings{name: "valkey"}
	for _, opt := range opts {
		opt(&s)
	}
	if s.tracer == nil {
		s.tracer = otel.GetTracerProvider()
	}
	o.ContextTimeoutEnabled = s.contextTimeout
	if s.contextTimeout && o.PoolTimeout == 0 {
		o.PoolTimeout = o.ReadTimeout * 2 / 5
	}
	rdb := redis.NewUniversalClient(o)
	// 不记录命令参数：value 中可能包含会话令牌等敏感数据。
	if err := redisotel.InstrumentTracing(rdb, redisotel.WithTracerProvider(s.tracer),
		redisotel.WithDBStatement(false)); err != nil {
		return nil, errors.Join(fmt.Errorf("cache: 接入追踪: %w", err), rdb.Close())
	}
	c := &Client{UniversalClient: rdb, name: s.name}
	if s.registerer != nil {
		if err := s.registerer.Register(newPoolCollector(s.name, rdb.PoolStats)); err != nil {
			return nil, errors.Join(fmt.Errorf("cache: 注册指标（多个客户端请用 WithName 区分）: %w", err), rdb.Close())
		}
	}
	return c, nil
}

// Name 返回客户端名称。
func (c *Client) Name() string { return c.name }

// Checker 返回就绪检查项，名称为 valkey:<名称>。
func (c *Client) Checker() health.Checker {
	return health.Func("valkey:"+c.name, func(ctx context.Context) error {
		if err := c.Ping(ctx).Err(); err != nil {
			return fmt.Errorf("cache: ping %s: %w", c.name, MapError(err))
		}
		return nil
	})
}

// IsNil 判断错误是否表示 key 不存在（redis.Nil）。
func IsNil(err error) bool { return errors.Is(err, redis.Nil) }

// MapError 把 go-redis 错误映射为 errorx：redis.Nil → NOT_FOUND；context 取消 / 超时 → CANCELED / TIMEOUT；
// 网络超时 → TIMEOUT；连接类错误 → UNAVAILABLE；其他 → INTERNAL。nil 返回 nil。
func MapError(err error) error {
	if err == nil {
		return nil
	}
	var xe *errorx.Error
	switch {
	case errors.As(err, &xe):
		return err
	case IsNil(err):
		return errorx.NotFound(errorx.ReasonNotFound, "缓存不存在").WithCause(err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errorx.From(err)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return errorx.DeadlineExceeded(errorx.ReasonTimeout, "缓存操作超时").WithCause(err)
		}
		return errorx.Unavailable(errorx.ReasonUnavailable, "缓存暂不可用").WithCause(err)
	}
	if errors.Is(err, redis.ErrClosed) || errors.Is(err, redis.ErrPoolTimeout) || errors.Is(err, net.ErrClosed) {
		return errorx.Unavailable(errorx.ReasonUnavailable, "缓存暂不可用").WithCause(err)
	}
	return errorx.Internal(errorx.ReasonInternal, "缓存内部错误").WithCause(err)
}

// poolMetric 描述一个连接池指标及其取值方式。
type poolMetric struct {
	desc  *prometheus.Desc
	typ   prometheus.ValueType
	value func(s *redis.PoolStats) float64
}

// poolCollector 在抓取时读取 go-redis 连接池统计，导出 iot_cache_pool_*。
type poolCollector struct {
	stats   func() *redis.PoolStats
	metrics []poolMetric
}

func newPoolCollector(name string, stats func() *redis.PoolStats) *poolCollector {
	labels := prometheus.Labels{"pool": name}
	desc := func(n, help string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(metrics.Namespace, "cache", "pool_"+n), help, nil, labels)
	}
	gauge, counter := prometheus.GaugeValue, prometheus.CounterValue
	return &poolCollector{stats: stats, metrics: []poolMetric{
		{
			desc("hits_total", "从连接池取到空闲连接的累计次数。"), counter,
			func(s *redis.PoolStats) float64 { return float64(s.Hits) },
		},
		{
			desc("misses_total", "连接池中没有空闲连接的累计次数。"), counter,
			func(s *redis.PoolStats) float64 { return float64(s.Misses) },
		},
		{
			desc("timeouts_total", "等待连接超时的累计次数。"), counter,
			func(s *redis.PoolStats) float64 { return float64(s.Timeouts) },
		},
		{
			desc("waits_total", "等待连接的累计次数。"), counter,
			func(s *redis.PoolStats) float64 { return float64(s.WaitCount) },
		},
		{
			desc("wait_duration_seconds_total", "等待连接的累计耗时。"), counter,
			func(s *redis.PoolStats) float64 { return time.Duration(s.WaitDurationNs).Seconds() },
		},
		{
			desc("unusable_total", "取到不可用连接的累计次数。"), counter,
			func(s *redis.PoolStats) float64 { return float64(s.Unusable) },
		},
		{
			desc("stale_conns_total", "被移除的失效连接累计数。"), counter,
			func(s *redis.PoolStats) float64 { return float64(s.StaleConns) },
		},
		{
			desc("total_conns", "连接池当前连接总数。"), gauge,
			func(s *redis.PoolStats) float64 { return float64(s.TotalConns) },
		},
		{
			desc("idle_conns", "连接池当前空闲连接数。"), gauge,
			func(s *redis.PoolStats) float64 { return float64(s.IdleConns) },
		},
		{
			desc("pending_requests", "正在等待连接的请求数。"), gauge,
			func(s *redis.PoolStats) float64 { return float64(s.PendingRequests) },
		},
	}}
}

// Describe 实现 prometheus.Collector。
func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, m := range c.metrics {
		ch <- m.desc
	}
}

// Collect 实现 prometheus.Collector。
func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	s := c.stats()
	if s == nil {
		s = &redis.PoolStats{}
	}
	for _, m := range c.metrics {
		ch <- prometheus.MustNewConstMetric(m.desc, m.typ, m.value(s))
	}
}
