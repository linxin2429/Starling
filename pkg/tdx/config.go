package tdx

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"
)

// Config 是 TDengine 访问配置（经 taosAdapter 的 WebSocket 接口访问，见 TD-03、TD-37）。
type Config struct {
	// Endpoints 是 taosAdapter 端点列表（host:port），至少一个；驱动按顺序连接并在故障时切换。
	Endpoints []string `koanf:"endpoints"`
	// TLS 为 true 时使用 wss。
	TLS bool `koanf:"tls"`
	// User 是账号（writer 用 iot_writer，api 用 iot_reader，见 TD-52）。
	User string `koanf:"user"`
	// Password 是口令，经 *_FILE 注入（TD-53），不得写入日志。
	Password string `koanf:"password" secret:"optional"`
	// DialTimeout 是写连接建立 WebSocket（含握手）的超时。驱动默认 45s，端点假死（TCP 可连但不响应）时
	// 会让故障切换停顿近一分钟（ADR-0019 验证 8），因此写连接使用较短的超时。查询连接池（taosWS）无法定制，仍为 45s。
	DialTimeout time.Duration `koanf:"dial_timeout"`
	// ReadTimeout 是单个请求等待响应的超时。
	ReadTimeout time.Duration `koanf:"read_timeout"`
	// WriteTimeout 是 WebSocket 写超时。
	WriteTimeout time.Duration `koanf:"write_timeout"`
	// ReconnectRetries 是驱动单次故障切换时尝试重连的次数。
	ReconnectRetries int `koanf:"reconnect_retries"`
	// ReconnectInterval 是驱动重连的间隔。
	ReconnectInterval time.Duration `koanf:"reconnect_interval"`
	// Compression 为 true 时开启 WebSocket 压缩。
	Compression bool `koanf:"compression"`

	// MaxOpenConns 是查询连接池（database/sql）的最大连接数。
	MaxOpenConns int `koanf:"max_open_conns"`
	// MaxIdleConns 是查询连接池的最大空闲连接数。
	MaxIdleConns int `koanf:"max_idle_conns"`
	// ConnMaxLifetime 是查询连接的最长存活时间，便于在 adapter 扩缩容后重新均衡。
	ConnMaxLifetime time.Duration `koanf:"conn_max_lifetime"`
	// ConnMaxIdleTime 是查询连接的最长空闲时间。
	ConnMaxIdleTime time.Duration `koanf:"conn_max_idle_time"`

	// WriteConnsPerDB 是每个库的写会话数（每个会话一条 WebSocket 连接），决定单库的最大写并发。
	WriteConnsPerDB int `koanf:"write_conns_per_db"`
	// MaxStmtsPerConn 是每个写会话缓存的 STMT2 语句数上限，超出时淘汰最久未用的语句。
	MaxStmtsPerConn int `koanf:"max_stmts_per_conn"`
	// WriteRetries 是瞬时错误的最大重试次数（不含首次）。
	WriteRetries int `koanf:"write_retries"`
	// RetryBackoff 是首次重试前的等待时长，之后按 2 倍递增。
	RetryBackoff time.Duration `koanf:"retry_backoff"`
	// RetryMaxBackoff 是重试等待时长的上限。
	RetryMaxBackoff time.Duration `koanf:"retry_max_backoff"`
}

// DefaultConfig 返回默认配置（端点与账号需由服务配置填写）。
func DefaultConfig() Config {
	return Config{
		DialTimeout:       5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      10 * time.Second,
		ReconnectRetries:  3,
		ReconnectInterval: time.Second,
		MaxOpenConns:      16,
		MaxIdleConns:      4,
		ConnMaxLifetime:   30 * time.Minute,
		ConnMaxIdleTime:   5 * time.Minute,
		WriteConnsPerDB:   4,
		MaxStmtsPerConn:   64,
		WriteRetries:      3,
		RetryBackoff:      200 * time.Millisecond,
		RetryMaxBackoff:   5 * time.Second,
	}
}

// Validate 校验配置。
func (c Config) Validate() error {
	errs := c.validateEndpoints()
	if c.User == "" {
		errs = append(errs, errors.New("user 不能为空"))
	}
	errs = append(errs, c.validateNumbers()...)
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("tdx: 配置非法: %w", err)
	}
	return nil
}

func (c Config) validateEndpoints() []error {
	if len(c.Endpoints) == 0 {
		return []error{errors.New("endpoints 至少需要一个 taosAdapter 端点")}
	}
	var errs []error
	for _, ep := range c.Endpoints {
		host, port, err := net.SplitHostPort(ep)
		if err != nil || host == "" {
			errs = append(errs, fmt.Errorf("endpoint %q 必须为 host:port", ep))
			continue
		}
		if p, err := strconv.Atoi(port); err != nil || p <= 0 || p > 65535 {
			errs = append(errs, fmt.Errorf("endpoint %q 端口非法", ep))
		}
	}
	return errs
}

func (c Config) validateNumbers() []error {
	var errs []error
	positive := []struct {
		name string
		v    int64
	}{
		{"dial_timeout", int64(c.DialTimeout)},
		{"read_timeout", int64(c.ReadTimeout)},
		{"write_timeout", int64(c.WriteTimeout)},
		{"reconnect_interval", int64(c.ReconnectInterval)},
		{"retry_backoff", int64(c.RetryBackoff)},
		{"retry_max_backoff", int64(c.RetryMaxBackoff)},
		{"reconnect_retries", int64(c.ReconnectRetries)},
		{"max_open_conns", int64(c.MaxOpenConns)},
		{"write_conns_per_db", int64(c.WriteConnsPerDB)},
		{"max_stmts_per_conn", int64(c.MaxStmtsPerConn)},
	}
	for _, p := range positive {
		if p.v <= 0 {
			errs = append(errs, fmt.Errorf("%s 必须大于 0", p.name))
		}
	}
	if c.MaxIdleConns < 0 || c.WriteRetries < 0 || c.ConnMaxLifetime < 0 || c.ConnMaxIdleTime < 0 {
		errs = append(errs, errors.New("max_idle_conns、write_retries、conn_max_lifetime、conn_max_idle_time 不能为负"))
	}
	if c.RetryMaxBackoff < c.RetryBackoff {
		errs = append(errs, errors.New("retry_max_backoff 不能小于 retry_backoff"))
	}
	return errs
}

// endpointURLs 返回驱动使用的 WebSocket 端点 URL。
func (c Config) endpointURLs() []string {
	scheme := "ws"
	if c.TLS {
		scheme = "wss"
	}
	urls := make([]string, 0, len(c.Endpoints))
	for _, ep := range c.Endpoints {
		urls = append(urls, scheme+"://"+ep+"/ws")
	}
	return urls
}
