package mq

import (
	"errors"
	"fmt"
	"time"
)

// 默认配置取值。
const (
	DefaultPartitions          = 8
	DefaultConnectTimeout      = 5 * time.Second
	DefaultReconnectWait       = 2 * time.Second
	DefaultReconnectJitter     = 500 * time.Millisecond
	DefaultPingInterval        = 20 * time.Second
	DefaultMaxPingsOut         = 3
	DefaultDrainTimeout        = 30 * time.Second
	DefaultPublishTimeout      = 5 * time.Second
	DefaultAsyncMaxPending     = 4096
	DefaultAsyncPublishTimeout = 5 * time.Second
)

// Config 是 NATS 连接配置（键 nats）。凭据类字段通过 *_FILE 环境变量注入（CFG-30）。
type Config struct {
	// Servers 为服务端地址列表，例如 nats://nats-0:4222,nats://nats-1:4222；必填。
	Servers []string `koanf:"servers" secret:"dsn"`
	// Name 为连接名（出现在服务端监控中），默认取服务名。
	Name string `koanf:"name"`
	// User 与 Password 为用户名口令认证；Password 为密钥，经 IOT_<SVC>_NATS__PASSWORD_FILE 注入，
	// 非空时生产环境执行密钥检查（CFG-50）。
	User     string `koanf:"user"`
	Password string `koanf:"password" secret:"optional"`
	// Token 为令牌认证（密钥），非空时生产环境执行密钥检查。
	Token string `koanf:"token" secret:"optional"`
	// NKeySeed 为 NKey 种子（密钥，SU 开头）；与 CredsPath 二选一，非空时生产环境执行密钥检查。
	NKeySeed string `koanf:"nkey_seed" secret:"optional"`
	// CredsPath 为 JWT 凭据文件（.creds）路径。
	CredsPath string `koanf:"creds_path" secret:"file"`
	// TLS 为传输层安全配置。
	TLS TLSConfig `koanf:"tls"`
	// ConnectTimeout 为单次建连超时，默认 5s。
	ConnectTimeout time.Duration `koanf:"connect_timeout"`
	// ReconnectWait 为重连间隔，默认 2s。
	ReconnectWait time.Duration `koanf:"reconnect_wait"`
	// ReconnectJitter 为重连抖动上限，默认 500ms，避免重连风暴。
	ReconnectJitter time.Duration `koanf:"reconnect_jitter"`
	// MaxReconnects 为最大重连次数，默认 -1（无限）。
	MaxReconnects int `koanf:"max_reconnects"`
	// PingInterval 为心跳间隔，默认 20s。
	PingInterval time.Duration `koanf:"ping_interval"`
	// MaxPingsOut 为未响应心跳上限，超过即判定连接失效，默认 3。
	MaxPingsOut int `koanf:"max_pings_out"`
	// DrainTimeout 为关闭时 drain 的超时，默认 30s，须小于 app.shutdown.timeout。
	DrainTimeout time.Duration `koanf:"drain_timeout"`
	// PublishTimeout 为 ctx 未设置截止时间时同步发布的默认超时，默认 5s（MQ-55）。
	PublishTimeout time.Duration `koanf:"publish_timeout"`
	// AsyncMaxPending 为异步发布未确认消息上限，默认 4096（MQ-55）。
	AsyncMaxPending int `koanf:"async_max_pending"`
	// AsyncPublishTimeout 为异步发布等待 PubAck 的上限，默认 5s。设为 0 时不设上限。
	AsyncPublishTimeout time.Duration `koanf:"async_publish_timeout"`
	// Partitions 为分区数 P（MQ-12），每个环境固定，生产为 8；默认 8。
	Partitions int `koanf:"partitions"`
}

// TLSConfig 是 NATS 客户端 TLS 配置（路径类键使用 _path 后缀，CFG-12）。
type TLSConfig struct {
	// Enabled 为 true 时启用 TLS。
	Enabled bool `koanf:"enabled"`
	// CAPath 为 CA 证书路径，为空时使用系统根证书。
	CAPath string `koanf:"ca_path" secret:"ca"`
	// CertPath 与 KeyPath 为客户端证书与私钥路径（mTLS），须同时配置。
	CertPath string `koanf:"cert_path"`
	KeyPath  string `koanf:"key_path" secret:"file"`
	// ServerName 覆盖证书校验使用的服务端名称。
	ServerName string `koanf:"server_name"`
}

// DefaultConfig 返回默认配置（servers 需由部署配置提供）。
func DefaultConfig() Config {
	return Config{
		ConnectTimeout:      DefaultConnectTimeout,
		ReconnectWait:       DefaultReconnectWait,
		ReconnectJitter:     DefaultReconnectJitter,
		MaxReconnects:       -1,
		PingInterval:        DefaultPingInterval,
		MaxPingsOut:         DefaultMaxPingsOut,
		DrainTimeout:        DefaultDrainTimeout,
		PublishTimeout:      DefaultPublishTimeout,
		AsyncMaxPending:     DefaultAsyncMaxPending,
		AsyncPublishTimeout: DefaultAsyncPublishTimeout,
		Partitions:          DefaultPartitions,
	}
}

// withDefaults 为零值字段填充默认值，保留 AsyncPublishTimeout 的显式 0（不限时）。
func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.ConnectTimeout == 0 {
		c.ConnectTimeout = d.ConnectTimeout
	}
	if c.ReconnectWait == 0 {
		c.ReconnectWait = d.ReconnectWait
	}
	if c.ReconnectJitter == 0 {
		c.ReconnectJitter = d.ReconnectJitter
	}
	if c.MaxReconnects == 0 {
		c.MaxReconnects = d.MaxReconnects
	}
	if c.PingInterval == 0 {
		c.PingInterval = d.PingInterval
	}
	if c.MaxPingsOut == 0 {
		c.MaxPingsOut = d.MaxPingsOut
	}
	if c.DrainTimeout == 0 {
		c.DrainTimeout = d.DrainTimeout
	}
	if c.PublishTimeout == 0 {
		c.PublishTimeout = d.PublishTimeout
	}
	if c.AsyncMaxPending == 0 {
		c.AsyncMaxPending = d.AsyncMaxPending
	}
	if c.Partitions == 0 {
		c.Partitions = d.Partitions
	}
	return c
}

// Validate 校验配置，汇总全部问题后返回（CFG-41）。除 AsyncPublishTimeout 外，零值时长字段视为使用默认值。
func (c Config) Validate() error {
	errs := c.validateAuth()
	if len(c.Servers) == 0 {
		errs = append(errs, errors.New("nats.servers 不能为空"))
	}
	for _, s := range c.Servers {
		if s == "" {
			errs = append(errs, errors.New("nats.servers 不能包含空地址"))
		}
	}
	for name, d := range map[string]time.Duration{
		"connect_timeout": c.ConnectTimeout, "reconnect_wait": c.ReconnectWait,
		"reconnect_jitter": c.ReconnectJitter, "ping_interval": c.PingInterval,
		"drain_timeout": c.DrainTimeout, "publish_timeout": c.PublishTimeout,
		"async_publish_timeout": c.AsyncPublishTimeout,
	} {
		if d < 0 {
			errs = append(errs, fmt.Errorf("nats.%s 不能为负", name))
		}
	}
	if c.MaxPingsOut < 0 || c.AsyncMaxPending < 0 {
		errs = append(errs, errors.New("nats.max_pings_out 与 nats.async_max_pending 不能为负"))
	}
	if c.Partitions < 0 || c.Partitions > 1024 {
		errs = append(errs, fmt.Errorf("nats.partitions 取值非法：%d（应在 1～1024 内）", c.Partitions))
	}
	return errors.Join(errs...)
}

// validateAuth 校验认证与 TLS 配置的组合约束。
func (c Config) validateAuth() []error {
	var errs []error
	if c.NKeySeed != "" && c.CredsPath != "" {
		errs = append(errs, errors.New("nats.nkey_seed 与 nats.creds_path 只能二选一"))
	}
	if c.Token != "" && (c.User != "" || c.CredsPath != "" || c.NKeySeed != "") {
		errs = append(errs, errors.New("nats.token 不能与其他认证方式同时配置"))
	}
	if c.User == "" && c.Password != "" {
		errs = append(errs, errors.New("nats.password 需要同时配置 nats.user"))
	}
	if (c.TLS.CertPath == "") != (c.TLS.KeyPath == "") {
		errs = append(errs, errors.New("nats.tls.cert_path 与 nats.tls.key_path 必须同时配置"))
	}
	return errs
}
