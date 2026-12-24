// Package conf 定义 push 的可配置项和启动校验。密钥经 *_FILE 注入。
package conf

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ratelimit"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// Name 是服务名，同时作为服务令牌中的主体。
const Name = "push"

// EnvPrefix 是配置的环境变量前缀。
const EnvPrefix = "IOT_PUSH_"

// Config 为实时推送服务的全部配置。
type Config struct {
	// App 配置日志、管理端口、追踪和退出流程。
	App app.Config `koanf:"app"`
	// HTTP 同时服务 WebSocket 和 SSE，由每次写入单独设置截止时间。
	HTTP httpx.ServerConfig `koanf:"http"`
	// HTTPEdge 配置可信代理和跨域来源。
	HTTPEdge EdgeConfig `koanf:"http_edge"`
	// JWKS 为 iam 发布的公钥集地址和刷新策略。
	JWKS authn.RemoteJWKSConfig `koanf:"jwks"`
	// UserToken 与 iam 用户访问令牌的签发规则一致。
	UserToken authn.UserTokenConfig `koanf:"user_token"`
	// IAM 为角色权限解析客户端。
	IAM grpcx.ClientConfig `koanf:"iam"`
	// Device 为设备目标解析客户端。
	Device grpcx.ClientConfig `koanf:"device"`
	// ServiceToken 为 push 调用内部接口使用的身份。
	ServiceToken ServiceTokenConfig `koanf:"service_token"`
	// NATS 使用只允许订阅 rt 与三类授权广播的独立用户。
	NATS mq.Config `koanf:"nats"`
	// Broadcast 控制角色权限广播的版本跳变上限。
	Broadcast BroadcastConfig `koanf:"broadcast"`
	// Revocation 控制吊销记录保留时间与条数。
	Revocation biz.RevocationOptions `koanf:"revocation"`
	// Limits 限制连接、请求与订阅。
	Limits LimitConfig `koanf:"limits"`
	// Session 为连接的运行参数。
	Session biz.SessionOptions `koanf:"session"`
	// Queue 控制发送与应答队列的内存预算。
	Queue biz.QueueOptions `koanf:"queue"`
	// Visibility 为范围刷新策略。
	Visibility biz.VisibilityOptions `koanf:"visibility"`
	// Realtime 控制按租户建立的实时订阅。
	Realtime biz.RealtimeOptions `koanf:"realtime"`
	// Notice 限制可能导致集中访问 apigw 的通知。
	Notice NoticeConfig `koanf:"notice"`
}

// EdgeConfig 是 HTTP 入口的安全策略。
type EdgeConfig struct {
	// TrustedProxies 为接受转发地址头的代理 CIDR 列表。
	TrustedProxies []string `koanf:"trusted_proxies"`
	// CORS 同时用于检查 WebSocket 和 SSE 的 Origin。
	CORS httpx.CORSConfig `koanf:"cors"`
}

// SigningKey 为一把 Ed25519 签名密钥。
type SigningKey struct {
	// PrivateKey 为 PKCS#8 编码的私钥。
	PrivateKey string `koanf:"private_key" secret:"required"`
}

// ServiceTokenConfig 是服务身份签发参数，iam 的受众单独固定。
type ServiceTokenConfig struct {
	authn.PrincipalTokenConfig `koanf:",squash"`
	// Active 为当前签名的 kid。
	Active string `koanf:"active"`
	// Keys 按 kid 提供私钥。
	Keys map[string]SigningKey `koanf:"keys"`
}

// BroadcastConfig 是权限缓存广播参数。
type BroadcastConfig struct {
	// MaxVersionJump 为鉴权器直接采用的最大版本增量。
	MaxVersionJump int64 `koanf:"max_version_jump"`
}

// NoticeConfig 是按租户轮转的通知速率。
type NoticeConfig struct {
	// PerSecond 为每类通知单独限制的每秒速率。
	PerSecond int `koanf:"per_second"`
}

// LimitConfig 包含单副本容量与本地令牌桶参数。
type LimitConfig struct {
	biz.Capacity `koanf:",squash"`
	// HandshakesPerIP 约束建立连接的速率。
	HandshakesPerIP ratelimit.Limit `koanf:"handshakes_per_ip"`
	// RequestsPerConnection 约束连接内请求的速率。
	RequestsPerConnection ratelimit.Limit `koanf:"requests_per_connection"`
	// FrameBytes 限制客户端帧和 SSE 请求体大小。
	FrameBytes int `koanf:"frame_bytes"`
}

// DefaultConfig 返回第 11 节默认值，JWKS 地址、NATS 地址和签名私钥须由部署提供。
func DefaultConfig() Config {
	const sec = time.Second
	cfg := Config{
		App: app.DefaultConfig(Name), HTTP: httpx.DefaultServerConfig(),
		JWKS: authn.DefaultRemoteJWKSConfig(""), UserToken: authn.DefaultUserTokenConfig(),
		IAM: grpcx.DefaultClientConfig("dns:///iam:9000"), Device: grpcx.DefaultClientConfig("dns:///device:9000"),
		ServiceToken: ServiceTokenConfig{PrincipalTokenConfig: authn.DefaultPrincipalTokenConfig(), Active: "pushdev1"},
		NATS:         mq.DefaultConfig(), Broadcast: BroadcastConfig{MaxVersionJump: 1000},
		Revocation: biz.RevocationOptions{Retention: 20 * time.Minute, MaxRecords: 100000},
		Limits: LimitConfig{
			Connections: 10000, Unauthenticated: 1000, ConnectionsPerTenant: 5000, ConnectionsPerUser: 20,
			DeviceSubscriptions: 500000, DeviceSubscriptionsPerTenant: 250000,
			SubscriptionsPerConnection: 50, DevicesPerConnection: 500, FrameBytes: 65536,
			HandshakesPerIP:       ratelimit.Limit{Rate: 50, Burst: 200, Period: sec},
			RequestsPerConnection: ratelimit.Limit{Rate: 10, Burst: 20, Period: sec},
		},
		Session: biz.SessionOptions{
			AuthenticateTimeout: 5 * sec, AuthenticateProcessingTimeout: 8 * sec, ReauthenticateTimeout: 60 * sec,
			PingInterval: 30 * sec, ReceiveTimeout: 90 * sec, WSHeartbeat: 30 * sec, SSEHeartbeat: 15 * sec,
			SendBuffer: 65536, WriteTimeout: 30 * sec, SlowCloseAfter: 30 * sec,
			SuspendNoticeAfter: 5 * sec, DrainWindow: 20 * sec,
		},
		Queue: biz.QueueOptions{Frames: 256, Bytes: 256 << 10, TotalBytes: 256 << 20, TenantBytes: 128 << 20},
		Visibility: biz.VisibilityOptions{
			TTL: 5 * time.Minute, RefreshAfter: 4 * time.Minute, MaxConcurrency: 16,
			OrgTreeDelay: sec, OrgTreeJitter: sec, OrgTreeRecheckAfter: 10 * sec,
		},
		Realtime: biz.RealtimeOptions{
			PendingMessages: 32768, PendingBytes: 32 << 20, UnsubscribeDelay: 30 * sec, DownAfter: 10 * sec,
		},
		Notice: NoticeConfig{PerSecond: 200},
	}
	cfg.App.Shutdown.Timeout = 40 * sec
	cfg.HTTP.WriteTimeout, cfg.HTTP.ShutdownTimeout, cfg.HTTP.MaxHeaderBytes = 0, 30*sec, 32<<10
	cfg.IAM.Timeout, cfg.Device.Timeout = sec, 5*sec
	cfg.NATS.Name, cfg.NATS.User = Name, Name
	return cfg
}

// IsProd 为北向入口选择生产环境的来源和代理检查。
func (c Config) IsProd() bool { return c.App.IsProd() }

// Validate 汇总多项错误，启动前一次报告。
func (c Config) Validate() error {
	return errors.Join(c.App.Validate(), c.NATS.Validate(), c.validateEdge(), c.validateServices(),
		c.validateTokens(), c.validateLimits(), c.validateTimes())
}

func (c Config) validateEdge() error {
	var errs []error
	if c.HTTP.Addr == "" || c.HTTP.WriteTimeout != 0 || c.HTTP.ShutdownTimeout <= 0 || c.HTTP.MaxHeaderBytes <= 0 {
		errs = append(errs, errors.New("http.addr 必填，write_timeout 必须为 0，shutdown_timeout 和 max_header_bytes 必须为正"))
	}
	for _, block := range c.HTTPEdge.TrustedProxies {
		p, err := netip.ParsePrefix(strings.TrimSpace(block))
		if err != nil || (c.IsProd() && p.Bits() == 0) {
			errs = append(errs, fmt.Errorf("http_edge.trusted_proxies 不允许 %q", block))
		}
	}
	return errors.Join(append(errs, c.validateCORS())...)
}

func (c Config) validateCORS() error {
	var errs []error
	cors := c.HTTPEdge.CORS
	if cors.AllowCredentials {
		errs = append(errs, errors.New("http_edge.cors.allow_credentials 必须为 false"))
	}
	if c.IsProd() && (len(cors.AllowedOrigins) == 0 || slices.Contains(cors.AllowedOrigins, "*")) {
		errs = append(errs, errors.New("生产环境 http_edge.cors.allowed_origins 必须明确指定允许来源"))
	}
	for _, origin := range cors.AllowedOrigins {
		if origin != "*" && !validHTTP(origin, true) {
			errs = append(errs, errors.New("http_edge.cors.allowed_origins 含无效来源"))
		}
	}
	return errors.Join(errs...)
}

func validHTTP(raw string, origin bool) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.Fragment != "" ||
		(u.Scheme != "https" && u.Scheme != "http") {
		return false
	}
	return !origin || (u.Path == "" && u.RawQuery == "" && !u.ForceQuery)
}

func (c Config) validateServices() error {
	var errs []error
	for name, cfg := range map[string]grpcx.ClientConfig{"iam": c.IAM, "device": c.Device} {
		if cfg.Target == "" || cfg.Timeout <= 0 || cfg.MaxAttempts < 1 || cfg.KeepaliveTime < 0 {
			errs = append(errs, fmt.Errorf("%s 的 gRPC 目标、超时、重试或保活配置非法", name))
		}
	}
	j := c.JWKS
	if !validHTTP(j.URL, false) || j.Timeout <= 0 || j.MinRefreshInterval <= 0 ||
		j.MinRefreshInterval > j.RefreshInterval || j.MaxStale < j.RefreshInterval {
		errs = append(errs, errors.New("jwks 地址或刷新时限非法"))
	}
	if c.App.StrictSecrets() && (c.NATS.User != Name || c.NATS.Password == "") {
		errs = append(errs, errors.New("nats 必须使用 push 的独立账号与口令"))
	}
	if c.Broadcast.MaxVersionJump < 1 {
		errs = append(errs, errors.New("broadcast.max_version_jump 必须为正"))
	}
	return errors.Join(errs...)
}

func (c Config) validateTokens() error {
	u, s := c.UserToken, c.ServiceToken
	var errs []error
	if u.Issuer == "" || u.Audience == "" || u.Leeway < 0 || u.TTL <= 0 || u.TTL > 15*time.Minute {
		errs = append(errs, errors.New("user_token 签发方、受众、时钟容差或有效期非法"))
	}
	if s.Issuer == "" || s.Audience != "iot-internal" || s.TTL <= 0 || s.TTL > time.Minute || s.Leeway < 0 ||
		s.Keys[s.Active].PrivateKey == "" {
		errs = append(errs, errors.New("service_token 参数非法或 active 未指向私钥"))
	}
	errs = append(errs, s.checkKeys())
	if c.Revocation.Retention < u.TTL || c.Revocation.Retention-u.TTL < u.Leeway || c.Revocation.MaxRecords < 1 {
		errs = append(errs, errors.New("revocation.retention 至少覆盖用户令牌寿命与时钟容差，max_records 必须为正"))
	}
	return errors.Join(errs...)
}

func (c Config) validateLimits() error {
	l, q, r := c.Limits, c.Queue, c.Realtime
	errs := []error{l.HandshakesPerIP.Validate(), l.RequestsPerConnection.Validate()}
	for key, n := range map[string]int{
		"limits.connections": l.Connections, "limits.unauthenticated": l.Unauthenticated,
		"limits.connections_per_tenant": l.ConnectionsPerTenant, "limits.connections_per_user": l.ConnectionsPerUser,
		"limits.device_subscriptions":            l.DeviceSubscriptions,
		"limits.device_subscriptions_per_tenant": l.DeviceSubscriptionsPerTenant,
		"limits.subscriptions_per_connection":    l.SubscriptionsPerConnection,
		"limits.devices_per_connection":          l.DevicesPerConnection, "limits.frame_bytes": l.FrameBytes,
		"queue.frames": q.Frames, "session.send_buffer": c.Session.SendBuffer, "notice.per_second": c.Notice.PerSecond,
		"visibility.max_concurrency": c.Visibility.MaxConcurrency,
		"realtime.pending_messages":  r.PendingMessages, "realtime.pending_bytes": r.PendingBytes,
	} {
		if n <= 0 {
			errs = append(errs, fmt.Errorf("%s 必须为正", key))
		}
	}
	if l.Connections > 50000 || l.ConnectionsPerTenant > l.Connections ||
		l.DeviceSubscriptionsPerTenant > l.DeviceSubscriptions || l.FrameBytes > 65536 {
		errs = append(errs, errors.New("limits 的租户上限超过副本容量、连接数超过 50000 或帧超过 64 KiB"))
	}
	if q.Bytes <= 0 || q.TenantBytes <= 0 || q.TenantBytes > q.TotalBytes {
		errs = append(errs, errors.New("queue 的排队字节须为正，tenant_bytes 不得超过 total_bytes"))
	}
	return errors.Join(errs...)
}

func (c Config) validateTimes() error {
	s, v, r := c.Session, c.Visibility, c.Realtime
	var errs []error
	for k, d := range map[string]time.Duration{
		"session.authenticate_timeout":   s.AuthenticateTimeout,
		"session.reauthenticate_timeout": s.ReauthenticateTimeout,
		"session.ping_interval":          s.PingInterval, "session.ws_heartbeat": s.WSHeartbeat,
		"session.sse_heartbeat": s.SSEHeartbeat,
		"session.write_timeout": s.WriteTimeout, "session.slow_close_after": s.SlowCloseAfter,
		"visibility.refresh_after": v.RefreshAfter, "visibility.org_tree_delay": v.OrgTreeDelay,
		"visibility.org_tree_recheck_after": v.OrgTreeRecheckAfter, "realtime.down_after": r.DownAfter,
	} {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("%s 必须为正", k))
		}
	}
	if s.AuthenticateProcessingTimeout <= 5*time.Second || s.WSHeartbeat > 30*time.Second ||
		s.ReceiveTimeout/3 < s.PingInterval {
		errs = append(errs, errors.New("session 认证处理须超过 5s，心跳不超过 30s，接收超时至少为 ping 间隔的三倍"))
	}
	if v.TTL > 5*time.Minute || v.RefreshAfter >= v.TTL || v.OrgTreeJitter < 0 ||
		s.SuspendNoticeAfter <= v.OrgTreeDelay || s.SuspendNoticeAfter-v.OrgTreeDelay <= v.OrgTreeJitter {
		errs = append(errs, errors.New("visibility 的有效期、刷新间隔或部门树等待不满足暂停通知时限"))
	}
	if r.UnsubscribeDelay < 0 {
		errs = append(errs, errors.New("realtime.unsubscribe_delay 不得为负"))
	}
	if s.DrainWindow < 0 || c.App.Shutdown.Timeout-10*time.Second < s.DrainWindow ||
		c.HTTP.ShutdownTimeout < s.DrainWindow {
		errs = append(errs, errors.New("session.drain_window 超过退出预算"))
	}
	return errors.Join(errs...)
}

// SecretPolicy 返回本地演示材料的拒绝策略，运行时随机材料由 app.dev_secret_sha256 注入。
func SecretPolicy() conf.SecretPolicy { return conf.SecretPolicy{} }

// LoadConfig 经默认值、YAML、环境变量和密钥文件加载配置并校验。
func LoadConfig(path string, opts ...conf.Option) (Config, error) {
	cfg := DefaultConfig()
	options := append([]conf.Option{
		conf.WithOptionalFile(path), conf.WithEnvPrefix(EnvPrefix),
		conf.WithSecretPolicy(SecretPolicy()),
	}, opts...)
	if err := conf.Load(&cfg, options...); err != nil {
		return Config{}, fmt.Errorf("push: 加载配置: %w", err)
	}
	return cfg, nil
}

func (s ServiceTokenConfig) checkKeys() error {
	pattern := regexp.MustCompile("^[a-z0-9]+$")
	for kid, k := range s.Keys {
		if !pattern.MatchString(kid) || k.PrivateKey == "" {
			return errors.New("service_token.keys 的 kid 须为小写字母数字且 private_key 非空")
		}
	}
	return nil
}
