package device

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

const (
	// MQTT5 使用 MQTT 5.0，支持否定确认和断开原因。
	MQTT5 = "5.0"
	// MQTT311 使用 MQTT 3.1.1。
	MQTT311 = "3.1.1"
)

// Config 是一台设备的连接与流量配置。除身份、凭证和接入地址外，零值采用默认设置。
type Config struct {
	ProductKey string
	DeviceName string
	Credential Credential
	// Endpoints 使用 tcp://、tls://、ws:// 或 wss://，WebSocket 路径为 /mqtt。
	Endpoints []string
	// TLS 自定义服务端证书校验。设备证书只能通过 Credential 设置。
	TLS *tls.Config
	// AllowInsecureTransport 允许向非回环地址明文连接，只用于受控网络。
	AllowInsecureTransport bool
	ProtocolVersion        string
	KeepAlive              time.Duration
	ConnectTimeout         time.Duration
	SubscribeTimeout       time.Duration
	PasswordTTL            time.Duration
	ReceiveMaximum         int
	SendRate               int
	SendBurst              int
	SendByteRate           int
	SendByteBurst          int
	MaxInflight            int
	PubackTimeout          time.Duration
	ReplyTimeout           time.Duration
	OutboxMaxMessages      int
	OutboxMaxBytes         int
	ServiceConcurrency     int
	DownlinkQueue          int
	HandlerTimeout         time.Duration
	DrainTimeout           time.Duration
	// ThingModel 用于校验上报参数和收到的下行，nil 时不做物模型校验。
	ThingModel *tsl.Validator
}

type options struct {
	dial   transport.Dialer
	clock  func() time.Time
	logger *slog.Logger
	hooks  Hooks
	store  dedup.Store
	will   *willEvent
	drain  *time.Duration
}

// Option 是创建客户端时的可选设置。
type Option func(*options)

// WithDialer 替换底层 TCP 拨号函数。TLS 和 WebSocket 握手仍由 SDK 负责。
func WithDialer(f func(context.Context, string, string) (net.Conn, error)) Option {
	return func(o *options) { o.dial = f }
}

// WithWallClock 提供校准过的设备时间，用于认证与报文时间戳。超时仍按单调时钟计时。
func WithWallClock(now func() time.Time) Option { return func(o *options) { o.clock = now } }

// WithHooks 注册连接、上行与下行回调。
func WithHooks(h Hooks) Option { return func(o *options) { o.hooks = h } }

// WithLogger 设置可选的结构化日志记录器。
func WithLogger(l *slog.Logger) Option { return func(o *options) { o.logger = l } }

// WithDedupStore 设置下行去重存储。客户端停止后需由调用方关闭存储。
func WithDedupStore(s dedup.Store) Option { return func(o *options) { o.store = s } }

// WithWillEvent 设置异常断开时的遗嘱事件，参数在 New 时编码。
func WithWillEvent(eventID string, params any) Option {
	return func(o *options) { o.will = &willEvent{id: eventID, params: params} }
}

// WithDrainTimeout 覆盖 Config.DrainTimeout，显式传入零可立即取消正在执行的处理函数。
func WithDrainTimeout(d time.Duration) Option { return func(o *options) { o.drain = &d } }

func (c *Config) defaults() {
	c.ProtocolVersion = cmp.Or(c.ProtocolVersion, MQTT5)
	c.KeepAlive = cmp.Or(c.KeepAlive, time.Minute)
	c.ConnectTimeout = cmp.Or(c.ConnectTimeout, 10*time.Second)
	c.SubscribeTimeout = cmp.Or(c.SubscribeTimeout, 5*time.Second)
	c.PasswordTTL = cmp.Or(c.PasswordTTL, 24*time.Hour)
	c.ReceiveMaximum = cmp.Or(c.ReceiveMaximum, 32)
	c.SendRate = cmp.Or(c.SendRate, 20)
	c.SendBurst = cmp.Or(c.SendBurst, 30)
	c.SendByteRate = cmp.Or(c.SendByteRate, 200<<10)
	c.SendByteBurst = cmp.Or(c.SendByteBurst, 256<<10)
	c.MaxInflight = cmp.Or(c.MaxInflight, 64)
	c.PubackTimeout = cmp.Or(c.PubackTimeout, 15*time.Second)
	c.ReplyTimeout = cmp.Or(c.ReplyTimeout, 10*time.Second)
	c.OutboxMaxMessages = cmp.Or(c.OutboxMaxMessages, 256)
	c.OutboxMaxBytes = cmp.Or(c.OutboxMaxBytes, 1<<20)
	c.ServiceConcurrency = cmp.Or(c.ServiceConcurrency, 4)
	c.DownlinkQueue = cmp.Or(c.DownlinkQueue, 64)
	c.HandlerTimeout = cmp.Or(c.HandlerTimeout, 30*time.Second)
	c.DrainTimeout = cmp.Or(c.DrainTimeout, 5*time.Second)
}

func (c Config) validate() error {
	var issues []error
	issues = append(issues, identity.ValidateProductKey(c.ProductKey), identity.ValidateDeviceName(c.DeviceName),
		c.checkAuth(c.Credential), c.limits())
	if c.ProtocolVersion != MQTT5 && c.ProtocolVersion != MQTT311 {
		issues = append(issues, errors.New("device: ProtocolVersion 只支持 5.0 或 3.1.1"))
	}
	if c.KeepAlive%time.Second != 0 {
		issues = append(issues, errors.New("device: KeepAlive 须为整秒"))
	}
	if len(c.Endpoints) == 0 {
		issues = append(issues, errors.New("device: Endpoints 不能为空"))
	}
	if c.TLS != nil {
		if c.TLS.InsecureSkipVerify || (c.TLS.MinVersion != 0 && c.TLS.MinVersion < tls.VersionTLS12) ||
			(c.TLS.MaxVersion != 0 && c.TLS.MaxVersion < tls.VersionTLS12) {
			issues = append(issues, errors.New("device: 必须校验服务端证书且最低 TLS 1.2"))
		}
		if len(c.TLS.Certificates) > 0 || c.TLS.GetClientCertificate != nil {
			issues = append(issues, errors.New("device: 请通过 Credential 指定设备证书"))
		}
	}
	return errors.Join(issues...)
}

func (c Config) checkAuth(cred Credential) error {
	issues := []error{cred.validate()}
	for i, s := range c.Endpoints {
		if err := checkEndpoint(s, c.AllowInsecureTransport, cred.cert != nil); err != nil {
			issues = append(issues, fmt.Errorf("device: Endpoints[%d]: %w", i, err))
		}
	}
	return errors.Join(issues...)
}

func checkEndpoint(s string, allowPlain, cert bool) error {
	u, err := url.Parse(s)
	if err != nil || u.Hostname() == "" || u.User != nil ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || u.RawPath != "" {
		return errors.New("接入地址无效")
	}
	if p := u.Port(); p != "" {
		n, e := strconv.ParseUint(p, 10, 16)
		if e != nil || n == 0 {
			return errors.New("端口无效")
		}
	}
	return checkTransport(u, allowPlain, cert)
}

func checkTransport(u *url.URL, allowPlain, cert bool) error {
	switch u.Scheme {
	case "tcp", "tls":
		if u.Path != "" {
			return errors.New("TCP 地址不能包含路径")
		}
	case "ws", "wss":
		if u.Path != "" && u.Path != "/mqtt" {
			return errors.New("WebSocket 路径须为 /mqtt")
		}
	default:
		return errors.New("接入协议无效")
	}
	if u.Scheme == "tcp" || u.Scheme == "ws" {
		if cert {
			return errors.New("证书认证要求 TLS 或 WSS")
		}
		if !allowPlain && u.Hostname() != "localhost" && !net.ParseIP(u.Hostname()).IsLoopback() {
			return errors.New("非回环地址默认禁止明文连接")
		}
	}
	return nil
}

func bounded[T ~int | ~int64](field string, x, low, high T) error {
	if x < low || x > high {
		return fmt.Errorf("device: %s 须为 %v～%v", field, low, high)
	}
	return nil
}

func (c Config) limits() error {
	return errors.Join(
		bounded("KeepAlive", c.KeepAlive, 30*time.Second, 1200*time.Second),
		bounded("ConnectTimeout", c.ConnectTimeout, time.Second, 60*time.Second),
		bounded("SubscribeTimeout", c.SubscribeTimeout, time.Second, 5*time.Second),
		bounded("PasswordTTL", c.PasswordTTL, 10*time.Minute, 3650*24*time.Hour),
		bounded("ReceiveMaximum", c.ReceiveMaximum, 1, 1024),
		bounded("SendRate", c.SendRate, 1, 500),
		bounded("SendBurst", c.SendBurst, 1, 1000),
		bounded("SendByteRate", c.SendByteRate, 1<<10, 2<<20),
		bounded("SendByteBurst", c.SendByteBurst, 256<<10, 4<<20),
		bounded("MaxInflight", c.MaxInflight, 1, 256),
		bounded("PubackTimeout", c.PubackTimeout, 6*time.Second, time.Minute),
		bounded("ReplyTimeout", c.ReplyTimeout, 5*time.Second, time.Minute),
		bounded("OutboxMaxMessages", c.OutboxMaxMessages, 1, 65536),
		bounded("OutboxMaxBytes", c.OutboxMaxBytes, 256<<10, 256<<20),
		bounded("ServiceConcurrency", c.ServiceConcurrency, 1, 256),
		bounded("DownlinkQueue", c.DownlinkQueue, 1, 4096),
		bounded("HandlerTimeout", c.HandlerTimeout, time.Second, 24*time.Hour),
		bounded("DrainTimeout", c.DrainTimeout, 0, time.Minute))
}
