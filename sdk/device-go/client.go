package device

import (
	"context"
	"crypto/tls"
	"errors"
	"math/rand/v2"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/sdk/device-go/dedup"
	"github.com/linxin2429/Starling/sdk/device-go/internal/inbound"
	"github.com/linxin2429/Starling/sdk/device-go/internal/outbox"
	"github.com/linxin2429/Starling/sdk/device-go/internal/session"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

// State 描述客户端的连接阶段。
type State int

const (
	// StateStopped 表示尚未启动或已经完全停止。
	StateStopped State = iota
	// StateConnecting 表示正在拨号或进行连接握手。
	StateConnecting
	// StateSubscribing 表示等待必要订阅被确认。
	StateSubscribing
	// StateOnline 表示已经完成系统订阅并可发送消息。
	StateOnline
	// StateBackoff 表示退避等待重连。
	StateBackoff
	// StateDraining 表示停止接收新任务并收尾。
	StateDraining
)

// Client 管理一台设备，可并发调用上报方法与状态查询。禁止复制。
type Client struct {
	cfg      Config
	o        options
	prefix   string
	serial   atomic.Uint64
	policy   session.Policy
	index    int
	out      *outbox.Queue
	mu       sync.Mutex
	cred     Credential
	handlers inbound.Handlers
	running  bool
	state    State
	online   chan struct{}
	updated  chan struct{}
}

type willEvent struct {
	id      string
	params  any
	encoded []byte
}

// New 校验所有配置并创建客户端，不建立连接。凭证、端点和 TLS 配置在创建时取快照。
func New(cfg Config, opts ...Option) (*Client, error) {
	cfg.defaults()
	o := options{clock: time.Now}
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("device: 客户端配置选项不能为空")
		}
		opt(&o)
	}
	if o.drain != nil {
		cfg.DrainTimeout = *o.drain
	}
	if o.clock == nil {
		return nil, errors.New("device: 时钟不能为空")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.TLS != nil {
		cfg.TLS = cfg.TLS.Clone()
	}
	cfg.Endpoints = slices.Clone(cfg.Endpoints)
	rand.Shuffle(len(cfg.Endpoints), func(i, j int) { //nolint:gosec // 仅打散节点次序，不用于生成凭据。
		cfg.Endpoints[i], cfg.Endpoints[j] = cfg.Endpoints[j], cfg.Endpoints[i]
	})
	if o.store == nil {
		o.store = dedup.NewMemory()
	}
	c := &Client{
		cfg: cfg, o: o, cred: cfg.Credential, prefix: newPrefix(),
		online: make(chan struct{}), updated: make(chan struct{}, 1),
	}
	c.cfg.Credential = Credential{}
	if o.will != nil {
		data, err := c.eventParams(o.will.id, o.will.params)
		if err != nil {
			return nil, err
		}
		if len(data) > 65535-128 {
			return nil, ErrPayloadTooLarge
		}
		o.will.params = nil
		o.will.encoded = data
	}
	c.out = outbox.New(outbox.Config{
		Legacy: cfg.ProtocolVersion == MQTT311, MaxMessages: cfg.OutboxMaxMessages,
		MaxBytes: cfg.OutboxMaxBytes, MaxInflight: cfg.MaxInflight,
		ReplySlots: 2 * (cfg.DownlinkQueue + cfg.ServiceConcurrency),
		Rate:       cfg.SendRate, Burst: cfg.SendBurst, ByteRate: cfg.SendByteRate, ByteBurst: cfg.SendByteBurst,
		PubackTimeout: cfg.PubackTimeout, ReplyTimeout: cfg.ReplyTimeout, Hooks: &c.o.hooks,
	})
	return c, nil
}

// State 返回当前连接阶段。
func (c *Client) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// WaitOnline 等到下一次上线，调用时已在线则立即返回。可在 Run 前调用。
func (c *Client) WaitOnline(ctx context.Context) error {
	c.mu.Lock()
	online := c.online
	c.mu.Unlock()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-online:
		return nil
	}
}

// Pending 返回未完成的上行条数，包含待发下行应答。
func (c *Client) Pending() int { return c.out.Pending() }

// UpdateCredential 更新后续连接使用的凭证。处于退避时立即结束本次等待。
func (c *Client) UpdateCredential(cred Credential) error {
	if err := c.cfg.checkAuth(cred); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cred = cred
	if c.state == StateBackoff {
		select {
		case c.updated <- struct{}{}:
		default:
		}
	}
	return nil
}

func (c *Client) transition(next State) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == StateOnline && next != StateOnline {
		c.online = make(chan struct{})
	}
	if next == StateOnline && c.state != next {
		close(c.online)
	}
	c.state = next
	if next == StateStopped {
		c.running = false
	}
}

func (c *Client) connectConfig(receive func(string, []byte)) (transport.Config, error) {
	c.mu.Lock()
	cred := c.cred
	c.mu.Unlock()
	id := identity.ClientID(c.cfg.ProductKey, c.cfg.DeviceName)
	pass, err := cred.password(id, c.o.clock(), c.cfg.PasswordTTL)
	if err != nil {
		return transport.Config{}, errors.Join(transport.ErrTLS, err)
	}
	cfg := transport.Config{
		ClientID: id, Password: pass, Legacy: c.cfg.ProtocolVersion == MQTT311,
		Endpoint: c.cfg.Endpoints[c.index], Dial: c.o.dial,
		KeepAlive: c.cfg.KeepAlive, ConnectTimeout: c.cfg.ConnectTimeout, PubackTimeout: c.cfg.PubackTimeout,
		ReceiveMaximum: uint16(c.cfg.ReceiveMaximum), //nolint:gosec // New 已验证范围 1～1024。
		Receive:        receive, FilterCount: len(c.filters()),
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return transport.Config{}, ErrTopicNotAllowed
	}
	if u.Scheme == "tls" || u.Scheme == "wss" {
		cfg.TLS = c.tlsConfig(u.Hostname(), cred)
	}
	if will := c.o.will; will != nil {
		cfg.WillTopic = topic.Build(topic.KindEventPost, c.cfg.ProductKey, c.cfg.DeviceName, will.id)
		cfg.WillPayload, err = alink.EncodeRequest(alink.Request{ID: c.nextID(), Params: will.encoded, NoReply: true})
	}
	return cfg, err
}

func (c *Client) tlsConfig(host string, cred Credential) *tls.Config {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.cfg.TLS != nil {
		cfg = c.cfg.TLS.Clone()
	}
	if cfg.MinVersion == 0 {
		cfg.MinVersion = tls.VersionTLS12
	}
	if cfg.ServerName == "" {
		cfg.ServerName = host
	}
	if cfg.Time == nil {
		cfg.Time = c.o.clock
	}
	if cred.cert != nil {
		cfg.Certificates = []tls.Certificate{*cred.cert}
	}
	return cfg
}

// String 返回客户端的身份与阶段，避免输出内部队列或密钥。
func (c *Client) String() string {
	return "device " + identity.ClientID(c.cfg.ProductKey, c.cfg.DeviceName) + " (" + strconv.Itoa(int(c.State())) + ")"
}

// GoString 同样隐藏调试输出中的凭证与待发报文。
func (c *Client) GoString() string { return c.String() }
