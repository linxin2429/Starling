package mq

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nkeys"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/health"
	"github.com/linxin2429/Starling/pkg/log"
)

// 连接事件（iot_mq_connection_events_total 的 event 标签）。
const (
	eventDisconnected = "disconnected"
	eventReconnected  = "reconnected"
	eventClosed       = "closed"
	eventError        = "error"
	eventSlowConsumer = "slow_consumer"
)

// tracerName 是本包创建 span 使用的 Tracer 名称。
const tracerName = "github.com/linxin2429/Starling/pkg/mq"

// writeTimeout 是单次写套接字的上限。写入期间持有连接锁，服务端挂起而连接未断开时，全部发布都会等待它；
// 超时后放弃该连接并重连到其他节点，使发布在调用方的时限内得到结果。
const writeTimeout = 2 * time.Second

// Conn 是 NATS 连接与 JetStream 上下文的封装，进程内共享一个实例。
type Conn struct {
	nc      *nats.Conn
	js      jetstream.JetStream
	cfg     Config
	logger  *slog.Logger
	metrics *Metrics
	clock   clock.Clock
	tracer  trace.Tracer
	closed  chan struct{}

	watchMu  sync.Mutex
	watchers map[uint64]func(ConnEvent) // 由 watchMu 保护
	watchSeq uint64                     // 由 watchMu 保护
}

// ConnEventKind 是连接事件类型。
type ConnEventKind int

// 连接事件类型。
const (
	// ConnDisconnected 表示连接断开（随后自动重连）。
	ConnDisconnected ConnEventKind = iota + 1
	// ConnReconnected 表示连接已重连：断开期间的 core 消息已丢失。
	ConnReconnected
	// ConnSlowConsumer 表示某个订阅超出待处理上限，消息被丢弃（Subject 为该订阅的 subject）。
	ConnSlowConsumer
)

// ConnEvent 是连接事件，供依赖 core 订阅的组件在消息可能丢失时重置本地状态（MQ-19，例如清空缓存）。
type ConnEvent struct {
	// Kind 为事件类型。
	Kind ConnEventKind
	// Subject 为 slow consumer 事件对应订阅的 subject；其他事件为空。
	Subject string
}

// Watch 注册连接事件回调，返回取消注册的函数。回调在 NATS 的事件 goroutine 中同步执行，必须快速返回、不得阻塞。
func (c *Conn) Watch(fn func(ConnEvent)) (cancel func()) {
	c.watchMu.Lock()
	defer c.watchMu.Unlock()
	if c.watchers == nil {
		c.watchers = make(map[uint64]func(ConnEvent))
	}
	c.watchSeq++
	id := c.watchSeq
	c.watchers[id] = fn
	return func() {
		c.watchMu.Lock()
		defer c.watchMu.Unlock()
		delete(c.watchers, id)
	}
}

// notify 依次调用已注册的连接事件回调。
func (c *Conn) notify(ev ConnEvent) {
	c.watchMu.Lock()
	fns := make([]func(ConnEvent), 0, len(c.watchers))
	for _, fn := range c.watchers {
		fns = append(fns, fn)
	}
	c.watchMu.Unlock()
	for _, fn := range fns {
		fn(ev)
	}
}

type connSettings struct {
	logger   *slog.Logger
	reg      prometheus.Registerer
	clock    clock.Clock
	tp       trace.TracerProvider
	natsOpts []nats.Option
}

// Option 定制 Connect。
type Option func(*connSettings)

// WithLogger 指定日志器（默认 slog.Default()）。
func WithLogger(l *slog.Logger) Option { return func(s *connSettings) { s.logger = l } }

// WithRegisterer 指定指标注册表（通常为 app.Metrics()）；不指定时不导出指标。
func WithRegisterer(reg prometheus.Registerer) Option { return func(s *connSettings) { s.reg = reg } }

// WithClock 注入时钟（测试用）。
func WithClock(c clock.Clock) Option { return func(s *connSettings) { s.clock = c } }

// WithTracerProvider 指定 TracerProvider（默认使用 otelx.Setup 设置的全局实例）。
func WithTracerProvider(tp trace.TracerProvider) Option { return func(s *connSettings) { s.tp = tp } }

// WithNATSOptions 追加原生 nats.Option（例如测试中自定义拨号器），在本包的选项之后生效。
func WithNATSOptions(opts ...nats.Option) Option {
	return func(s *connSettings) { s.natsOpts = append(s.natsOpts, opts...) }
}

// Connect 建立 NATS 连接并初始化 JetStream，同时校验账号已启用 JetStream。
// 连接断开后自动重连（不限次数，带抖动）；连接事件计入指标并记录日志。
func Connect(ctx context.Context, cfg Config, opts ...Option) (*Conn, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("mq: 配置非法: %w", err)
	}
	cfg = cfg.withDefaults()
	s := connSettings{logger: slog.Default(), clock: clock.Real(), tp: otel.GetTracerProvider()}
	for _, o := range opts {
		o(&s)
	}
	c := &Conn{
		cfg: cfg, logger: s.logger, metrics: NewMetrics(s.reg), clock: s.clock,
		tracer: s.tp.Tracer(tracerName), closed: make(chan struct{}),
	}
	natsOpts, err := c.natsOptions()
	if err != nil {
		return nil, err
	}
	nc, err := nats.Connect(strings.Join(cfg.Servers, ","), append(natsOpts, s.natsOpts...)...)
	if err != nil {
		return nil, fmt.Errorf("mq: 连接 NATS: %w", err)
	}
	c.nc = nc
	c.metrics.connected.Set(1)
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(cfg.AsyncMaxPending),
		jetstream.WithPublishAsyncTimeout(cfg.AsyncPublishTimeout))
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("mq: 初始化 JetStream: %w", err)
	}
	if _, err := js.AccountInfo(ctx); err != nil {
		nc.Close()
		return nil, fmt.Errorf("mq: JetStream 不可用: %w", err)
	}
	c.js = js
	return c, nil
}

// natsOptions 根据配置构造 nats.Option：认证、TLS、重连参数与连接事件回调。
func (c *Conn) natsOptions() ([]nats.Option, error) {
	cfg := c.cfg
	opts := []nats.Option{
		nats.Name(cfg.Name),
		nats.Timeout(cfg.ConnectTimeout),
		nats.ReconnectWait(cfg.ReconnectWait),
		nats.ReconnectJitter(cfg.ReconnectJitter, cfg.ReconnectJitter),
		nats.MaxReconnects(cfg.MaxReconnects),
		nats.PingInterval(cfg.PingInterval),
		nats.MaxPingsOutstanding(cfg.MaxPingsOut),
		nats.DrainTimeout(cfg.DrainTimeout),
		nats.FlusherTimeout(writeTimeout),
		nats.ReconnectOnFlusherError(),
		nats.RetryOnFailedConnect(false),
		nats.DisconnectErrHandler(c.onDisconnect),
		nats.ReconnectHandler(c.onReconnect),
		nats.ClosedHandler(c.onClosed),
		nats.ErrorHandler(c.onAsyncError),
	}
	switch {
	case cfg.CredsPath != "":
		opts = append(opts, nats.UserCredentials(filepath.Clean(cfg.CredsPath)))
	case cfg.NKeySeed != "":
		opt, err := nkeyOption(cfg.NKeySeed)
		if err != nil {
			return nil, err
		}
		opts = append(opts, opt)
	case cfg.Token != "":
		opts = append(opts, nats.Token(cfg.Token))
	case cfg.User != "":
		opts = append(opts, nats.UserInfo(cfg.User, cfg.Password))
	}
	if cfg.TLS.Enabled {
		tlsCfg, err := tlsConfig(cfg.TLS)
		if err != nil {
			return nil, err
		}
		opts = append(opts, nats.Secure(tlsCfg))
	}
	return opts, nil
}

// nkeyOption 用 NKey 种子构造认证选项（种子只保存在内存中）。
func nkeyOption(seed string) (nats.Option, error) {
	kp, err := nkeys.FromSeed([]byte(seed))
	if err != nil {
		return nil, fmt.Errorf("mq: 解析 nats.nkey_seed: %w", err)
	}
	pub, err := kp.PublicKey()
	if err != nil {
		return nil, fmt.Errorf("mq: 读取 NKey 公钥: %w", err)
	}
	return nats.Nkey(pub, kp.Sign), nil
}

func tlsConfig(cfg TLSConfig) (*tls.Config, error) {
	tc := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: cfg.ServerName}
	if cfg.CAPath != "" {
		pem, err := os.ReadFile(filepath.Clean(cfg.CAPath))
		if err != nil {
			return nil, fmt.Errorf("mq: 读取 CA 证书: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("mq: CA 证书文件中没有有效证书")
		}
		tc.RootCAs = pool
	}
	if cfg.CertPath != "" {
		cert, err := tls.LoadX509KeyPair(filepath.Clean(cfg.CertPath), filepath.Clean(cfg.KeyPath))
		if err != nil {
			return nil, fmt.Errorf("mq: 加载客户端证书: %w", err)
		}
		tc.Certificates = []tls.Certificate{cert}
	}
	return tc, nil
}

func (c *Conn) onDisconnect(_ *nats.Conn, err error) {
	c.metrics.connEvents.WithLabelValues(eventDisconnected).Inc()
	c.metrics.connected.Set(0)
	if err != nil {
		c.logger.Warn("NATS 连接断开，等待重连", log.Err(err))
	}
	c.notify(ConnEvent{Kind: ConnDisconnected})
}

func (c *Conn) onReconnect(nc *nats.Conn) {
	c.metrics.connEvents.WithLabelValues(eventReconnected).Inc()
	c.metrics.connected.Set(1)
	c.logger.Info("NATS 已重连", "server", nc.ConnectedUrlRedacted())
	c.notify(ConnEvent{Kind: ConnReconnected})
}

func (c *Conn) onClosed(*nats.Conn) {
	c.metrics.connEvents.WithLabelValues(eventClosed).Inc()
	c.metrics.connected.Set(0)
	close(c.closed)
}

func (c *Conn) onAsyncError(_ *nats.Conn, sub *nats.Subscription, err error) {
	event := eventError
	if errors.Is(err, nats.ErrSlowConsumer) {
		event = eventSlowConsumer
	}
	c.metrics.connEvents.WithLabelValues(event).Inc()
	subject := ""
	if sub != nil {
		subject = sub.Subject
	}
	c.logger.Warn("NATS 异步错误", "subject", subject, log.Err(err))
	if event == eventSlowConsumer {
		c.notify(ConnEvent{Kind: ConnSlowConsumer, Subject: subject})
	}
}

// Flush 等待一次服务器往返，成功时此前在本连接上发起的 core 订阅均已生效。
// 连接已断开或超时则返回错误，调用方应取消刚建立的订阅。ctx 没有截止时间时采用 PublishTimeout。
func (c *Conn) Flush(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("mq: 等待服务器确认: %w", err)
	}
	if !c.nc.IsConnected() {
		return fmt.Errorf("mq: 等待服务器确认: %w", nats.ErrDisconnected)
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.cfg.PublishTimeout)
		defer cancel()
	}
	if err := c.nc.FlushWithContext(ctx); err != nil {
		return fmt.Errorf("mq: 等待服务器确认: %w", err)
	}
	return nil
}

// NATS 返回底层 core 连接（仅供本仓库的基础库使用，业务代码不得直接调用，MQ-02）。
func (c *Conn) NATS() *nats.Conn { return c.nc }

// JetStream 返回 JetStream 上下文（仅供本仓库的基础库使用，如 pkg/leader）。
func (c *Conn) JetStream() jetstream.JetStream { return c.js }

// Config 返回生效的连接配置（已填充默认值）。
func (c *Conn) Config() Config { return c.cfg }

// Metrics 返回本连接使用的指标集合。
func (c *Conn) Metrics() *Metrics { return c.metrics }

// Logger 返回本连接使用的日志器。
func (c *Conn) Logger() *slog.Logger { return c.logger }

// Clock 返回本连接使用的时钟。
func (c *Conn) Clock() clock.Clock { return c.clock }

// Closed 返回在连接永久关闭（nats.go 放弃重连或调用 Close）后关闭的通道。
func (c *Conn) Closed() <-chan struct{} { return c.closed }

// Checker 返回就绪检查：连接处于已连接状态且 JetStream 可用。
func (c *Conn) Checker() health.Checker {
	return health.Func("nats", func(ctx context.Context) error {
		if !c.nc.IsConnected() {
			return fmt.Errorf("mq: NATS 未连接（状态 %s）", c.nc.Status())
		}
		if _, err := c.js.AccountInfo(ctx); err != nil {
			return fmt.Errorf("mq: JetStream 不可用: %w", err)
		}
		return nil
	})
}

// Close 以 drain 方式关闭连接：停止接收新消息、处理完已收到的消息、刷新待发送数据后关闭（MQ-62）。
// 等待时间受 ctx 与 Config.DrainTimeout 约束；可重复调用。签名与 app.OnStop 的清理函数一致。
func (c *Conn) Close(ctx context.Context) error {
	if c.nc.IsClosed() {
		return nil
	}
	if err := c.nc.Drain(); err != nil {
		switch {
		case errors.Is(err, nats.ErrConnectionClosed):
			return nil
		case errors.Is(err, nats.ErrConnectionDraining):
			// 已有其他调用方发起 drain：一同等待关闭完成。
			return c.waitClosed(ctx)
		}
		c.nc.Close()
		return fmt.Errorf("mq: drain 连接: %w", err)
	}
	return c.waitClosed(ctx)
}

// waitClosed 等待连接关闭；ctx 结束时强制关闭。
func (c *Conn) waitClosed(ctx context.Context) error {
	select {
	case <-c.closed:
		return nil
	case <-ctx.Done():
		c.nc.Close()
		return fmt.Errorf("mq: 等待 drain 完成: %w", ctx.Err())
	}
}
