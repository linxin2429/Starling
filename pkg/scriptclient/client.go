package scriptclient

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"

	scriptv1 "github.com/linxin2429/Starling/api/gen/go/iot/script/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

const (
	callTimeout  = 2 * time.Second
	draftTimeout = 5 * time.Second
)

type options struct {
	clock clock.Clock
	hook  func(string, bool)
	dial  []grpc.DialOption
}

// Option 定制客户端。
type Option func(*options)

// WithClock 提供名额等待与熔断用的时钟，默认使用系统时钟。
func WithClock(clk clock.Clock) Option {
	return func(o *options) { o.clock = clk }
}

// WithPoolStateHook 在状态变化时同步调用 fn，打开熔断的调用返回前回调已执行完。
// fn 可查询 PoolAvailable，但不得阻塞，避免影响其他调用。
func WithPoolStateHook(fn func(pool string, available bool)) Option {
	return func(o *options) { o.hook = fn }
}

// WithDialOptions 设置额外的 gRPC 拨号选项，可用于进程内测试。脚本执行仍禁用自动重试。
func WithDialOptions(opts ...grpc.DialOption) Option {
	return func(o *options) { o.dial = append(o.dial, opts...) }
}

// Client 是并发安全的脚本客户端。每个调用方进程共用一个实例。
type Client struct {
	draftTimeout time.Duration
	route        router
	pools        map[string]*pool
	quota        quota
	scripts      circuits
	closed       atomic.Bool
	stop         func() error
}

type pool struct {
	name    string
	conn    *grpc.ClientConn
	rpc     scriptv1.InternalServiceClient
	slots   chan struct{}
	breaker *poolCircuit
}

// New 按池建立独立连接并启动探测循环。ts 用于签发服务身份令牌（受众 iot-internal）。
// reg 非空时注册 iot_scriptclient_* 指标。调用方负责通过 app.OnStop 注册 Close。
func New(cfg Config, ts grpcx.TokenSource, reg prometheus.Registerer, logger *slog.Logger,
	opts ...Option,
) (*Client, error) {
	return NewWithContext(context.Background(), cfg, ts, reg, logger, opts...)
}

// NewWithContext 沿用装配上下文的值，探测循环由 Close 结束，服务启动阶段的超时不会停止运行期探测。
func NewWithContext(ctx context.Context, cfg Config, ts grpcx.TokenSource, reg prometheus.Registerer,
	logger *slog.Logger, opts ...Option,
) (*Client, error) {
	o := options{clock: clock.Real()}
	for _, opt := range opts {
		opt(&o)
	}
	if ts == nil || o.clock == nil {
		return nil, errors.New("scriptclient: 服务身份令牌源和时钟不能为空")
	}
	if logger == nil {
		logger = slog.Default()
	}
	cfg = cfg.defaults()
	route, err := cfg.routing()
	if err != nil {
		return nil, err
	}
	m := newSignals()
	c := &Client{
		draftTimeout: cfg.DraftTimeout, route: route, pools: make(map[string]*pool, len(cfg.Pools)),
		quota: quota{
			clock: o.clock, wait: cfg.TenantWait, limit: cfg.MaxInFlightPerTenant,
			users: make(map[uuid.UUID]*lane),
		},
		scripts: circuits{
			clock: o.clock, logger: logger, metrics: m,
			keys: make(map[ScriptRef]*circuit), serial: make(chan struct{}, 1),
		},
	}
	for name, target := range cfg.Pools {
		p, dialErr := dialPool(name, target, ts, o)
		if dialErr != nil {
			return nil, errors.Join(dialErr, c.closeConnections())
		}
		if cfg.MaxInFlightPerPool > 0 {
			p.slots = make(chan struct{}, cfg.MaxInFlightPerPool)
		}
		p.breaker = newPoolCircuit(name, cfg.PoolBreaker, o, logger, m)
		c.pools[name] = p
	}
	if reg != nil {
		if err := reg.Register(m.registry); err != nil {
			return nil, errors.Join(fmt.Errorf("scriptclient: 注册指标: %w", err), c.closeConnections())
		}
	}
	c.start(ctx)
	return c, nil
}

func dialPool(name string, target grpcx.ClientConfig, ts grpcx.TokenSource, o options) (*pool, error) {
	target.MaxAttempts = 1
	// 即使解析器下发了 retryPolicy，也不能把可能导致服务进程退出的输入重放到另一个副本。
	o.dial = append(o.dial, grpc.WithDisableRetry(), grpc.WithStatsHandler(rpcEvents{}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(17<<20)))
	conn, err := grpcx.Dial(target, ts, o.dial...)
	if err != nil {
		return nil, fmt.Errorf("scriptclient: 连接池 %q: %w", name, err)
	}
	return &pool{name: name, conn: conn, rpc: scriptv1.NewInternalServiceClient(conn)}, nil
}

func (c *Client) start(parent context.Context) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	var workers errgroup.Group
	for _, p := range c.pools {
		workers.Go(func() error {
			p.breaker.watch(ctx, grpc_health_v1.NewHealthClient(p.conn))
			return nil
		})
	}
	c.stop = sync.OnceValue(func() error {
		c.closed.Store(true)
		cancel()
		return errors.Join(c.closeConnections(), workers.Wait())
	})
}

func (c *Client) closeConnections() error {
	var errs []error
	for _, p := range c.pools {
		if err := p.conn.Close(); err != nil {
			errs = append(errs, fmt.Errorf("scriptclient: 关闭池 %q: %w", p.name, err))
		}
	}
	return errors.Join(errs...)
}

// Close 停止探测并关闭所有连接，可并发、重复调用。
func (c *Client) Close(context.Context) error {
	return c.stop()
}

// Pool 返回指定租户的脚本池名。
func (c *Client) Pool(tenantID uuid.UUID) string {
	return c.route.pool(tenantID)
}

// PoolAvailable 报告该池的熔断是否关闭。未知池和已关闭的客户端返回 false。
func (c *Client) PoolAvailable(name string) bool {
	p := c.pools[name]
	return p != nil && !c.closed.Load() && p.breaker.available()
}
