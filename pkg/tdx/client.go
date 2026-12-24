// Package tdx 是平台访问 TDengine 的唯一入口（TD-01、TD-03），只使用 driver-go 的纯 Go WebSocket 实现，
// 可以在 CGO_ENABLED=0 下编译。
//
// Client 经 taosAdapter（6041）访问读写通道，Reader 只持有查询通道（ADR-0046）：
//
//   - 查询与 DDL：taosWS（database/sql）连接池，状态探测使用独立连接，Reader 不暴露 DB 与 DDL；
//   - 写入：按库划分的 ws/unified 写会话池，每个会话缓存已 prepare 的 STMT2 语句，见 WriteBatch。
//
// 两类连接都配置全部 taosAdapter 端点并开启自动重连，由驱动做端点故障切换（TD-37）；连接时区固定为 UTC（TD-45）。
// 驱动的 ? 参数插值不转义字符串，因此本包从不使用插值：DDL 与查询语句中的标识符经 ValidateIdent 校验后加反引号，
// 字面量由本包生成（ID 校验为 32 位十六进制，其他字符串统一转义）；写入一律使用 STMT2 参数绑定（TD-33）。
//
// 规范见 docs/standards/database-tdengine.md，技术验证结论见 ADR-0019。
package tdx

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/taosdata/driver-go/v3/taosWS"
	"github.com/taosdata/driver-go/v3/ws/unified"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/health"
)

// instrumentationName 是本包的 OpenTelemetry instrumentation 名称。
const instrumentationName = "github.com/linxin2429/Starling/pkg/tdx"

// ErrClosed 表示客户端已关闭。
var ErrClosed = errors.New("tdx: 客户端已关闭")

// Deps 是 Client 的外部依赖，零值字段取默认实现。
type Deps struct {
	// Registerer 用于注册 iot_tdx_* 指标；nil 表示不注册（指标仍会记录但不导出）。
	Registerer prometheus.Registerer
	// Clock 用于计时与重试退避；nil 表示系统时钟。
	Clock clock.Clock
	// TracerProvider 用于创建 span；nil 表示全局 TracerProvider（由 otelx.Setup 设置）。
	TracerProvider trace.TracerProvider
}

// Client 是 TDengine 客户端，并发安全。
type Client struct {
	*queryEngine
	cfg  Config
	dial dialFunc

	mu     sync.Mutex
	pools  map[string]*writePool
	closed bool
}

type openSettings struct{ lazy bool }

// Option 定制 Open 与 OpenReader。
type Option func(*openSettings)

// WithLazyConnect 只校验配置并建立连接池，首次查询、探测或写入时才拨号。
// 供依赖 TDengine 熔断与恢复机制的服务使用。管理工具使用默认的启动连通性检查。
func WithLazyConnect() Option {
	return func(o *openSettings) { o.lazy = true }
}

// Open 创建客户端，默认检查连通性。cfg 必须通过 Validate。
func Open(ctx context.Context, cfg Config, deps Deps, opts ...Option) (*Client, error) {
	engine, err := openEngine(ctx, cfg, deps, opts...)
	if err != nil {
		return nil, err
	}
	return newClient(cfg, engine, unifiedDialer(cfg)), nil
}

func newClient(cfg Config, engine *queryEngine, dial dialFunc) *Client {
	return &Client{queryEngine: engine, cfg: cfg, dial: dial, pools: make(map[string]*writePool)}
}

func openEngine(ctx context.Context, cfg Config, deps Deps, opts ...Option) (*queryEngine, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	connector, err := taosWS.NewConnector(unifiedConfig(cfg, ""))
	if err != nil {
		return nil, fmt.Errorf("tdx: 创建查询连接器失败: %w", err)
	}
	engine, err := newQueryEngine(cfg, deps, connector)
	if err != nil {
		return nil, err
	}
	var settings openSettings
	for _, opt := range opts {
		opt(&settings)
	}
	if !settings.lazy {
		if err := engine.db.PingContext(ctx); err != nil {
			return nil, errors.Join(wrapDomain("连接 TDengine", err), engine.close())
		}
	}
	return engine, nil
}

func newQueryEngine(cfg Config, deps Deps, connector driver.Connector) (*queryEngine, error) {
	m, err := newClientMetrics(deps.Registerer)
	if err != nil {
		return nil, err
	}
	clk := deps.Clock
	if clk == nil {
		clk = clock.Real()
	}
	tp := deps.TracerProvider
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)
	probe := sql.OpenDB(connector)
	probe.SetMaxOpenConns(1)
	probe.SetMaxIdleConns(1)
	probe.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	probe.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)
	return &queryEngine{
		db: db, probe: probe,
		clock: clk, tracer: tp.Tracer(instrumentationName), metrics: m,
	}, nil
}

// unifiedConfig 把 Config 转换为驱动配置；db 非空时作为连接的默认库（STMT2 写入要求连接带库）。
func unifiedConfig(cfg Config, db string) *unified.Config {
	uc := unified.NewConfig(cfg.endpointURLs())
	uc.User = cfg.User
	uc.Passwd = cfg.Password
	uc.DbName = db
	uc.ReadTimeout = cfg.ReadTimeout
	uc.WriteTimeout = cfg.WriteTimeout
	uc.AutoReconnect = true
	uc.ReconnectRetryCount = cfg.ReconnectRetries
	uc.ReconnectIntervalMs = int(cfg.ReconnectInterval / time.Millisecond)
	uc.EnableCompression = cfg.Compression
	uc.Timezone = time.UTC
	// 关闭驱动的客户端插值：其实现不转义字符串，存在注入风险。本包不传 ? 参数。
	uc.InterpolateParams = false
	return uc
}

// DB 返回查询连接池（taosWS）。只用于本包未覆盖的只读查询；DDL 必须经本包的 schema 操作执行（TD-26）。
func (c *Client) DB() *sql.DB { return c.db }

// Checker 返回就绪检查项，名称为 tdengine。
func (c *Client) Checker() health.Checker {
	return health.Func("tdengine", func(ctx context.Context) error {
		if err := c.db.PingContext(ctx); err != nil {
			return wrapDomain("ping", err)
		}
		return nil
	})
}

// Close 关闭全部空闲写会话与查询、探测连接池，等待异步查询结束。进行中的写会话在归还时关闭。
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	pools := make([]*writePool, 0, len(c.pools))
	for _, p := range c.pools {
		pools = append(pools, p)
	}
	c.mu.Unlock()
	for _, p := range pools {
		p.close()
	}
	return c.close()
}

// pool 返回指定库的写会话池，不存在时创建。
func (c *Client) pool(db string) (*writePool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	p, ok := c.pools[db]
	if !ok {
		p = newWritePool(db, c.cfg.WriteConnsPerDB, c.cfg.MaxStmtsPerConn, c.dial)
		c.pools[db] = p
	}
	return p, nil
}
