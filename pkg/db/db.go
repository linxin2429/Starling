package db

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/health"
)

// Querier 是 sqlc（sql_package: pgx/v5）生成代码所需的 DBTX 接口；*DB 与 pgx.Tx 均实现该接口。
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource) (int64, error)
	SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults
}

// pgxPool 是 DB 使用的连接池能力，*pgxpool.Pool 实现该接口（单元测试可替换为假实现）。
type pgxPool interface {
	Querier
	BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error)
	Ping(ctx context.Context) error
	Close()
}

// DB 是 PostgreSQL 连接池的封装，并发安全。
//
// DB 实现 Querier：ctx 中存在由本 DB 开启的事务（InTx）时，语句在该事务内执行；否则直接使用连接池。
// 租户表的读写必须放在 InTx 内（PG-25），连接池直连只适用于平台级表与运维查询。
type DB struct {
	pool          pgxPool
	raw           *pgxpool.Pool
	name          string
	allowPlatform bool
	retry         retryPolicy
	clock         clock.Clock
	jitter        func(n int64) int64
	metrics       *dbMetrics
}

// retryPolicy 是事务冲突重试策略。
type retryPolicy struct {
	maxRetries int
	baseDelay  time.Duration
	maxDelay   time.Duration
}

type settings struct {
	name       string
	registerer prometheus.Registerer
	tracer     trace.TracerProvider
	clock      clock.Clock
}

// Option 定制 Open 的行为。
type Option func(*settings)

// WithName 指定连接池名称，用作指标标签 pool 与 span 属性；默认取 DSN 中的数据库名。
// 同一进程内有多个连接池（如 app 与 platform）时必须区分名称。
func WithName(name string) Option { return func(s *settings) { s.name = name } }

// WithRegisterer 把连接池与事务指标注册到 reg（通常为 app.Metrics()）；不指定则不导出指标。
func WithRegisterer(reg prometheus.Registerer) Option {
	return func(s *settings) { s.registerer = reg }
}

// WithTracerProvider 指定追踪器提供者；默认使用 otelx.Setup 设置的全局提供者。
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(s *settings) { s.tracer = tp }
}

// WithClock 注入时钟（事务重试退避与耗时统计使用）。
func WithClock(c clock.Clock) Option { return func(s *settings) { s.clock = c } }

// Open 按配置创建连接池。连接按需建立（MinConns 为 0 时不在 Open 中建连），
// 数据库是否可用由 Checker 反映到就绪检查，从而不强制依赖启动顺序。
func Open(ctx context.Context, cfg Config, opts ...Option) (*DB, error) {
	pc, err := cfg.poolConfig()
	if err != nil {
		return nil, err
	}
	s := settings{clock: clock.Real()}
	for _, o := range opts {
		o(&s)
	}
	if s.name == "" {
		s.name = pc.ConnConfig.Database
	}
	if s.tracer == nil {
		s.tracer = otel.GetTracerProvider()
	}
	pc.ConnConfig.Tracer = newTracer(s.tracer, s.name, pc.ConnConfig)
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("db: 创建连接池 %s: %w", s.name, MapError(err))
	}
	d := newDB(pool, s.name, cfg, s.clock)
	d.raw = pool
	if s.registerer != nil {
		if err := d.register(s.registerer, func() poolStat { return statOf(pool.Stat()) }); err != nil {
			pool.Close()
			return nil, err
		}
	}
	return d, nil
}

// newDB 构造 DB（不注册指标），供 Open 与单元测试使用。
func newDB(p pgxPool, name string, cfg Config, c clock.Clock) *DB {
	return &DB{
		pool:          p,
		name:          name,
		allowPlatform: cfg.AllowPlatform,
		retry: retryPolicy{
			maxRetries: cfg.TxMaxRetries, baseDelay: cfg.TxRetryBaseDelay, maxDelay: cfg.TxRetryMaxDelay,
		},
		clock:   c,
		jitter:  rand.Int64N,
		metrics: newDBMetrics(name),
	}
}

// Name 返回连接池名称。
func (d *DB) Name() string { return d.name }

// Pool 返回底层 pgxpool（Acquire、Stat 等高级用法）；绕过它执行的语句不受租户上下文保护。
func (d *DB) Pool() *pgxpool.Pool { return d.raw }

// Close 关闭连接池，等待借出的连接归还。
func (d *DB) Close() { d.pool.Close() }

// Ping 检查数据库是否可用。
func (d *DB) Ping(ctx context.Context) error {
	if err := d.pool.Ping(ctx); err != nil {
		return fmt.Errorf("db: ping %s: %w", d.name, MapError(err))
	}
	return nil
}

// Checker 返回就绪检查项，名称为 postgres:<连接池名>。
func (d *DB) Checker() health.Checker {
	return health.Func("postgres:"+d.name, d.Ping)
}

// conn 返回当前应使用的执行者：ctx 中有本 DB 的事务时返回事务，否则返回连接池。
func (d *DB) conn(ctx context.Context) Querier {
	if st, ok := txFor(ctx, d); ok {
		return st.tx
	}
	return d.pool
}

// Exec 执行不返回行的语句。
func (d *DB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return d.conn(ctx).Exec(ctx, sql, args...)
}

// Query 执行查询，调用方必须关闭返回的 Rows 并检查 Err。
func (d *DB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return d.conn(ctx).Query(ctx, sql, args...)
}

// QueryRow 执行最多返回一行的查询，没有结果时 Scan 返回 pgx.ErrNoRows。
func (d *DB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return d.conn(ctx).QueryRow(ctx, sql, args...)
}

// CopyFrom 使用 COPY 协议批量写入。
func (d *DB) CopyFrom(
	ctx context.Context, table pgx.Identifier, columns []string, src pgx.CopyFromSource,
) (int64, error) {
	return d.conn(ctx).CopyFrom(ctx, table, columns, src)
}

// SendBatch 批量发送语句，调用方必须关闭返回的 BatchResults。
func (d *DB) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return d.conn(ctx).SendBatch(ctx, b)
}

// Tx 返回 ctx 中由本 DB 的 InTx 开启的事务（供 outbox 等需要显式 pgx.Tx 的组件使用），
// 保证取到的事务与业务数据属于同一个库，从而同事务提交（PG-43）。
func (d *DB) Tx(ctx context.Context) (pgx.Tx, bool) {
	st, ok := txFor(ctx, d)
	if !ok {
		return nil, false
	}
	return st.tx, true
}

// TxFromContext 返回 ctx 中最内层由 InTx 开启的事务，不区分它属于哪个 DB。
//
// 同一调用链中可能并存多个 DB 的事务（如业务库与平台库），此时最内层的事务未必属于期望的库；
// 需要与某个库的业务数据同事务提交时（outbox、inbox 等）必须使用 (*DB).Tx。
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	st, ok := ctx.Value(txKey{}).(*txState)
	if !ok {
		return nil, false
	}
	return st.tx, true
}
