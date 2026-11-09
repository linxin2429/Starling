package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/schema"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/health"
)

// maxBatchSize 是 GORM 批量写入的单批行数上限（PG-41）。
const maxBatchSize = 1000

// DB 是 PostgreSQL 连接池与 GORM 的封装，并发安全。
//
// 数据层通过 Conn 取得已绑定 ctx 的 *gorm.DB：ctx 中存在由本 DB 开启的事务（InTx）时，语句在该事务内执行；
// 否则直接使用连接池。租户表的读写必须放在 InTx 内（PG-25），连接池直连只适用于平台级表与运维查询。
type DB struct {
	gdb           *gorm.DB
	sqlDB         *sql.DB
	pool          *pgxpool.Pool // 由 FromSQLDB 构造时为 nil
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

// WithClock 注入时钟（事务重试退避、耗时统计与 GORM 的 NowFunc 使用）。
func WithClock(c clock.Clock) Option { return func(s *settings) { s.clock = c } }

func applyOptions(opts []Option) settings {
	s := settings{clock: clock.Real()}
	for _, o := range opts {
		o(&s)
	}
	return s
}

// Open 按配置创建连接池并在其上打开 GORM（ADR-0029）。连接按需建立（MinConns 为 0 时不在 Open 中建连），
// 数据库是否可用由 Checker 反映到就绪检查，从而不强制依赖启动顺序。
func Open(ctx context.Context, cfg Config, opts ...Option) (*DB, error) {
	pc, err := cfg.poolConfig()
	if err != nil {
		return nil, err
	}
	s := applyOptions(opts)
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
	// OpenDBFromPool 把 *sql.DB 的空闲连接数设为 0，连接统一由 pgxpool 管理。
	d, err := newDB(stdlib.OpenDBFromPool(pool), s.name, cfg, s.clock)
	if err != nil {
		pool.Close()
		return nil, err
	}
	d.pool = pool
	if s.registerer != nil {
		if err := d.register(s.registerer, func() poolStat { return statOf(pool.Stat()) }); err != nil {
			d.Close()
			return nil, err
		}
	}
	return d, nil
}

// FromSQLDB 基于已打开的 *sql.DB（须为 PostgreSQL 驱动或测试替身，如 pkg/db/dbtest）创建 DB。
// 只使用 cfg 中的事务相关配置（AllowPlatform、TxMaxRetries 等）；不导出连接池指标，Close 时关闭 sqlDB。
// 名称默认为 sql。
func FromSQLDB(sqlDB *sql.DB, cfg Config, opts ...Option) (*DB, error) {
	if sqlDB == nil {
		return nil, errors.New("db: sqlDB 不能为空")
	}
	s := applyOptions(opts)
	if s.name == "" {
		s.name = "sql"
	}
	d, err := newDB(sqlDB, s.name, cfg, s.clock)
	if err != nil {
		return nil, err
	}
	if s.registerer != nil {
		if err := d.register(s.registerer, nil); err != nil {
			return nil, err
		}
	}
	return d, nil
}

// newGorm 按平台约定打开 GORM（ADR-0029 落地约定第 1 条）。
func newGorm(sqlDB *sql.DB, c clock.Clock) (*gorm.DB, error) {
	gdb, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{
		SkipDefaultTransaction: true,                                       // 事务只由 InTx 开启
		QueryFields:            true,                                       // SELECT 显式列出列名（PG-38）
		DisableAutomaticPing:   true,                                       // 连接按需建立
		NamingStrategy:         schema.NamingStrategy{SingularTable: true}, // 表名为单数（PG-08）
		Logger:                 logger.Discard,                             // 语句由 pgx 追踪器记录
		NowFunc:                func() time.Time { return c.Now().UTC() },  // PG-14、GO-80
		CreateBatchSize:        maxBatchSize,                               // PG-41
	})
	if err != nil {
		return nil, fmt.Errorf("db: 打开 GORM: %w", err)
	}
	return gdb, nil
}

// newDB 构造 DB（不注册指标），供 Open、FromSQLDB 与单元测试使用。
func newDB(sqlDB *sql.DB, name string, cfg Config, c clock.Clock) (*DB, error) {
	gdb, err := newGorm(sqlDB, c)
	if err != nil {
		return nil, errors.Join(err, sqlDB.Close())
	}
	return &DB{
		gdb:           gdb,
		sqlDB:         sqlDB,
		name:          name,
		allowPlatform: cfg.AllowPlatform,
		retry: retryPolicy{
			maxRetries: cfg.TxMaxRetries, baseDelay: cfg.TxRetryBaseDelay, maxDelay: cfg.TxRetryMaxDelay,
		},
		clock:   c,
		jitter:  rand.Int64N,
		metrics: newDBMetrics(name),
	}, nil
}

// Name 返回连接池名称。
func (d *DB) Name() string { return d.name }

// Close 关闭连接，等待借出的连接归还。
func (d *DB) Close() {
	_ = d.sqlDB.Close() // OpenDBFromPool 的 *sql.DB 关闭时不会返回错误；连接池随后关闭
	if d.pool != nil {
		d.pool.Close()
	}
}

// Ping 检查数据库是否可用。
func (d *DB) Ping(ctx context.Context) error {
	if err := d.sqlDB.PingContext(ctx); err != nil {
		return fmt.Errorf("db: ping %s: %w", d.name, MapError(err))
	}
	return nil
}

// Checker 返回就绪检查项，名称为 postgres:<连接池名>。
func (d *DB) Checker() health.Checker {
	return health.Func("postgres:"+d.name, d.Ping)
}

// Gorm 返回根 *gorm.DB（未绑定 ctx，也不加入 ctx 中的事务），供自行管理事务与 ctx 的基础组件使用
// （如 outbox Relay）。经它执行的语句不设置租户上下文，业务代码应使用 Conn 与 InTx。
func (d *DB) Gorm() *gorm.DB { return d.gdb }

// Conn 返回已绑定 ctx 的 *gorm.DB：ctx 中有本 DB 的事务时返回事务句柄，否则返回连接池。
// 每次调用都得到新的会话，链式条件不会在调用之间串扰。
func (d *DB) Conn(ctx context.Context) *gorm.DB {
	if st, ok := txFor(ctx, d); ok {
		return st.tx.WithContext(ctx)
	}
	return d.gdb.WithContext(ctx)
}

// Tx 返回 ctx 中由本 DB 的 InTx 开启的事务（已绑定 ctx，供 outbox 等需要显式事务的组件使用），
// 保证取到的事务与业务数据属于同一个库，从而同事务提交（PG-43）。
func (d *DB) Tx(ctx context.Context) (*gorm.DB, bool) {
	st, ok := txFor(ctx, d)
	if !ok {
		return nil, false
	}
	return st.tx.WithContext(ctx), true
}

// TxFromContext 返回 ctx 中最内层由 InTx 开启的事务（已绑定 ctx），不区分它属于哪个 DB。
//
// 同一调用链中可能并存多个 DB 的事务（如业务库与平台库），此时最内层的事务未必属于期望的库；
// 需要与某个库的业务数据同事务提交时（outbox、inbox 等）必须使用 (*DB).Tx。
func TxFromContext(ctx context.Context) (*gorm.DB, bool) {
	st, ok := ctx.Value(txKey{}).(*txState)
	if !ok {
		return nil, false
	}
	return st.tx.WithContext(ctx), true
}

// Array 把切片包装为单个 PostgreSQL 数组参数，用于 = ANY(?)、unnest(?) 等（ADR-0029 落地约定第 5 条）。
// GORM 会把切片参数展开为 (?, ?, …)，只适用于 IN ?；nil 或空切片得到空数组（不是 NULL）。
func Array[T any](elems []T) pgtype.Array[T] {
	// 必须给出维度：没有维度的 Array 会被 pgx 编码为 NULL。
	return pgtype.Array[T]{
		Elements: elems,
		Dims:     []pgtype.ArrayDimension{{Length: int32(min(len(elems), math.MaxInt32)), LowerBound: 1}},
		Valid:    true,
	}
}
