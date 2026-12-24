package tdx

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Reader 是 data-api 与非生产核对工具使用的只读句柄。它只持有查询和探测连接池，不提供 SQL 透传。
type Reader struct{ *queryEngine }

// Querier 是 QueryRows 的查询通道。由 *Reader 和 *Client 实现，后者供 writer 在写入前查询与回填。
type Querier interface {
	SuperTableColumns(ctx context.Context, db, stable string) ([]string, error)
	SuperTableColumnsWithDone(ctx context.Context, db, stable string) ([]string, <-chan struct{}, error)
	ServerStatus(ctx context.Context) error
	ServerStatusWithDone(ctx context.Context) (<-chan struct{}, error)
	engine() *queryEngine
}

// queryEngine 不持有写连接或写入配置，避免 Reader 意外获得 Client 的管理能力。
type queryEngine struct {
	db      *sql.DB
	probe   *sql.DB
	clock   clock.Clock
	tracer  trace.Tracer
	metrics *clientMetrics
	probing atomic.Bool

	mu      sync.Mutex // 串行化启动异步任务与关闭，保证关闭后不再向 workers 添加任务。
	stopped bool
	workers sync.WaitGroup
}

func (e *queryEngine) engine() *queryEngine { return e }

// OpenReader 创建只读句柄。只接受独立的 iot_reader 账号（TD-48），仍须部署专用 taosAdapter（TD-55）。
func OpenReader(ctx context.Context, cfg Config, deps Deps, opts ...Option) (*Reader, error) {
	if cfg.User != ReaderAccount {
		return nil, errorx.PermissionDenied("TDENGINE_READER_REQUIRED", "只读连接必须使用 iot_reader 账号")
	}
	engine, err := openEngine(ctx, cfg, deps, opts...)
	if err != nil {
		return nil, err
	}
	return &Reader{queryEngine: engine}, nil
}

// Close 关闭连接池并等待异步查询、探测结束。不要在 QueryRows 的 scan 回调中调用。
func (r *Reader) Close() error { return r.close() }

func (e *queryEngine) close() error {
	e.mu.Lock()
	e.stopped = true
	e.mu.Unlock()
	err := errors.Join(e.db.Close(), e.probe.Close())
	e.workers.Wait()
	return err
}

// QueryRows 执行受限查询；每行调用一次 scan，回调只读取当前行，不调用 Next 或 Close。
// 若调用超时或取消则立即返回 ctx.Err()。此时驱动与 scan 可能仍在运行，回调不得修改调用方共享的结果。
// 第二个返回值在驱动与扫描工作真正结束时关闭，调用方应在此后才归还查询名额（TD-47）。
// 查询由句柄持有，Close 等待全部在途任务退出，最迟受驱动的握手、请求和重连时限约束。
func QueryRows[T any](ctx context.Context, c Querier, q *Query, scan func(*sql.Rows) (T, error)) (
	[]T, <-chan struct{}, error,
) {
	if q == nil || scan == nil || c == nil {
		return nil, completed(), ErrInvalidQuery.WithMessage("查询通道、条件和扫描函数均不能为空")
	}
	stmt, err := q.Build()
	if err != nil {
		return nil, completed(), err
	}
	// 启动异步查询前完成构造，调用者收到超时后即可安全复用 Query。
	return c.engine().collect(ctx, q.Kind(), stmt, scan)
}

func (e *queryEngine) collect[T any](
	ctx context.Context, kind QueryKind, stmt string, scan func(*sql.Rows) (T, error),
) ([]T, <-chan struct{}, error) {
	return e.run(ctx, func() ([]T, error) {
		var result []T
		err := e.queryRows(ctx, kind, stmt, func(rows *sql.Rows) error {
			for rows.Next() {
				value, err := scan(rows)
				if err != nil {
					return err
				}
				result = append(result, value)
			}
			return rows.Err()
		})
		if err != nil {
			return nil, err
		}
		return result, nil
	})
}

// completed 为没有进入驱动的请求提供同样的完成通知。
func completed() <-chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

// run 隔离无法被 ctx 中断的驱动调用。超时分支不访问仍由工作协程持有的结果。
func (e *queryEngine) run[T any](ctx context.Context, fn func() (T, error)) (T, <-chan struct{}, error) {
	var zero, result T
	var err error
	e.mu.Lock()
	if e.stopped {
		e.mu.Unlock()
		return zero, completed(), ErrClosed
	}
	done := make(chan struct{})
	e.workers.Go(func() {
		defer close(done)
		// 独立协程中的回调异常不经过调用方的 RPC 恢复拦截器，不能泄露行数据。
		defer func() {
			if recover() != nil {
				err = errInternal.WithMessage("TDengine 查询异常")
			}
		}()
		result, err = fn()
	})
	e.mu.Unlock()
	select {
	case <-ctx.Done():
		return zero, done, ctx.Err()
	case <-done:
		return result, done, err
	}
}

// ServerStatus 使用独立的单连接池检查 TDengine。它反映可达性，不能替代实际写入的结果。
// ctx 到期时立即返回，上一轮仍在驱动中时直接返回 ErrUnavailable；Close 等待在途探测结束。
func (e *queryEngine) ServerStatus(ctx context.Context) error {
	_, err := e.ServerStatusWithDone(ctx)
	return err
}

// ServerStatusWithDone 与 ServerStatus 检查相同，额外返回本次探测实际结束的通知。
// 上次仍在执行时，本次不占用探测连接，返回的通知已关闭。
func (e *queryEngine) ServerStatusWithDone(ctx context.Context) (<-chan struct{}, error) {
	if !e.probing.CompareAndSwap(false, true) {
		return completed(), ErrUnavailable.WithMessage("上一次 TDengine 探测尚未结束")
	}
	_, done, err := e.run(ctx, func() (struct{}, error) {
		defer e.probing.Store(false)
		var status int
		if err := e.probe.QueryRowContext(ctx, "SELECT SERVER_STATUS()").Scan(&status); err != nil {
			return struct{}{}, wrapQueryError("探测 TDengine", err)
		}
		if status != 1 {
			return struct{}{}, ErrUnavailable
		}
		return struct{}{}, nil
	})
	if errors.Is(err, ErrClosed) {
		e.probing.Store(false)
	}
	return done, err
}

// SuperTableColumns 按列号返回超级表的实际数据列名（不含标签）。只使用 SELECT，兼容专用查询端点。
// 查不到超级表时返回空列表。元数据查询同样受 ctx 截止时间控制，由 Close 等待结束。
func (e *queryEngine) SuperTableColumns(ctx context.Context, db, stable string) ([]string, error) {
	names, _, err := e.SuperTableColumnsWithDone(ctx, db, stable)
	return names, err
}

// SuperTableColumnsWithDone 与 SuperTableColumns 读取相同，额外返回驱动实际结束的通知，供调用方释放名额。
func (e *queryEngine) SuperTableColumnsWithDone(
	ctx context.Context, db, stable string,
) ([]string, <-chan struct{}, error) {
	if err := ValidateIdent(db); err != nil {
		return nil, completed(), err
	}
	if err := ValidateIdent(stable); err != nil {
		return nil, completed(), err
	}
	stmt := "SELECT col_name FROM information_schema.ins_columns WHERE db_name = " + quoteString(db) +
		" AND table_name = " + quoteString(stable) + " AND table_type = 'SUPER_TABLE' ORDER BY col_id"
	return e.collect(ctx, QueryMeta, stmt, scanName)
}

// SuperTables 返回库内全部超级表名，不校验结果的名称格式，以便核对不符合平台命名规则的表（ADR-0046）。
func (c *Client) SuperTables(ctx context.Context, db string) ([]string, error) {
	if err := ValidateIdent(db); err != nil {
		return nil, err
	}
	stmt := "SELECT stable_name FROM information_schema.ins_stables WHERE db_name = " +
		quoteString(db) + " ORDER BY stable_name"
	names, _, err := c.collect(ctx, QueryMeta, stmt, scanName)
	return names, err
}

func scanName(rows *sql.Rows) (string, error) {
	var name string
	err := rows.Scan(&name)
	return name, err
}
