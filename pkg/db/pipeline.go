package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"gorm.io/gorm"
)

// setPipelineScopeSQL 在设置租户与平台模式的同时让本事务固定使用通用计划：管道化事务只执行按主键或唯一键定位的
// 短语句，分区表上每次重新规划的开销远大于执行本身，而规划器会因分区裁剪偏向重新规划。
const setPipelineScopeSQL = "SELECT set_config('" + SettingTenantID + "', $1, true), set_config('" +
	SettingBypassRLS + "', $2, true), set_config('plan_cache_mode', 'force_generic_plan', true)"

// 管道化事务的错误。
var (
	errPipelineQuery = errors.New("db: 管道化事务的写入句柄不支持查询，请使用 Pipeline.QueryRow")
	errPipelinePool  = errors.New("db: 管道化事务需要由 Open 创建的连接池")
	errCommitUnknown = errors.New("db: 提交结果未知")
)

// IsCommitUnknown 判断 InPipeline 返回的错误是否表示提交结果未知：COMMIT 已经发出，但在收到结果前连接中断或
// ctx 结束，事务可能已经提交。其余错误都表示事务没有提交。
func IsCommitUnknown(err error) bool { return errors.Is(err, errCommitUnknown) }

// Row 是单行查询结果；没有行时 Scan 返回的错误满足 errors.Is(err, sql.ErrNoRows)。
type Row interface{ Scan(dest ...any) error }

// Pipeline 是 InPipeline 开启的事务。写入语句先在本地排队，与下一次 QueryRow 或 COMMIT 在同一次网络往返中发出。
// 只能由 fn 所在的 goroutine 使用。
type Pipeline struct {
	pool  *pgxpool.Pool
	conn  *pgxpool.Conn // 第一次发送时才借出
	batch *pgx.Batch
	gdb   *gorm.DB
}

// InPipeline 在事务中执行 fn，并把语句合并到尽量少的网络往返：BEGIN 与租户上下文随第一次 QueryRow 发出，
// 排队的写入随下一次 QueryRow 或 COMMIT 发出。「锁定一行、计算、写回」因此只需两次往返，只有写入时只需一次；
// 连接在第一次发送时才借出，fn 在此之前的计算不占用连接。
//
//   - 适用于高频的短事务，且语句都按主键或唯一键定位（事务固定使用通用计划，见 setPipelineScopeSQL）。
//   - 租户与平台模式的规则同 InTx；不加入 ctx 中已有的事务，也不会被 fn 中的 InTx 加入。
//   - 写入语句的错误在发送时才返回，影响行数不可用：需要据此决策时，先用 QueryRow 锁定目标行。
//   - 不自动重试。IsCommitUnknown 区分提交结果未知与确定没有提交。
func (d *DB) InPipeline(ctx context.Context, fn func(ctx context.Context, p *Pipeline) error) error {
	return d.pipeline(ctx, "BEGIN", func(p *Pipeline) error {
		if err := fn(ctx, p); err != nil {
			return errors.Join(err, p.rollback(ctx))
		}
		return p.commit(ctx)
	})
}

// ReadRow 在一次网络往返内以只读事务读取一行，规则同 InPipeline；没有行时返回 scan 的错误。
func (d *DB) ReadRow(ctx context.Context, scan func(Row) error, query string, args ...any) error {
	return d.pipeline(ctx, "BEGIN READ ONLY", func(p *Pipeline) error {
		if err := p.queue(query, args); err != nil {
			return err
		}
		row := p.batch.Len() - 1
		p.batch.Queue("COMMIT")
		return p.send(ctx, row, scanRow(scan))
	})
}

// pipeline 解析数据范围、准备 BEGIN 与租户上下文后执行 run，并记录事务指标。
func (d *DB) pipeline(ctx context.Context, begin string, run func(*Pipeline) error) error {
	sc, err := d.resolveScope(ctx, false)
	if err != nil {
		return err
	}
	if d.pool == nil {
		return errPipelinePool
	}
	start := d.clock.Now()
	bypass := "off"
	if sc.platform {
		d.metrics.platformTx.Inc()
		bypass = "on"
	}
	p := &Pipeline{pool: d.pool, batch: &pgx.Batch{}}
	p.batch.Queue(begin)
	p.batch.Queue(setPipelineScopeSQL, sc.tenant, bypass)
	p.gdb = d.gdb.Session(&gorm.Session{NewDB: true, Context: ctx})
	p.gdb.Statement.ConnPool = queue{p}
	// 事务没有正常结束的连接（包括 fn 发生 panic）在归还时由 pgxpool 关闭，服务端随之回滚。
	defer func() {
		if p.conn != nil {
			p.conn.Release()
		}
	}()
	err = run(p)
	d.metrics.observeTx(ctx, err, d.clock.Since(start))
	return err
}

// Writes 返回写入句柄：经它执行的 Exec 只排队，不立即发送。查询语句返回错误。
func (p *Pipeline) Writes(ctx context.Context) *gorm.DB { return p.gdb.WithContext(ctx) }

// QueryRow 发送已排队的语句与本查询，并用 scan 读取一行。query 使用 GORM 占位符 ?。
func (p *Pipeline) QueryRow(ctx context.Context, scan func(Row) error, query string, args ...any) error {
	if err := p.queue(query, args); err != nil {
		return err
	}
	return p.send(ctx, p.batch.Len()-1, scanRow(scan))
}

// Query 发送已排队的语句与本查询，并对每一行调用一次 scan。
func (p *Pipeline) Query(ctx context.Context, scan func(Row) error, query string, args ...any) error {
	if err := p.queue(query, args); err != nil {
		return err
	}
	return p.send(ctx, p.batch.Len()-1, func(results pgx.BatchResults) error {
		rows, err := results.Query()
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			if err := scan(rows); err != nil {
				return err
			}
		}
		return rows.Err()
	})
}

// Keep 执行只排队写入的 fn。fn 返回错误时丢弃它排队的写入并返回该错误，之前排队的写入不受影响。
func (p *Pipeline) Keep(fn func() error) error {
	batch, n := p.batch, p.batch.Len()
	err := fn()
	if err != nil && batch == p.batch {
		batch.QueuedQueries = batch.QueuedQueries[:n]
	}
	return err
}

func scanRow(scan func(Row) error) func(pgx.BatchResults) error {
	return func(results pgx.BatchResults) error { return scan(results.QueryRow()) }
}

// queue 把 GORM 占位符转换为 PostgreSQL 占位符后加入批次。
func (p *Pipeline) queue(query string, args []any) error {
	tx := p.gdb.Raw(query, args...)
	if tx.Error != nil {
		return tx.Error
	}
	p.batch.Queue(tx.Statement.SQL.String(), tx.Statement.Vars...)
	return nil
}

// send 在一次往返中发送批次并依次读取结果，下标为 at 的查询交给 read，at 为负表示没有查询。
// read 失败（如没有行）不影响其余语句，读完后返回该错误。
func (p *Pipeline) send(ctx context.Context, at int, read func(pgx.BatchResults) error) error {
	if p.conn == nil {
		conn, err := p.pool.Acquire(ctx)
		if err != nil {
			return fmt.Errorf("db: 借出连接: %w", MapError(err))
		}
		p.conn = conn
	}
	n := p.batch.Len()
	results := p.conn.SendBatch(ctx, p.batch)
	p.batch = &pgx.Batch{}
	var readErr, execErr error
	for i := 0; i < n && execErr == nil; i++ {
		if i == at {
			readErr = read(results)
			continue
		}
		_, execErr = results.Exec()
	}
	if err := results.Close(); execErr == nil {
		execErr = err
	}
	if readErr != nil {
		return readErr
	}
	return execErr
}

// commit 发送排队的写入与 COMMIT。
func (p *Pipeline) commit(ctx context.Context) error {
	p.batch.Queue("COMMIT")
	err := p.send(ctx, -1, nil)
	if err == nil {
		return nil
	}
	// 连接仍然可用说明服务端已给出结果；没有借到连接或没有写出任何字节时 COMMIT 不可能执行。
	unknown := p.conn != nil && p.conn.Conn().IsClosed() && !pgconn.SafeToRetry(err)
	err = fmt.Errorf("db: 提交管道化事务: %w", MapError(err))
	if unknown {
		return errors.Join(errCommitUnknown, err)
	}
	return errors.Join(err, p.rollback(ctx))
}

// rollback 结束没有提交的事务，使连接可以复用。没有发送过语句、连接已关闭或事务已结束时无需处理。
func (p *Pipeline) rollback(ctx context.Context) error {
	if p.conn == nil || p.conn.Conn().IsClosed() || p.conn.Conn().PgConn().TxStatus() == 'I' {
		return nil
	}
	if _, err := p.conn.Exec(ctx, "ROLLBACK"); err != nil && ctx.Err() == nil {
		return fmt.Errorf("db: 回滚事务: %w", err)
	}
	return nil
}

// queue 是把写入语句加入批次的 GORM 连接。
type queue struct{ p *Pipeline }

// ExecContext 只排队。影响行数在发送前未知，RowsAffected 返回错误（GORM 据此记为 0）。
func (q queue) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	q.p.batch.Queue(query, args...)
	return driver.ResultNoRows, nil
}

// PrepareContext 不受支持。
func (queue) PrepareContext(context.Context, string) (*sql.Stmt, error) { return nil, errPipelineQuery }

// QueryContext 不受支持。
func (queue) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	return nil, errPipelineQuery
}

// QueryRowContext 不受支持，错误由返回值的 Scan 给出。
func (queue) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	d := sql.OpenDB(unsupported{})
	defer func() { _ = d.Close() }() // 从未建立连接
	return d.QueryRowContext(ctx, query, args...)
}

// unsupported 使 QueryRowContext 能返回带错误的 *sql.Row（database/sql 没有提供构造方法）。
type unsupported struct{}

func (unsupported) Connect(context.Context) (driver.Conn, error) { return nil, errPipelineQuery }

func (unsupported) Driver() driver.Driver { return nil }
