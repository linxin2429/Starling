// Package data 是 device 的数据层：实现 biz 定义的仓储与端口（PostgreSQL：经 pkg/db 的 GORM；outbox 事件与审计写入；
// 信封加密的 DEKStore；数据范围 SQL；产品目录与 iam 部门展开的适配；按租户的范围查询并发；业务指标）。驱动错误在本层翻译为
// biz 的领域错误（PG-47），不向上透传。
package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ServiceName 是 device 的服务名（ce-source /iot/device、subject 第 2 段、审计 source、DEK 写入者）。
const ServiceName = biz.ServiceName

// Data 持有一个连接池（业务池、查询池或内部池）与公共依赖，绑定在它上面的仓储共享。仓储只能加入同一个池的事务：
// 查询池的仓储须在 queryTx 的事务内调用，内部池同理（设计第 12 节的连接预算）。
type Data struct {
	db    *db.DB
	clock clock.Clock
	ids   biz.IDGenerator
}

// New 创建数据层；pool 为该数据层使用的连接池（device_app）。
func New(pool *db.DB, clk clock.Clock, ids biz.IDGenerator) *Data {
	return &Data{db: pool, clock: clk, ids: ids}
}

// DB 返回连接池。
func (d *Data) DB() *db.DB { return d.db }

// conn 返回已绑定 ctx 的 *gorm.DB（自动加入 ctx 中属于本连接池的事务）。
func (d *Data) conn(ctx context.Context) *gorm.DB { return d.db.Conn(ctx) }

// now 返回当前时间（UTC，PG-14）。
func (d *Data) now() time.Time { return d.clock.Now().UTC() }

// errNotInTx 表示应在事务内调用的方法在事务外被调用（编程错误）。
var errNotInTx = errors.New("device: 必须在 Transactor 的事务内调用")

// tx 返回 ctx 中属于本连接池的事务；不在事务内时返回 errNotInTx。
func (d *Data) tx(ctx context.Context) (*gorm.DB, error) {
	tx, ok := d.db.Tx(ctx)
	if !ok {
		return nil, errNotInTx
	}
	return tx, nil
}

// setStatementTimeoutSQL 在事务内设置语句超时（set_config 第三个参数 true 等价于 SET LOCAL，PgBouncer 事务池下可用，PG-67）。
const setStatementTimeoutSQL = "SELECT set_config('statement_timeout', ?, true)"

// Transactor 实现 biz.Transactor（pkg/db.InTx + WithTenant）。
type Transactor struct {
	db *db.DB
	// statementTimeout 大于 0 时，每个事务开始时以 SET LOCAL 语义设置语句超时（查询池，设计第 12 节）。
	statementTimeout time.Duration
}

var _ biz.Transactor = (*Transactor)(nil)

// NewTransactor 创建绑定 d 的连接池的事务入口，语句超时沿用连接池的设置。
func NewTransactor(d *Data) *Transactor { return &Transactor{db: d.db} }

// NewQueryTransactor 创建查询池的事务入口：每个事务开始时把语句超时设为 statementTimeout（query.statement_timeout）。
// 查询池与业务池同一账号，不能用 ALTER ROLE 区分；经 PgBouncer 事务池时启动参数也不可靠，因此在事务内设置。
func NewQueryTransactor(d *Data, statementTimeout time.Duration) *Transactor {
	return &Transactor{db: d.db, statementTimeout: statementTimeout}
}

// InTx 实现 biz.Transactor。
func (t *Transactor) InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error {
	for range 3 {
		err := t.db.InTx(db.WithTenant(ctx, tenantID.String()), t.withTimeout(fn))
		if !errors.Is(err, errMembershipChanged) {
			return err
		}
	}
	return biz.ErrConflict.WithCause(errMembershipChanged)
}

// InReadOnly 实现 biz.Transactor：READ COMMITTED 只读事务。
func (t *Transactor) InReadOnly(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error {
	return t.db.InTx(db.WithTenant(ctx, tenantID.String()), t.withTimeout(fn), db.ReadOnly())
}

// InSnapshot 实现 biz.Transactor：REPEATABLE READ 只读事务。
func (t *Transactor) InSnapshot(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error {
	return t.db.InTx(db.WithTenant(ctx, tenantID.String()), t.withTimeout(fn), db.ReadOnly(),
		db.WithIsolation(db.RepeatableRead))
}

// withTimeout 在配置了语句超时时，先在事务内设置超时再执行 fn。
func (t *Transactor) withTimeout(fn func(ctx context.Context) error) func(ctx context.Context) error {
	if t.statementTimeout <= 0 {
		return fn
	}
	value := fmt.Sprintf("%dms", t.statementTimeout.Milliseconds())
	return func(ctx context.Context) error {
		if err := t.db.Conn(ctx).Exec(setStatementTimeoutSQL, value).Error; err != nil {
			return wrap("设置查询池语句超时", err)
		}
		return fn(ctx)
	}
}

// isNotFound 判断是否为「查询无结果」（Take / First 的 gorm.ErrRecordNotFound）。
func isNotFound(err error) bool { return errors.Is(err, gorm.ErrRecordNotFound) }

// wrap 包装驱动错误：保留领域错误，其余映射为 errorx 后加上操作说明。
func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", op, db.MapError(err))
}
