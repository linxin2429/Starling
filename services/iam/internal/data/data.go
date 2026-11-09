// Package data 是 iam 的数据层：实现 biz 定义的仓储与端口（PostgreSQL：经 pkg/db 的 GORM，模型见 models.go；
// Valkey 登录状态；outbox 事件与审计写入；信封加密的 DEKStore；平台目录加载与同步）。
// 驱动错误在本层翻译为 biz 的领域错误（PG-47），不向上透传。
package data

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/db"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// Data 持有 iam 的业务连接池与公共依赖，各仓储共享。
type Data struct {
	db    *db.DB
	clock clock.Clock
	ids   biz.IDGenerator
}

// New 创建数据层；pool 为运行时连接池（iam_app，经 PgBouncer）。
func New(pool *db.DB, clk clock.Clock, ids biz.IDGenerator) *Data {
	return &Data{db: pool, clock: clk, ids: ids}
}

// DB 返回业务连接池。
func (d *Data) DB() *db.DB { return d.db }

// conn 返回已绑定 ctx 的 *gorm.DB（自动加入 ctx 中的事务）。
func (d *Data) conn(ctx context.Context) *gorm.DB { return d.db.Conn(ctx) }

// now 返回当前时间（UTC，PG-14）。
func (d *Data) now() time.Time { return d.clock.Now().UTC() }

// Transactor 实现 biz.Transactor（pkg/db.InTx + WithTenant）。
type Transactor struct{ db *db.DB }

var _ biz.Transactor = (*Transactor)(nil)

// NewTransactor 创建事务入口。
func NewTransactor(d *Data) *Transactor { return &Transactor{db: d.db} }

// InTx 实现 biz.Transactor。
func (t *Transactor) InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error {
	return t.db.InTx(db.WithTenant(ctx, tenantID.String()), fn)
}

// InSnapshot 实现 biz.Transactor：REPEATABLE READ 只读事务。
func (t *Transactor) InSnapshot(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context) error) error {
	return t.db.InTx(db.WithTenant(ctx, tenantID.String()), fn, db.ReadOnly(), db.WithIsolation(db.RepeatableRead))
}

// maxListLimit 是平台任务单次列表查询的行数上限。
const maxListLimit = 10000

// errNotInTx 表示应在事务内调用的方法在事务外被调用（编程错误）。
var errNotInTx = errors.New("iam: 必须在 Transactor 的事务内调用")

// tx 返回 ctx 中属于业务连接池的事务。
func (d *Data) tx(ctx context.Context) (*gorm.DB, error) {
	tx, ok := d.db.Tx(ctx)
	if !ok {
		return nil, errNotInTx
	}
	return tx, nil
}

// toInt32 把 int 转换为 int32，超出范围时取边界值（调用方已校验取值范围，这里只防止溢出回绕）。
func toInt32(v int) int32 {
	switch {
	case v > math.MaxInt32:
		return math.MaxInt32
	case v < math.MinInt32:
		return math.MinInt32
	default:
		return int32(v)
	}
}

// toUint32 把数据库中的非负 int32 转换为 uint32，负数取 0。
func toUint32(v int32) uint32 {
	if v < 0 {
		return 0
	}
	return uint32(v)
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
