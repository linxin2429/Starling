package lro

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
)

// Transactor 在租户事务中执行 fn（应用账号，RLS 按 tenantID 生效）。fn 返回错误或提交失败时回滚并返回错误。
type Transactor interface {
	InTx(ctx context.Context, tenantID uuid.UUID, fn func(ctx context.Context, tx *gorm.DB) error) error
}

// PlatformLister 以平台账号在只读事务中执行 fn（db.AsPlatform，跨租户可见），供 Cleaner 列出待清理的任务。
type PlatformLister interface {
	InReadOnly(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error
}

// errNoTx 表示 pkg/db 的事务未进入 ctx（不应发生）。
var errNoTx = errors.New("lro: ctx 中没有本连接池的事务")

// NewTransactor 返回基于业务连接池（<svc>_app）的 Transactor：pool.InTx + db.WithTenant。fn 的 ctx 中带有该事务，
// 服务在钩子与步骤中经 ctx 使用自己的仓储，与任务行同事务提交。
func NewTransactor(pool *db.DB) Transactor { return dbTransactor{pool: pool} }

type dbTransactor struct{ pool *db.DB }

func (d dbTransactor) InTx(ctx context.Context, tenantID uuid.UUID, fn func(context.Context, *gorm.DB) error) error {
	return d.pool.InTx(db.WithTenant(ctx, tenantID.String()), func(ctx context.Context) error {
		tx, ok := d.pool.Tx(ctx)
		if !ok {
			return errNoTx
		}
		return fn(ctx, tx)
	})
}

// NewPlatformLister 返回基于平台连接池（<svc>_platform 账号且 AllowPlatform）的 PlatformLister。
// 任务表的平台策略只授予 SELECT，平台账号不能改写任务（SchemaUp）。
func NewPlatformLister(pool *db.DB) PlatformLister { return dbPlatform{pool: pool} }

type dbPlatform struct{ pool *db.DB }

func (d dbPlatform) InReadOnly(ctx context.Context, fn func(context.Context, *gorm.DB) error) error {
	return d.pool.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		tx, ok := d.pool.Tx(ctx)
		if !ok {
			return errNoTx
		}
		return fn(ctx, tx)
	}, db.ReadOnly())
}
