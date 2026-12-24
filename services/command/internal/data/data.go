// Package data 实现指令的事务仓储、事件、会话、定时器和外部服务端口。
package data

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Pools 区分租户读写、列表查询及仅运行已登记任务的平台账号。
type Pools struct {
	App, Query, Platform *db.DB
	StatementTimeout     time.Duration
}

// Repository 用同一事务维护状态行、幂等键、定时器意图、审计与事件。
type Repository struct {
	pools  Pools
	clock  clock.Clock
	ids    idgen.Generator
	events *Events
}

var (
	_ biz.Store    = (*Repository)(nil)
	_ biz.Platform = (*Repository)(nil)
)

// NewRepository 绑定业务池、查询池与平台池。
func NewRepository(p Pools, clk clock.Clock, ids idgen.Generator, events *Events) *Repository {
	return &Repository{pools: p, clock: clk, ids: ids, events: events}
}

type (
	action  func(context.Context, *gorm.DB) error
	scanner interface{ Scan(...any) error }
)

const system = "system:command"

func actor(ctx context.Context) string {
	if p, ok := principal.From(ctx); ok && (p.Type == principal.TypeUser || p.Type == principal.TypeApp) {
		return p.Type.String() + ":" + p.ID
	}
	return system
}

func (r *Repository) tenant(ctx context.Context, id uuid.UUID, f action, opts ...db.TxOption) error {
	if id == uuid.Nil {
		return db.ErrInvalidTenant
	}
	pool := r.pools.App
	err := pool.InTx(db.WithTenant(ctx, id.String()), func(ctx context.Context) error {
		return f(ctx, pool.Conn(ctx))
	}, opts...)
	return translate(err)
}

func (r *Repository) query(ctx context.Context, id uuid.UUID, f action) error {
	if id == uuid.Nil {
		return db.ErrInvalidTenant
	}
	pool := r.pools.Query
	err := pool.InTx(db.WithTenant(ctx, id.String()), func(ctx context.Context) error {
		tx := pool.Conn(ctx)
		limit := fmt.Sprintf("%dms", r.pools.StatementTimeout.Milliseconds())
		if err := tx.Exec(`SELECT set_config('statement_timeout', ?, true)`, limit).Error; err != nil {
			return err
		}
		return f(ctx, tx)
	}, db.ReadOnly())
	return translate(err)
}

func (r *Repository) platform(ctx context.Context, f action, opts ...db.TxOption) error {
	pool := r.pools.Platform
	return translate(pool.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return f(ctx, pool.Conn(ctx))
	}, opts...))
}

func translate(err error) error {
	if errors.Is(err, biz.ErrDuplicate) {
		return err
	}
	if _, ok := errors.AsType[*biz.Deferred](err); ok {
		return err
	}
	return db.MapError(err)
}

func nullableTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

// collect 同时用于读业务表和平台扫描。事务内完整关闭 rows，不把连接传给调用者。
func collect[T any](tx *gorm.DB, scan func(scanner, *T) error) ([]T, error) {
	rows, err := tx.Rows()
	if err != nil {
		return nil, err
	}
	return scanRows(rows, scan)
}

func scanRows[T any](rows *sql.Rows, scan func(scanner, *T) error) (out []T, err error) {
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var item T
		if err := scan(rows, &item); err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}
