package data

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// FindNumeric 在有限的时间范围内将数字报文 ID 映射到最新的一条指令。
func (r *Repository) FindNumeric(ctx context.Context, k biz.Key, n int64, since time.Time) (uuid.UUID, error) {
	var id uuid.UUID
	err := r.tenant(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := tx.Raw(`SELECT id FROM command WHERE tenant_id=? AND device_id=? AND numeric_id=? AND created_at>=?
            ORDER BY created_at DESC,id DESC LIMIT 1`, k.TenantID, k.ID, n, since).Row().Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	}, db.ReadOnly())
	return id, err
}

// Superseded 检查较新属性设置是否已经或可能已到达设备。JSON 与透传产品使用相同判据。
func (r *Repository) Superseded(ctx context.Context, c biz.Command) (bool, error) {
	var exists bool
	err := r.tenant(ctx, c.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT EXISTS (SELECT 1 FROM command WHERE tenant_id=? AND device_id=?
            AND created_at>=? AND id>? AND method='thing.property.set'
            AND property_ids && string_to_array(?,',')
            AND (sent_at IS NOT NULL OR unconfirmed_at IS NOT NULL
OR delivered_at IS NOT NULL OR replied_at IS NOT NULL))`,
			c.TenantID, c.DeviceID, c.CreatedAt, c.ID, properties(&c)).Row().Scan(&exists)
	}, db.ReadOnly())
	return exists, err
}

// Queued 读取一轮待补发指令，含续批起点。
func (r *Repository) Queued(ctx context.Context, k biz.Key, start uuid.UUID, limit int) ([]biz.Command, error) {
	var rows []biz.Command
	err := r.tenant(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		query := tx.Raw(commandSelect+`WHERE tenant_id=? AND device_id=? AND state='queued'
            AND id>=? ORDER BY id LIMIT ?`, k.TenantID, k.ID, start, limit)
		var err error
		rows, err = collect(query, scanCommand)
		return err
	}, db.ReadOnly())
	return rows, err
}

// StaleMembers 核对队列成员，保留创建事务和排队事务之间的 CREATED 指令。
func (r *Repository) StaleMembers(ctx context.Context, k biz.Key, ids []uuid.UUID) ([]uuid.UUID, error) {
	var active []uuid.UUID
	err := r.tenant(ctx, k.TenantID, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw(`SELECT id FROM command WHERE tenant_id=? AND device_id=? AND id IN ?
            AND state IN ('created','queued') LIMIT ?`, k.TenantID, k.ID, ids, len(ids)).Scan(&active).Error
	}, db.ReadOnly())
	if err != nil {
		return nil, err
	}
	live := make(map[uuid.UUID]bool, len(active))
	for _, id := range active {
		live[id] = true
	}
	var stale []uuid.UUID
	for _, id := range ids {
		if !live[id] {
			stale = append(stale, id)
		}
	}
	return stale, nil
}

// 列名和比较运算符来自固定白名单。仅查询接口使用查询池，不加载待投递字节。
func listed(tx *gorm.DB, q biz.Query, broadcast bool) *gorm.DB {
	prefix := "SELECT " + commandCols + ",NULL::bytea FROM command"
	if broadcast {
		prefix = "SELECT " + broadcastCols + " FROM broadcast"
	}
	var stmt strings.Builder
	stmt.WriteString(prefix + " WHERE tenant_id=?")
	args := []any{q.TenantID}
	condition := func(expr string, value any) { stmt.WriteString(" AND " + expr + " ?"); args = append(args, value) }
	switch {
	case q.From.Before(q.RetainFrom):
		condition("created_at >=", q.RetainFrom)
	case q.ExcludeFrom:
		condition("created_at >", q.From)
	default:
		condition("created_at >=", q.From)
	}
	if q.IncludeUntil {
		condition("created_at <=", q.Until)
	} else {
		condition("created_at <", q.Until)
	}
	if q.ProductID != uuid.Nil {
		condition("product_id =", q.ProductID)
	}
	if q.DeviceID != uuid.Nil {
		condition("device_id =", q.DeviceID)
	}
	if q.Type != "" {
		condition("type =", q.Type)
	}
	if q.Mode != "" {
		condition("mode =", q.Mode)
	}
	if q.State != "" {
		condition("state =", q.State)
	}
	if q.BeforeID != uuid.Nil {
		stmt.WriteString(" AND (created_at,id)<(?,?)")
		args = append(args, q.Before, q.BeforeID)
	}
	stmt.WriteString(" ORDER BY created_at DESC,id DESC LIMIT ?")
	return tx.Raw(stmt.String(), append(args, q.Limit)...)
}

// List 查询指定范围内的一页指令。
func (r *Repository) List(ctx context.Context, q biz.Query) ([]biz.Command, error) {
	var rows []biz.Command
	err := r.query(ctx, q.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var err error
		rows, err = collect(listed(tx, q, false), scanCommand)
		return err
	})
	return rows, err
}

// ListBroadcasts 查询固定时间窗口内的一页广播。
func (r *Repository) ListBroadcasts(ctx context.Context, q biz.Query) ([]biz.Broadcast, error) {
	var rows []biz.Broadcast
	err := r.query(ctx, q.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var err error
		rows, err = collect(listed(tx, q, true), scanBroadcast)
		return err
	})
	return rows, err
}
