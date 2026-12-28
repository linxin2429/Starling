package biz

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Query 是已解析的查询与键集游标。时间窗口会在首页补齐并签入游标。
type Query struct {
	TenantID, DeviceID, ProductID uuid.UUID
	ProductKey                    string
	Type                          Kind
	Mode                          Mode
	State                         State
	From, Until, Before           time.Time
	RetainFrom                    time.Time // 每页重新计算的保留期下界，独立于游标中的绝对窗口。
	ExcludeFrom, IncludeUntil     bool
	BeforeID                      uuid.UUID
	Limit                         int
}

func (q *Query) bounds(now time.Time, retention time.Duration, restrict bool) error {
	if q.Until.IsZero() {
		q.Until = now
		q.IncludeUntil = true
	}
	if restrict {
		if q.From.IsZero() {
			q.From = q.Until.Add(-24 * time.Hour)
		}
		if q.Until.Sub(q.From) > 7*24*time.Hour {
			return errorx.InvalidField("filter", "未指定设备时查询时间范围不能超过 7 天")
		}
	}
	if q.From.After(q.Until) {
		return errorx.InvalidField("filter", "开始时间晚于结束时间")
	}
	q.RetainFrom = now.Add(-retention)
	if q.BeforeID == uuid.Nil && q.From.Before(q.RetainFrom) {
		q.From = q.RetainFrom
		q.ExcludeFrom = false
	}
	return nil
}

func (u *UseCase) visible(ctx context.Context, a actor, id uuid.UUID, replay bool) (Command, error) {
	read := u.Store.History
	if replay {
		read = u.Store.Get
	}
	c, err := read(ctx, Ref{TenantID: a.tenant, ID: id})
	if err != nil {
		return Command{}, err
	}
	if c.TenantID != a.tenant || c.CreatedAt.Before(u.Clock.Now().Add(-u.opts.Retention)) {
		return Command{}, ErrCommandNotFound.WithMetadata("command", "commands/"+id.String())
	}
	if a.DataScope != principal.ScopeAll {
		if _, err = u.Devices.Resolve(ctx, a.Principal, c.device()); err != nil {
			if !replay && errors.Is(err, ErrDeviceNotFound) {
				return Command{}, ErrCommandNotFound.WithMetadata("command", c.Name())
			}
			return Command{}, err
		}
	}
	return c, nil
}

// Get 按租户和设备可见性读取单条指令。
func (u *UseCase) Get(ctx context.Context, id uuid.UUID) (Command, error) {
	a, err := caller(ctx)
	if err != nil {
		return Command{}, err
	}
	return u.visible(ctx, a, id, false)
}

// List 按固定时间窗查询，第二个返回值是游标要保存的绝对窗口。
func (u *UseCase) List(ctx context.Context, q Query) ([]Command, Query, error) {
	a, err := caller(ctx)
	if err != nil {
		return nil, q, err
	}
	q.TenantID = a.tenant
	if a.DataScope != principal.ScopeAll && q.DeviceID == uuid.Nil {
		return nil, q, ErrDenied.WithMetadata("check", "data_scope")
	}
	release, err := u.listLimit.acquire(a.tenant)
	if err != nil {
		return nil, q, err
	}
	defer release()
	if q.DeviceID != uuid.Nil {
		_, err = u.Devices.Resolve(ctx, a.Principal, Key{TenantID: q.TenantID, ID: q.DeviceID})
		if err != nil {
			return nil, q, err
		}
	}
	if err := q.bounds(u.Clock.Now(), u.opts.Retention, q.DeviceID == uuid.Nil); err != nil {
		return nil, q, err
	}
	items, err := u.Store.List(ctx, q)
	return items, q, err
}

// Cancel 对不可见设备按指令不存在处理。只有事务提交后才触碰队列索引。
func (u *UseCase) Cancel(ctx context.Context, id uuid.UUID) (Command, error) {
	c, err := u.Get(ctx, id)
	if err != nil {
		return Command{}, err
	}
	current, err := u.Store.Change(ctx, c.Ref, func(m *Change) error { return m.Cancel(u.Clock.Now()) })
	if err == nil {
		u.dequeue(ctx, current)
	}
	return current, err
}
