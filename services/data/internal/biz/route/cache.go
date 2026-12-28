package route

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Store 读写平台级档位表。Apply 需在持有行锁后再次执行 Next，换档审计与更新同事务。
type Store interface {
	List(ctx context.Context) ([]Storage, error)
	Apply(ctx context.Context, state State, catalog Catalog, now time.Time, delay time.Duration) (Storage, error)
}

// Source 在数据库事务外拉取全量租户（含停用）。
type Source interface {
	ListStates(ctx context.Context) ([]State, error)
}

// Options 是路由缓存的刷新策略。Source 为空时缓存只读。
type Options struct {
	Clock                               clock.Clock
	Catalog                             Catalog
	Source                              Source
	Refresh, Reconcile, ActivationDelay time.Duration
	Observe                             func(trigger string, err error)
	Unknown                             func()
}

// Cache 只在刷新成功时合并内存快照，PG 不可用期间保留旧路由。
type Cache struct {
	opts      Options
	store     Store
	mu        sync.RWMutex
	storage   map[uuid.UUID]Storage
	unknown   singleflight.Group
	refresh   singleflight.Group
	reconcile singleflight.Group
	last      map[uuid.UUID]time.Time
	updated   chan struct{}
}

// NewCache 创建空缓存，启动时主动刷新。
func NewCache(store Store, opts Options) *Cache {
	return &Cache{
		opts: opts, store: store, storage: make(map[uuid.UUID]Storage),
		last: make(map[uuid.UUID]time.Time), updated: make(chan struct{}, 1),
	}
}

func (c *Cache) find(id uuid.UUID) (Storage, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	r, ok := c.storage[id]
	return r, ok
}

func (c *Cache) merge(r Storage) {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.storage[r.TenantID]
	if r.Version > old.Version || r.Version == old.Version &&
		(r.Revision > old.Revision || r.Revision == old.Revision && len(r.Periods) < len(old.Periods)) {
		c.storage[r.TenantID] = r
	}
	delete(c.last, r.TenantID)
}

// Refresh 从 PG 合并路由快照，同一时间最多一份全表读。
func (c *Cache) Refresh(ctx context.Context) error {
	_, err, _ := c.refresh.Do("pg", func() (any, error) {
		all, err := c.store.List(ctx)
		if err != nil {
			return nil, fmt.Errorf("读取租户路由: %w", err)
		}
		for _, r := range all {
			if err := r.Validate(c.opts.Catalog); err != nil {
				return nil, fmt.Errorf("校验租户路由: %w", err)
			}
			c.merge(r)
		}
		return nil, nil
	})
	return err
}

// Apply 由创建事件或对账调用，跳过未改变且无需回收旧段的租户。
func (c *Cache) Apply(ctx context.Context, state State) error {
	catalog, now := c.opts.Catalog, c.opts.Clock.Now()
	if c.opts.Source == nil || state.TenantID == uuid.Nil || state.Version <= 0 || catalog[state.Tier].KeepDays <= 0 {
		return errors.New("无效的租户状态或只读路由缓存")
	}
	old, _ := c.find(state.TenantID)
	if _, changed := old.Next(state, catalog, now, c.opts.ActivationDelay); !changed {
		return nil
	}
	r, err := c.store.Apply(ctx, state, catalog, now, c.opts.ActivationDelay)
	if err != nil {
		return fmt.Errorf("更新租户路由: %w", err)
	}
	if err := r.Validate(catalog); err != nil {
		return err
	}
	c.merge(r)
	return nil
}

// Updated 合并同一防抖窗口内全部租户更新通知。
func (c *Cache) Updated() {
	select {
	case c.updated <- struct{}{}:
	default:
	}
}

// Reconcile 从 iam 拉取完整版本再合并，避免分页中途失败造成半份新快照。
func (c *Cache) Reconcile(ctx context.Context, trigger string) error {
	_, err, _ := c.reconcile.Do("iam", func() (any, error) {
		if c.opts.Source == nil {
			return nil, errors.New("只读部署不执行档位对账")
		}
		if trigger == "unknown" && !c.allowRefresh(uuid.Nil) {
			return nil, nil
		}
		states, err := c.opts.Source.ListStates(ctx)
		for _, s := range states {
			if err != nil {
				break
			}
			err = c.Apply(ctx, s)
		}
		if c.opts.Observe != nil {
			c.opts.Observe(trigger, err)
		}
		return nil, err
	})
	if err != nil {
		return fmt.Errorf("与 iam 核对租户档位: %w", err)
	}
	return nil
}

func (c *Cache) allowRefresh(key uuid.UUID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.opts.Clock.Now()
	if prev, ok := c.last[key]; ok && now.Sub(prev) < 5*time.Second {
		return false
	}
	c.last[key] = now
	return true
}

func (c *Cache) get(ctx context.Context, id uuid.UUID) (Storage, error) {
	if r, ok := c.find(id); ok {
		return r, nil
	}
	var err error
	if c.opts.Source != nil {
		err = c.Reconcile(ctx, "unknown")
	} else {
		_, err, _ = c.unknown.Do(id.String(), func() (any, error) {
			if !c.allowRefresh(id) {
				return nil, nil
			}
			return nil, c.Refresh(ctx)
		})
	}
	if r, ok := c.find(id); ok {
		return r, nil
	}
	if c.opts.Unknown != nil {
		c.opts.Unknown()
	}
	if err != nil {
		return Storage{}, biz.ErrUnavailable.WithCause(err)
	}
	return Storage{}, biz.ErrUnavailable
}

// Databases 列出当前及未过期的档位库，库名去重，按各自最后一段从旧到新排列。
func (c *Cache) Databases(ctx context.Context, tenantID uuid.UUID) ([]Database, error) {
	r, err := c.get(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return r.active(c.opts.Catalog, c.opts.Clock.Now()), nil
}

// Select 按接收时间（指令使用创建时间）选择写入库。
func (c *Cache) Select(ctx context.Context, tenantID uuid.UUID, at time.Time) (Database, error) {
	r, err := c.get(ctx, tenantID)
	if err != nil {
		return Database{}, err
	}
	for _, p := range r.Periods {
		if p.EndTime == nil || at.Before(*p.EndTime) {
			return c.opts.Catalog.byName(p.Database), nil
		}
	}
	return Database{}, biz.ErrUnavailable
}

// Run 同时监听 PG 刷新、周期对账与更新触发。首次刷新失败也继续运行，等待恢复。
func (c *Cache) Run(ctx context.Context, onError func(error)) {
	report := func(err error) {
		if err != nil && ctx.Err() == nil {
			onError(err)
		}
	}
	report(c.Refresh(ctx))
	ticker := c.opts.Clock.NewTicker(c.opts.Refresh)
	defer ticker.Stop()
	var periodic, debounce <-chan time.Time
	if c.opts.Source != nil {
		report(c.Reconcile(ctx, "startup"))
		t := c.opts.Clock.NewTicker(c.opts.Reconcile)
		defer t.Stop()
		periodic = t.C()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C():
			report(c.Refresh(ctx))
		case <-periodic:
			report(c.Reconcile(ctx, "periodic"))
		case <-c.updated:
			if debounce == nil {
				debounce = c.opts.Clock.After(10 * time.Second)
			}
		case <-debounce:
			debounce = nil
			report(c.Reconcile(ctx, "updated"))
		}
	}
}
