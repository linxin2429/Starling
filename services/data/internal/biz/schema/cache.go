package schema

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
)

// Semantics 只在一次不可变模型目录构建完成时登记路径语义及其连续版本范围。
type Semantics interface {
	RegisterModel(ctx context.Context, key Key, version int64, dir Directory) error
}

// Options 连接 product 回源与写入端熔断；查询单元不设置 Breaker。
type Options struct {
	Clock     clock.Clock
	Breaker   *circuit.Breaker
	Refreshed func(trigger string)
	Semantics Semantics
}

type entry struct {
	storage   *Storage
	directory Directory
	unknownAt time.Time
}

// Cache 按（租户，产品）串行合并回源，版本只升不降。目录只与对应版本的存储结构一起发布。
type Cache struct {
	source        Source
	opts          Options
	mu            sync.RWMutex
	entries       map[Key]entry
	loads, builds singleflight.Group
}

// NewCache 构造空缓存。
func NewCache(source Source, opts Options) *Cache {
	return &Cache{source: source, opts: opts, entries: make(map[Key]entry)}
}

func (c *Cache) read(key Key) entry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.entries[key]
}

func (c *Cache) publish(key Key, s *Storage) *Storage {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[key]
	if e.storage == nil || s.Version > e.storage.Version {
		e.storage = s
		e.directory = nil
		c.entries[key] = e
	}
	return e.storage
}

func unavailable(err error) bool {
	if err == nil {
		return false
	}
	code := errorx.From(err).Code()
	return errors.Is(err, context.DeadlineExceeded) || code == errorx.CodeUnavailable ||
		code == errorx.CodeDeadlineExceeded
}

func (c *Cache) observe(key Key, err error) {
	if b := c.opts.Breaker; b != nil {
		if unavailable(err) {
			b.Failure(circuit.Read, circuit.Target{TenantID: key.TenantID, ID: key.ProductID})
		} else if !errors.Is(err, context.Canceled) {
			b.Success(circuit.Read)
		}
	}
}

func (c *Cache) load(ctx context.Context, key Key, trigger string, count bool) (*Storage, error) {
	if c.opts.Breaker != nil && c.opts.Breaker.IsOpen() {
		return nil, biz.ErrUnavailable
	}
	result, err, _ := c.loads.Do(key.key(), func() (any, error) {
		if c.opts.Refreshed != nil {
			c.opts.Refreshed(trigger)
		}
		s, err := c.source.Resolve(ctx, key)
		if count {
			c.observe(key, err)
		}
		if err != nil {
			return nil, err
		}
		if _, err := s.start(); err != nil {
			return nil, err
		}
		return c.publish(key, s), nil
	})
	if err != nil {
		return nil, fmt.Errorf("回源产品存储结构: %w", err)
	}
	s, ok := result.(*Storage)
	if !ok {
		return nil, ErrInvalidSchema
	}
	return s, nil
}

// Probe 只在熔断打开时使用。收到有效的业务拒绝也表明服务可以响应。
func (c *Cache) Probe(ctx context.Context, target circuit.Target) error {
	key := Key{TenantID: target.TenantID, ProductID: target.ID}
	s, err := c.source.Resolve(ctx, key)
	if errors.Is(err, ErrProductNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("探测产品服务: %w", err)
	}
	if _, err := s.start(); err != nil {
		return err
	}
	c.publish(key, s)
	return nil
}

// Refresh 用于 DDL 补偿，强制从 product 读取最新定义。
func (c *Cache) Refresh(ctx context.Context, key Key) (*Storage, error) {
	return c.load(ctx, key, "compensation", true)
}

// Storage 至少返回指定的已发布版本，minVersion 为零时返回已缓存的最大版本。
func (c *Cache) Storage(ctx context.Context, key Key, minVersion int64, count bool) (*Storage, error) {
	s := c.read(key).storage
	trigger := "miss"
	if s != nil {
		if s.Version >= minVersion {
			return s, nil
		}
		trigger = "version"
	}
	s, err := c.load(ctx, key, trigger, count)
	if err != nil {
		return nil, err
	}
	if s.Version < minVersion {
		return nil, ErrStale
	}
	return s, nil
}

func (c *Cache) directory(ctx context.Context, key Key, s *Storage, count bool) (Directory, error) {
	if e := c.read(key); e.storage == s && e.directory != nil {
		return e.directory, nil
	}
	if c.opts.Breaker != nil && c.opts.Breaker.IsOpen() {
		return nil, biz.ErrUnavailable
	}
	res, err, _ := c.builds.Do(key.key()+"/"+strconv.FormatInt(s.Version, 10), func() (any, error) {
		dir, err := s.directory(ctx, c.source, key)
		if count && len(s.Columns) > 0 {
			c.observe(key, err)
		}
		if err != nil {
			return nil, err
		}
		if c.opts.Semantics != nil {
			if err := c.opts.Semantics.RegisterModel(ctx, key, s.Version, dir); err != nil {
				return nil, err
			}
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		e := c.entries[key]
		if e.storage == s {
			e.directory = dir
			c.entries[key] = e
		}
		return dir, nil
	})
	if err != nil {
		return nil, fmt.Errorf("构造属性目录: %w", err)
	}
	dir, ok := res.(Directory)
	if !ok {
		return nil, ErrInvalidSchema
	}
	return dir, nil
}

// Directory 供查询和回填共享；这些回源不影响写入端的 product 熔断。
func (c *Cache) Directory(ctx context.Context, tenantID, productID uuid.UUID, minVersion int64) (Directory, error) {
	key := Key{TenantID: tenantID, ProductID: productID}
	s, err := c.Storage(ctx, key, minVersion, false)
	if err != nil {
		return nil, err
	}
	return c.directory(ctx, key, s, false)
}

// ForWrite 仅在无版本且命中旧目录的消息包含未知属性时额外回源。回源窗口内返回暂时错误。
func (c *Cache) ForWrite(ctx context.Context, key Key, version int64, ids []string) (Directory, error) {
	prev := c.read(key)
	s, err := c.Storage(ctx, key, version, true)
	if err != nil {
		return nil, err
	}
	dir, err := c.directory(ctx, key, s, true)
	if err != nil {
		return nil, err
	}
	if !missing(dir, ids) {
		return dir, nil
	}
	if version != 0 {
		return nil, ErrUnknownProperty
	}
	if !c.allowUnknown(key) {
		return nil, ErrThrottled
	}
	if prev.storage != s {
		return nil, ErrUnknownProperty
	}
	s, err = c.load(ctx, key, "unknown", true)
	if err != nil {
		return nil, err
	}
	dir, err = c.directory(ctx, key, s, true)
	if err != nil {
		return nil, err
	}
	if missing(dir, ids) {
		return nil, ErrUnknownProperty
	}
	return dir, nil
}

func missing(dir Directory, ids []string) bool {
	return slices.ContainsFunc(ids, func(id string) bool { _, ok := dir[id]; return !ok })
}

func (c *Cache) allowUnknown(key Key) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[key]
	now := c.opts.Clock.Now()
	if !e.unknownAt.IsZero() && now.Sub(e.unknownAt) < 10*time.Second {
		return false
	}
	e.unknownAt = now
	c.entries[key] = e
	return true
}
