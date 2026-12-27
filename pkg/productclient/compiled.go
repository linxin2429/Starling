package productclient

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"
)

// CompiledOptions 设置编译结果的两种独立上限。零值取 processor 的容量基线。
type CompiledOptions struct {
	// MaxEntries 限制条目数，默认 20000。
	MaxEntries int
	// MaxBytes 按注入的编译函数返回的大小累计，默认 256 MiB。
	MaxBytes int64
}

// CompiledCache 按租户、产品、物模型版本缓存不可变的编译结果，调用方不得修改返回值。
type CompiledCache[T any] struct {
	models  *Cache
	compile func(string) (T, int64, error)
	flight  singleflight.Group
	mu      sync.Mutex
	items   *lru[modelKey, compiled[T]]
}

type compiled[T any] struct {
	value T
	size  int
}

// NewCompiledCache 创建编译缓存。compile 解析规范文档并返回编译结果、估算字节数和错误，
// 例如在调用方由 tsl.ParseCanonical、tsl.Compile 及 Validator.Size 提供。
func NewCompiledCache[T any](c *Cache, compile func(doc string) (T, int64, error),
	o CompiledOptions,
) *CompiledCache[T] {
	if o.MaxEntries <= 0 {
		o.MaxEntries = DefaultMaxThingModels
	}
	if o.MaxBytes <= 0 {
		o.MaxBytes = 256 << 20
	}
	// 成本累计先加新条目再淘汰，预留同等空间以免 int 溢出。
	limit := int(min(o.MaxBytes, math.MaxInt/2))
	return &CompiledCache[T]{
		models: c, compile: compile,
		items: newCostLRU[modelKey](o.MaxEntries, limit, func(v compiled[T]) int { return v.size }),
	}
}

// Get 返回指定版本的编译结果。同一版本并发只回源和编译一次，等待方取消不会中断其他调用。
func (c *CompiledCache[T]) Get(ctx context.Context, tenantID, productID uuid.UUID, version int64) (T, error) {
	var zero T
	if c.models == nil || c.compile == nil {
		return zero, errors.New("productclient: 需要物模型缓存与编译函数")
	}
	k := modelKey{tenantID: tenantID, productID: productID, version: version}
	if e, ok := c.cached(k); ok {
		c.models.requests.WithLabelValues("compiled", "hit").Inc()
		return e.value, nil
	}
	c.models.requests.WithLabelValues("compiled", "miss").Inc()
	ch := c.flight.DoChan(k.String(), func() (any, error) {
		if e, ok := c.cached(k); ok {
			return e, nil
		}
		lctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.models.opts.LoadTimeout)
		defer cancel()
		return c.build(lctx, k)
	})
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case r := <-ch:
		if r.Err != nil {
			return zero, r.Err
		}
		e, _ := r.Val.(compiled[T])
		return e.value, nil
	}
}

func (c *CompiledCache[T]) cached(k modelKey) (compiled[T], bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.items.get(k)
}

func (c *CompiledCache[T]) build(ctx context.Context, k modelKey) (compiled[T], error) {
	m, err := c.models.ThingModel(ctx, k.tenantID, k.productID, k.version)
	if err != nil {
		return compiled[T]{}, err
	}
	value, size, err := c.compile(m.GetContent())
	if err != nil {
		c.models.discardCorruptModel(k, m)
		return compiled[T]{}, fmt.Errorf("%w: 编译物模型: %w", ErrDataCorrupted, err)
	}
	if size < 0 {
		return compiled[T]{}, errors.New("productclient: 编译结果大小不能为负")
	}
	if size > int64(c.items.maxCost) {
		// 单份超过上限时只交给本次调用者，不让它挤出其他产品的可用条目。
		return compiled[T]{value: value}, nil
	}
	e := compiled[T]{value: value, size: int(size)}
	c.mu.Lock()
	c.items.put(k, e)
	c.mu.Unlock()
	return e, nil
}
