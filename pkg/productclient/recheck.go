package productclient

import (
	"context"
	"time"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
)

// 复核限速只作用于未知标识符或 Topic 引起的读取，不延长 TTL，不阻止广播失效与重连后的后台刷新。
const (
	recheckInterval  = 10 * time.Second
	recheckChanged   = "changed"
	recheckUnchanged = "unchanged"
)

// Recheck 在未知标识符或自定义 Topic 未命中时绕过缓存回源，每产品每副本每 10 秒至多一次。
// changed 表示本次调用期间缓存的 revision 或物模型版本增加，此时调用方应按新配置重新判定。
// 限速期间返回当前可用的缓存结果；若已失效则返回 (nil, false, nil)，调用方维持原判定。
func (c *Cache) Recheck(ctx context.Context, key Key) (cfg *productv1.ProductConfig, changed bool, err error) {
	if err := key.validate(); err != nil {
		return nil, false, err
	}
	before := c.previous(key)
	// 限速判断只合并复核请求，避免同时发生的正常未命中或后台刷新受限。
	// 实际回源仍在 load 中与两者合并，最长存活 LoadTimeout。
	ch := c.recheckFlight.DoChan(key.String(), func() (any, error) {
		return c.recheck(context.WithoutCancel(ctx), key, before)
	})
	cfg, err = waitConfig(ctx, ch)
	return cfg, newer(before, cfg), err
}

func (c *Cache) previous(key Key) *productv1.ProductConfig {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry, ok := c.configs.peek(key); ok {
		return entry.cfg
	}
	return nil
}

func newer(before, after *productv1.ProductConfig) bool {
	return before != nil && after != nil && (after.GetRevision() > before.GetRevision() ||
		after.GetThingModelVersion() > before.GetThingModelVersion())
}

// recheck 在 singleflight 内执行：合并调用仅计一次。计数归属回源任务，即使等待方放弃也统计结果。
func (c *Cache) recheck(ctx context.Context, key Key, before *productv1.ProductConfig,
) (*productv1.ProductConfig, error) {
	if !c.admit(key, before) {
		cfg, _, err := c.cached(key)
		return cfg, err
	}
	cfg, err := c.load(ctx, key, true)
	result := recheckUnchanged
	switch {
	case err != nil:
		result = refreshError
	case newer(before, cfg):
		result = recheckChanged
	}
	c.rechecks.WithLabelValues(result).Inc()
	return cfg, err
}

// admit 按 productKey 限速。经 ID 读取时从缓存配置中取出同一 productKey；未知时按原键限速。
func (c *Cache) admit(key Key, cfg *productv1.ProductConfig) bool {
	canonical := key
	if pk := cfg.GetProductKey(); pk != "" {
		canonical = ByProductKey(pk)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.clock.Now()
	for _, k := range [...]Key{key, canonical} {
		if next, ok := c.recheckAt.get(k); ok && now.Before(next) {
			return false
		}
	}
	next := now.Add(recheckInterval)
	c.recheckAt.put(key, next)
	if canonical != key {
		c.recheckAt.put(canonical, next)
	}
	return true
}
