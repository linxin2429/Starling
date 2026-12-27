package deviceclient

import (
	"container/heap"
	"context"
	"time"
	"uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

const maxFetchAttempts = 3

func (c *Cache) fetch(ctx context.Context, k deviceKey, o readOptions) result {
	for attempt := 1; ; attempt++ {
		c.mu.Lock()
		start, _ := c.observations.Get(k)
		generation := c.generation
		c.mu.Unlock()

		began := c.opts.Clock.Now()
		value, err := c.resolver.ResolveDeviceAuthContext(ctx, k.productKey, k.deviceName)
		if err != nil {
			err = safeError(err)
			if notFound(err) {
				c.missing(k, start, negativeEntry{loadTime: began, err: err})
			}
			return result{entry: Entry{LoadTime: began}, err: err}
		}
		if !validContext(value, o) {
			return result{err: errorx.Unavailable(errorx.ReasonUnavailable, "设备认证上下文不完整")}
		}
		entry := Entry{Context: value, LoadTime: began}.copyFor(o)
		if c.store(k, entry, start, generation, attempt > 1) || attempt == maxFetchAttempts {
			return result{entry: entry}
		}
	}
}

func validID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil()
}

func validContext(v *devicev1.DeviceAuthContext, o readOptions) bool {
	return validID(v.GetTenantId()) && validID(v.GetProductId()) && validID(v.GetDeviceId()) &&
		v.GetRevision() > 0 && v.GetCredentialRevision() > 0 && (o.withoutSecret || v.GetDeviceSecret() != "")
}

func (c *Cache) missing(k deviceKey, start observation, n negativeEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, ok := c.entries.Peek(k); ok {
		c.removeLocked(old)
	}
	// 读主库期间若已获知新设备，不能让在途的不存在结果重新填充负缓存。
	if cur, ok := c.observations.Peek(k); ok && cur != start &&
		cur.change != devicev1.DeviceChangedPayload_CHANGE_DELETED {
		return
	}
	if _, evicted := c.negatives.AddWithEviction(k, n); evicted {
		c.metrics.evictions.WithLabelValues(negative).Inc()
	}
}

func (c *Cache) store(k deviceKey, entry Entry, start observation, generation uint64, retry bool) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.acceptLocked(k, entry.Context, start, retry) {
		return false
	}
	c.negatives.Remove(k)
	if old, ok := c.entries.Peek(k); ok {
		c.removeLocked(old)
	}
	ratio := 1 + c.opts.TTLJitter*(2*c.jitter()-1)
	expiresAt := entry.LoadTime.Add(time.Duration(float64(c.opts.TTL) * ratio))
	if !c.opts.Clock.Now().Before(expiresAt) {
		return true
	}
	e := &authEntry{Entry: entry, key: k, expiresAt: expiresAt, stale: generation != c.generation}
	if out, evicted := c.entries.AddWithEviction(k, e); evicted {
		heap.Remove(&c.expiries, out.index)
		c.metrics.evictions.WithLabelValues(positive).Inc()
	}
	heap.Push(&c.expiries, e)
	if e.index == 0 {
		notify(c.expireWake)
	}
	if e.stale {
		c.pending = append(c.pending, k)
		notify(c.refreshWake)
	}
	return true
}

// acceptLocked 区分在途广播与权威版本回退。新设备复用旧名时跨设备的版本号不可比。
func (c *Cache) acceptLocked(k deviceKey, v *devicev1.DeviceAuthContext, start observation, retry bool) bool {
	cur, ok := c.observations.Peek(k)
	if !ok || cur.id == v.GetDeviceId() && cur.revision <= v.GetRevision() {
		return true
	}
	if cur != start {
		return false
	}
	if cur.id == v.GetDeviceId() {
		if !retry {
			return false
		}
		c.metrics.regressions.Inc()
	}
	c.observations.Add(k, observation{id: v.GetDeviceId(), revision: v.GetRevision()})
	return true
}
