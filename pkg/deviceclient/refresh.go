package deviceclient

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"
)

// Run 启动主动失效和重连后的限速复核。进程内缓存的寿命跟随本组件。
func (c *Cache) Run(ctx context.Context) error {
	if c.initErr != nil {
		return c.initErr
	}
	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error { return c.expire(ctx) })
	g.Go(func() error { return c.refresh(ctx) })
	return g.Wait()
}

func notify(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (c *Cache) markStale() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.generation++
	c.pending = c.pending[:0]
	c.entries.Range(func(k deviceKey, e *authEntry) {
		e.stale = true
		c.pending = append(c.pending, k)
	})
	notify(c.refreshWake)
}

func (c *Cache) pendingRead() (deviceKey, readOptions, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.pending) != 0 {
		k := c.pending[0]
		c.pending[0] = deviceKey{}
		c.pending = c.pending[1:]
		if e, ok := c.entries.Peek(k); ok && e.stale && c.opts.Clock.Now().Before(e.expiresAt) {
			return k, readOptions{withoutSecret: e.Context.GetDeviceSecret() == ""}, true
		}
	}
	return deviceKey{}, readOptions{}, false
}

func (c *Cache) refresh(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-c.refreshWake:
		}
		for {
			t := c.opts.Clock.NewTimer(time.Second / time.Duration(c.opts.RefreshRate))
			select {
			case <-ctx.Done():
				t.Stop()
				return nil
			case <-t.C():
			}
			k, o, ok := c.pendingRead()
			if !ok {
				break
			}
			c.load(ctx, k, o, false, true)
		}
	}
}
