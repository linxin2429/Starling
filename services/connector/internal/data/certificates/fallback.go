package certificates

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// 每个签发者至多进行一轮逐绑定复核，独立于 CRL 重试。恢复或发现倒退时中断这轮复核。
type fallback struct {
	next   time.Time
	cancel context.CancelFunc
	done   chan struct{}
	jobs   errgroup.Group
}

func (f *fallback) start(ctx context.Context, w *worker) {
	now := w.clock.Now()
	if now.Before(f.next) {
		return
	}
	if f.done != nil {
		select {
		case <-f.done:
			f.interrupt()
		default:
			return
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	f.cancel = cancel
	f.next = now.Add(jitter(w.cfg.CRLInterval))
	done := make(chan struct{})
	f.done = done
	f.jobs.Go(func() error {
		defer close(done)
		defer cancel()
		return w.scanBindings(ctx)
	})
}

func (f *fallback) interrupt() {
	if f.cancel != nil {
		f.cancel()
		f.cancel = nil
		f.next = time.Time{}
	}
}

func (f *fallback) stop() error {
	f.interrupt()
	return f.jobs.Wait()
}

// 节点共享一个令牌桶。绑定查询可并行，以免单次慢请求占据整个复核周期。
func (w *worker) scanBindings(ctx context.Context) error {
	var group errgroup.Group
	group.SetLimit(min(w.cfg.RecheckRate, 1024))
	for cert := range w.snapshot() {
		if !w.clock.Now().Before(cert.Chain[0].NotAfter) {
			continue
		}
		if !w.take(ctx) {
			break
		}
		group.Go(func() error {
			w.recheck(ctx, *cert)
			return nil
		})
	}
	return group.Wait()
}

func (c *Cache) take(ctx context.Context) bool {
	now := c.clock.Now()
	token := c.limiter.ReserveN(now, 1)
	if d := token.DelayFrom(now); d > 0 {
		timer := c.clock.NewTimer(d)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			token.CancelAt(c.clock.Now())
			return false
		case <-timer.C():
		}
	}
	return ctx.Err() == nil
}

func (w *worker) recheck(ctx context.Context, cert biz.Certificate) {
	if ctx.Err() != nil || !w.clock.Now().Before(cert.Chain[0].NotAfter) {
		return
	}
	result := w.lookup(ctx, cert, true)
	w.mu.Lock()
	now := w.clock.Now()
	if ctx.Err() != nil || w.a.regressed || w.a.ok || !now.Before(cert.Chain[0].NotAfter) {
		w.mu.Unlock()
		return
	}
	label := "unavailable"
	revoked := result == biz.AuthFailed || result == biz.NotAuthorized
	if revoked {
		w.invalidateLocked(cert.Fingerprint, now)
		label = "revoked"
	} else if result == biz.Accepted {
		label = "unchanged"
	}
	w.mu.Unlock()
	w.metrics.Rechecks.WithLabelValues("certificate", label).Inc()
	if revoked {
		w.revoke(cert)
	}
}
