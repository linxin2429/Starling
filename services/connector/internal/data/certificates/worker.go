package certificates

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type worker struct {
	*Cache
	a        *issuer
	sessions func() []biz.Certificate
	revoke   func(biz.Certificate)
	backoff  time.Duration
	scan     fallback
}

// Run 为每份经验证的签发证书启动一个串行刷新任务，阻塞至所有拉取与复核退出。
// sessions 提供当前会话快照，revoke 应使用快照中的 Epoch 以免断开已重连的新会话。
func (c *Cache) Run(ctx context.Context, sessions func() []biz.Certificate, revoke func(biz.Certificate)) error {
	var jobs errgroup.Group
	ticker := c.clock.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return jobs.Wait()
		case <-ticker.C():
			c.report(sessions())
		case <-c.discovered:
			c.mu.Lock()
			for _, a := range c.byID {
				if !a.started {
					a.started = true
					w := &worker{Cache: c, a: a, sessions: sessions, revoke: revoke}
					jobs.Go(func() error { return w.run(ctx) })
				}
			}
			c.mu.Unlock()
		}
	}
}

// 同一签发者的事件与定时任务共享一个拉取序列。拉取期间的事件必须触发下一次拉取，
// 因为正在签名的快照可能早于吊销提交。两次请求之间至少间隔一秒。
func (w *worker) run(ctx context.Context) error {
	requested := true
	for ctx.Err() == nil {
		select {
		case <-w.a.refresh:
			requested = true
		default:
		}
		started := w.clock.Now()
		delay := jitter(w.cfg.CRLInterval)
		if requested || w.active() {
			delay = w.pull(ctx, started)
		}
		requested = w.wait(ctx, started, max(time.Second, delay))
	}
	return w.scan.stop()
}

func (w *worker) wait(ctx context.Context, started time.Time, delay time.Duration) bool {
	remain := w.clock.Until(started.Add(delay))
	if remain <= 0 || ctx.Err() != nil {
		return false
	}
	timer := w.clock.NewTimer(remain)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C():
	case <-w.a.refresh:
		if d := w.clock.Until(started.Add(time.Second)); d > 0 {
			timer.Reset(d)
			select {
			case <-ctx.Done():
			case <-timer.C():
			}
		}
		return true
	}
	return false
}

// active 与成功回源使用同一把锁。刚进入空闲状态就出现新绑定时，后者负责唤醒刷新任务。
func (w *worker) active() bool {
	for range w.snapshot() {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.a.regressed {
		return true
	}
	now := w.clock.Now()
	for _, e := range w.positive.items {
		if e.value.issuer == w.a && now.Before(e.expiry) {
			return true
		}
	}
	w.a.idle = true
	return false
}

func (w *worker) snapshot() iter.Seq[*biz.Certificate] {
	return func(yield func(*biz.Certificate) bool) {
		sessions := w.sessions()
		for i := range sessions {
			cert := &sessions[i]
			if len(cert.Chain) < 2 || cert.Chain[0] == nil || cert.Chain[0].SerialNumber == nil ||
				cert.Chain[1] == nil || !bytes.Equal(cert.Chain[1].Raw, w.a.cert.Raw) {
				continue
			}
			if !yield(cert) {
				return
			}
		}
	}
}

func (w *worker) pull(ctx context.Context, started time.Time) time.Duration {
	next, err := w.fetchCRL(ctx, w.a)
	if ctx.Err() != nil {
		return time.Second
	}
	result := w.install(w.a, next)
	w.report(w.sessions())
	switch result {
	case healthy:
		w.scan.interrupt()
		w.backoff = 0
		for cert := range w.snapshot() {
			if next.revoked(cert.Chain[0].SerialNumber.Text(16)) {
				w.Invalidate(cert.Fingerprint)
				w.revoke(*cert)
			}
		}
		return min(jitter(w.cfg.CRLInterval), next.next.Sub(started))
	case regressed:
		w.scan.interrupt()
		w.log.Failure(ctx, "pki_crl_regressed", errors.New("签发者 CRL 编号或吊销历史倒退"))
	case missing:
		if err == nil {
			err = errors.New("CRL 已过期")
		}
		w.log.Failure(ctx, "pki_crl", err)
		w.scan.start(ctx, w)
	}
	w.backoff = min(30*time.Second, max(time.Second, 2*w.backoff))
	// 拉取失败的退避从本次失败时算起，同时不得把逐绑定复核推迟到下个周期之外。
	delay := w.clock.Since(started) + w.backoff
	if w.scan.next.After(w.clock.Now()) {
		delay = min(delay, w.scan.next.Sub(started))
	}
	return delay
}
