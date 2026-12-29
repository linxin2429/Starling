package session

import (
	"context"
	"hash/maphash"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/auth"
)

// Certificates 返回当前在线证书连接的快照，复核回调必须再次比较 epoch。
func (h *Hub) Certificates() []biz.Certificate {
	var sessions []biz.Certificate
	for _, l := range h.table.all() {
		s := l.Session()
		if s.Fingerprint != "" && l.Closing() == "" {
			sessions = append(sessions, biz.Certificate{
				Device: s.Device, Fingerprint: s.Fingerprint,
				Chain: l.chain, Epoch: s.Epoch,
			})
		}
	}
	return sessions
}

// RevokeReviewedCertificate 不能因旧连接的复核失败误断同一设备的密钥连接或后续代次。
func (h *Hub) RevokeReviewedCertificate(c biz.Certificate) {
	l := h.table.current(c.Device.Key)
	if l == nil {
		return
	}
	s := l.Session()
	if s.Epoch == c.Epoch && s.TenantID == c.Device.TenantID &&
		matchesCertificate(&s, c.Device.DeviceID, c.Fingerprint) {
		l.close(context.Background(), biz.CertificateRevoked)
	}
}

// DeviceChanged 在缓存失效广播到达时优先排入主动复核。队列满时标记为下一轮立即复核。
func (h *Hub) DeviceChanged(productKey, deviceName string) {
	if l := h.table.current(biz.Key{ProductKey: productKey, DeviceName: deviceName}); l != nil {
		l.schedule(true)
	}
}

// reviewAt 每个连接使用独立的散列相位，复核间隔落在 TTL 的 90% 至 110% 之间。
func (h *Hub) reviewAt(s biz.Session) time.Time {
	return h.reviewWithin(s, 9000)
}

// firstReviewAt 把上线后的首次复核分布在 TTL 的 10% 至 110% 之间，设备集中上线后回源仍保持稳态速率。
func (h *Hub) firstReviewAt(s biz.Session) time.Time { return h.reviewWithin(s, 1000) }

// reviewWithin 返回 TTL 的 lowest/10000 至 11000/10000 之间由连接决定的时刻。
func (h *Hub) reviewWithin(s biz.Session, lowest uint64) time.Time {
	fraction := lowest + maphash.String(h.table.seed, s.ConnectionID())%(11001-lowest)
	return h.Clock.Now().Add(h.opts.RecheckTTL * time.Duration(fraction) / 10000) //nolint:gosec // G115 不超过 11000。
}

func (l *link) schedule(immediate bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != online {
		return
	}
	if l.reviewing {
		l.reviewAgain = l.reviewAgain || immediate
		return
	}
	if !immediate && l.hub.Clock.Now().Before(l.nextReview) {
		return
	}
	select {
	case l.hub.reviews <- l:
		l.reviewing = true
		// 到期项出堆后等待连接锁时，即时通知可能已把它重新排入。
		l.hub.due.remove(l)
	default:
		l.hub.due.set(l, l.hub.Clock.Now())
	}
}

// checkDevice 的回源结果会替换缓存条目。口令会话须连同密钥一起刷新，设备重连才能命中缓存。
func (h *Hub) checkDevice(ctx context.Context, s biz.Session) (biz.Reason, bool) {
	record, result := h.Auth.Source.Resolve(ctx, s.Key, auth.Read{
		After: h.Clock.Now(), WithoutSecret: s.Fingerprint != "",
	})
	clear(record.Secret)
	d := record.Device
	switch {
	case result == biz.AuthFailed:
		return biz.Deleted, true
	case result != biz.Accepted:
		return "", false
	case d.DeviceID != s.DeviceID || d.TenantID != s.TenantID || d.ProductID != s.ProductID:
		return biz.Deleted, true
	case record.Disabled:
		return biz.Disabled, true
	case d.CredentialRevision != s.CredentialRevision:
		return biz.AccessReset, true
	default:
		return "", true
	}
}

func (l *link) review(ctx context.Context) {
	h := l.hub
	if l.Closing() != "" {
		return
	}
	s := l.Session()
	reason, available := h.checkDevice(ctx, s)
	if reason != "" {
		h.Metrics.Rechecks.WithLabelValues("device", "revoked").Inc()
		l.close(ctx, reason)
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reviewing = false
	if l.state != online {
		return
	}
	var next time.Time
	if !available {
		h.Metrics.Rechecks.WithLabelValues("device", "unavailable").Inc()
		l.reviewDelay = min(30*time.Second, max(time.Second, l.reviewDelay*2))
		next = h.Clock.Now().Add(l.reviewDelay)
	} else {
		h.Metrics.Rechecks.WithLabelValues("device", "unchanged").Inc()
		l.reviewDelay = 0
		next = h.reviewAt(s)
	}
	if l.reviewAgain {
		l.reviewAgain = false
		next = h.Clock.Now()
	}
	h.due.set(l, next)
}

// RunReviews 每次只启动有界数量的回源。队列与全局速率由本节点全部连接共享。
func (h *Hub) RunReviews(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	for range 16 {
		group.Go(func() error { return h.reviewWorker(ctx) })
	}
	group.Go(func() error { return h.periodicChecks(ctx) })
	return group.Wait()
}

func (h *Hub) reviewWorker(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case l := <-h.reviews:
			now := h.Clock.Now()
			delay := h.reviewRate.ReserveN(now, 1).DelayFrom(now)
			if delay > 0 && !biz.Delay(ctx, h.Clock, delay, h.Tasks.Done()) {
				return nil
			}
			l.review(ctx)
		}
	}
}

func (h *Hub) scheduleDue() {
	now := h.Clock.Now()
	// 取本轮开始时的空位数，避免与即时通知争用最后一个空位时反复取出同一项。
	for range cap(h.reviews) - len(h.reviews) {
		l := h.due.take(now)
		if l == nil {
			return
		}
		l.schedule(false)
	}
}

func (h *Hub) periodicChecks(ctx context.Context) error {
	ticker := h.Clock.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			h.scheduleDue()
			h.Traces.Tick(ctx)
			h.Metrics.ReconcileAge.Set(h.Clock.Since(*h.lastReconcile.Load()).Seconds())
			if lease := h.lease.Load(); lease != nil {
				h.Metrics.LeaseAge.Set(h.Clock.Since(*lease).Seconds())
			}
		}
	}
}
