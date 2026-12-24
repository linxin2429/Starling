package biz

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"time"
	"uuid"

	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

const resolveBatchSize = 1000

type backoff struct {
	until time.Time
	delay time.Duration
}

func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	// 抖动只用于分散同一时刻的回源请求，不用于任何安全决策。
	return time.Duration(rand.Int64N(int64(d))) //nolint:gosec // G404：非安全用途的时间抖动。
}

func (b backoff) failed(now time.Time, err error) backoff {
	delay := min(30*time.Second, max(time.Second, 2*b.delay))
	wait := delay + jitter(delay/5)
	if ex, ok := errors.AsType[*errorx.Error](err); ok {
		ms, parseErr := strconv.ParseInt(ex.Metadata()["retry_after_ms"], 10, 32)
		if parseErr == nil && ms > 0 {
			wait = time.Duration(ms) * time.Millisecond
		}
	}
	return backoff{until: now.Add(wait), delay: delay}
}

func (h *Hub) refreshDelay() time.Duration {
	cfg := h.opts.Visibility
	return cfg.RefreshAfter + jitter(min(30*time.Second, (cfg.TTL-cfg.RefreshAfter)/2))
}

func (s *Session) scheduleRefreshLocked() {
	var oldest time.Time
	for _, v := range s.known {
		oldest = earlier(oldest, v.checked)
	}
	now := s.now()
	if oldest.IsZero() {
		s.expires = time.Time{}
		s.refreshAfter = time.Time{}
	} else {
		s.expires = oldest.Add(s.hub.opts.Visibility.TTL)
	}
	s.pauseLocked(visibilityExpired, !s.expires.IsZero() && !now.Before(s.expires))
	if len(s.refresh) > 0 {
		return
	}
	if len(s.pending) == 0 {
		s.pauseLocked(scopeRefresh, false)
	}
	if !oldest.IsZero() {
		after := oldest.Add(s.hub.refreshDelay())
		if s.recheckSoon {
			after = earlier(after, now.Add(s.hub.opts.Visibility.OrgTreeRecheckAfter))
			s.recheckSoon = false
		}
		s.refreshAfter = earlier(s.refreshAfter, after)
	}
}

// 强制刷新会切断在途请求与旧范围的联系。旧的设备索引暂用于积压，写出必须等待全部新判定。
func (s *Session) requestRefreshLocked(trigger string, force bool) {
	s.refreshTrigger = trigger
	s.refreshAfter = time.Time{}
	if force {
		s.revision++
		clear(s.deferred)
		for _, p := range s.pending {
			p.restart()
		}
		s.pauseLocked(scopeRefresh, len(s.known) > 0 || len(s.pending) > 0)
	}
	for id, v := range s.known {
		s.refresh[id] = struct{}{}
		if force {
			v.checked = time.Time{}
			s.known[id] = v
		}
	}
	if t := s.tenant.Load(); t != nil {
		signal(t.resolve)
	}
}

type resolution struct {
	s        *Session
	request  *pendingRequest
	revision uint64
	ids      []uuid.UUID
}

type batch struct {
	scope                 ScopeSnapshot
	generation            uint64
	trigger               string
	included              map[uuid.UUID]struct{}
	items                 []resolution
	start, next, deadline time.Time
}

func (b *batch) collect(s *Session, req *pendingRequest, ids map[uuid.UUID]struct{}, trigger string, now time.Time) {
	if len(ids) == 0 || b.trigger != "" && b.scope != s.scope {
		return
	}
	r := resolution{s: s, revision: s.revision, request: req}
	for id := range ids {
		if retry := s.deferred[id]; now.Before(retry.until) {
			b.next = earlier(b.next, retry.until)
			continue
		}
		if _, ok := b.included[id]; !ok && len(b.included) >= resolveBatchSize {
			continue
		}
		b.included[id] = struct{}{}
		r.ids = append(r.ids, id)
	}
	if len(r.ids) > 0 {
		if b.trigger == "" {
			b.trigger = trigger
			b.scope = s.scope
		}
		b.items = append(b.items, r)
	}
}

func (t *tenant) resolveLoop(ctx context.Context) {
	timer := t.hub.deps.Clock.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C():
		case <-t.resolve:
		}
		for ctx.Err() == nil {
			b := t.prepareBatch()
			if len(b.items) == 0 {
				timer.Reset(t.hub.deps.Clock.Until(b.next))
				break
			}
			t.resolveBatch(ctx, b)
		}
	}
}

func (t *tenant) prepareBatch() *batch {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.hub.deps.Clock.Now()
	b := &batch{generation: t.generation, included: make(map[uuid.UUID]struct{}), next: now.Add(time.Hour)}
	// 优先合并新订阅，然后才是相同范围的周期刷新。
	t.eachLocked(func(s *Session) {
		if !s.active {
			return
		}
		t.scheduleLocked(s, b, now)
		if !t.delayOrg(s, b, now) {
			for _, p := range s.pending {
				b.collect(s, p, p.waiting, "subscribe", now)
			}
		}
	})
	t.eachLocked(func(s *Session) {
		if !s.active || t.delayOrg(s, b, now) {
			return
		}
		b.collect(s, nil, s.refresh, s.refreshTrigger, now)
	})
	return b
}

func (t *tenant) delayOrg(s *Session, b *batch, now time.Time) bool {
	if s.scope.Scope == principal.ScopeOrgAndBelow && now.Before(t.orgReady) {
		b.next = earlier(b.next, t.orgReady)
		return true
	}
	return false
}

func (t *tenant) scheduleLocked(s *Session, b *batch, now time.Time) {
	for key, p := range s.pending {
		if !now.Before(p.deadline) {
			delete(s.pending, key)
			t.recountLocked(s)
			s.scheduleRefreshLocked()
			s.replyLocked(p.id, nil, ErrUnavailable)
		} else {
			b.next = earlier(b.next, p.deadline)
			b.deadline = earlier(b.deadline, p.deadline)
		}
	}
	if !s.refreshAfter.IsZero() && !now.Before(s.refreshAfter) {
		s.requestRefreshLocked("periodic", false)
	}
	if !s.expires.IsZero() && !now.Before(s.expires) {
		s.pauseLocked(visibilityExpired, true)
	} else {
		b.next = earlier(b.next, s.expires)
	}
	b.next = earlier(b.next, s.refreshAfter)
}

func (t *tenant) resolveBatch(ctx context.Context, b *batch) {
	h := t.hub
	work := ctx
	if !b.deadline.IsZero() {
		var cancel context.CancelFunc
		work, cancel = context.WithDeadline(ctx, b.deadline)
		defer cancel()
	}
	select {
	case <-work.Done():
		return
	case h.resolveSlots <- struct{}{}:
	}
	b.start = h.deps.Clock.Now()
	var found []uuid.UUID
	var err error
	if b.scope.Scope != principal.ScopeUnspecified {
		found, err = t.fetch(work, b)
	}
	<-h.resolveSlots
	if ctx.Err() != nil {
		return
	}
	visible := make(map[uuid.UUID]bool, len(found))
	for _, id := range found {
		visible[id] = true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if b.scope.Scope == principal.ScopeOrgAndBelow && b.generation != t.generation {
		return
	}
	now := h.deps.Clock.Now()
	for _, r := range b.items {
		t.applyBatch(r, b, now, visible, err)
	}
}

func (t *tenant) fetch(ctx context.Context, b *batch) ([]uuid.UUID, error) {
	h := t.hub
	timeout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx, span := h.deps.Tracer.Start(timeout, "push.visibility", trace.WithNewRoot(),
		trace.WithLinks(trace.Link{SpanContext: b.items[0].s.conn.Handshake}))
	defer span.End()
	ids := make([]uuid.UUID, 0, len(b.included))
	for id := range b.included {
		ids = append(ids, id)
	}
	found, err := h.deps.Devices.Visible(ctx, t.id, b.scope, ids)
	h.deps.Metrics.Resolve(ctx, b.trigger, h.deps.Clock.Since(b.start), err)
	if err != nil {
		h.deps.Logger.Warn("解析设备可见性失败", "tenant_id", t.id.String(), "error_reason", errorx.ReasonOf(err))
	}
	return found, err
}

func (t *tenant) applyBatch(r resolution, b *batch, now time.Time, visible map[uuid.UUID]bool, err error) {
	s := r.s
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ending != nil || s.tenant.Load() != t || s.revision != r.revision || b.scope != s.scope {
		return
	}
	p := r.request
	if p != nil && !s.awaiting(p, now) {
		return
	}
	for _, id := range r.ids {
		if _, pending := s.refresh[id]; p == nil && !pending {
			continue
		}
		if err != nil {
			s.deferred[id] = s.deferred[id].failed(now, err)
			continue
		}
		delete(s.deferred, id)
		result := visibility{allowed: visible[id], checked: b.start}
		if p != nil {
			delete(p.waiting, id)
			p.resolved[id] = result
		} else {
			delete(s.refresh, id)
			s.observeLocked(id, result)
		}
	}
	if err != nil {
		return
	}
	if p == nil {
		t.reindexLocked(s)
	} else if len(p.waiting) == 0 {
		t.applySubscriptionLocked(s, p)
	}
}

// 同名替换或取消之后丢弃旧批次的结果，即使新请求包含完全相同的设备。
func (s *Session) awaiting(p *pendingRequest, now time.Time) bool {
	return p == s.pending[p.sub.ID] && now.Before(p.deadline)
}
