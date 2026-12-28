package biz

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"golang.org/x/sync/errgroup"
)

const lossInterval = 10 * time.Second

type subscriptionAttempt struct {
	done chan struct{}
	err  error
}

type members map[*Session]struct{}

// tenant.mu 保护身份注册、索引、待解析请求集合和租户订阅的状态。
// 入队持有读锁直至完成；同一会话的授权切换与积压清理没有观察到半个结果的窗口。
type tenant struct {
	id       uuid.UUID
	hub      *Hub
	mu       sync.RWMutex
	members  members
	users    map[uuid.UUID]members
	index    map[uuid.UUID]map[*Session]Kind
	tasks    members
	platform members
	devices  int
	queued   atomic.Int64

	wake, resolve, check             chan struct{}
	await                            *subscriptionAttempt
	stream                           TenantStream
	downSince, checkLossAt, retireAt time.Time
	dropped                          uint64

	permVersion, orgVersion int64
	epoch, generation       uint64
	permissionAt, orgReady  time.Time
	needVersion             bool
	haveOrg                 bool
	reading                 chan struct{}
}

func newTenant(h *Hub, id uuid.UUID) *tenant {
	return &tenant{
		id: id, hub: h, members: make(members), users: make(map[uuid.UUID]members),
		index: make(map[uuid.UUID]map[*Session]Kind), tasks: make(members), platform: make(members),
		wake: make(chan struct{}, 1), resolve: make(chan struct{}, 1), check: make(chan struct{}, 1),
		permissionAt: h.deps.Clock.Now().Add(h.refreshDelay()),
		retireAt:     h.deps.Clock.Now().Add(h.opts.Realtime.UnsubscribeDelay),
		reading:      make(chan struct{}, 1),
	}
}

func (t *tenant) signal() { signal(t.wake) }

func (t *tenant) addLocked(s *Session, id Identity) {
	t.retireAt = time.Time{}
	t.members[s] = struct{}{}
	if t.users[id.UserID] == nil {
		t.users[id.UserID] = make(members)
	}
	t.users[id.UserID][s] = struct{}{}
	s.idn = id
	s.tenant.Store(t)
}

func (t *tenant) removeLocked(s *Session) {
	t.unindexLocked(s)
	t.adjustDevicesLocked(s, 0)
	delete(t.members, s)
	key := s.idn.UserID
	delete(t.users[key], s)
	if len(t.users[key]) == 0 {
		delete(t.users, key)
	}
	s.tenant.Store(nil)
	if len(t.members) == 0 {
		t.retireAt = t.hub.deps.Clock.Now().Add(t.hub.opts.Realtime.UnsubscribeDelay)
		t.signal()
	}
}

func (t *tenant) visitUser(id uuid.UUID, fn func(*Session)) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	visit(t.users[id], fn)
}

func (t *tenant) eachLocked(fn func(*Session)) { visit(t.members, fn) }

func visit(set members, fn func(*Session)) {
	for s := range set {
		s.mu.Lock()
		if s.ending == nil {
			fn(s)
		}
		s.mu.Unlock()
	}
}

// ensure 合并同一租户的建连，等待者超时不会取消其他会话的请求。
func (t *tenant) ensure(ctx context.Context) error {
	t.mu.Lock()
	if t.stream != nil {
		t.mu.Unlock()
		return nil
	}
	if t.await == nil {
		t.await = &subscriptionAttempt{done: make(chan struct{})}
		t.signal()
	}
	a := t.await
	t.mu.Unlock()
	select {
	case <-ctx.Done():
		return ErrUnavailable.WithCause(ctx.Err())
	case <-a.done:
		return a.err
	}
}

func (t *tenant) subscribe(ctx context.Context, a *subscriptionAttempt) {
	timeout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stream, err := t.hub.deps.Realtime.Subscribe(timeout, t.id, t.dispatch)
	t.mu.Lock()
	defer t.mu.Unlock()
	if err != nil {
		a.err = ErrUnavailable.WithCause(err)
	} else {
		t.stream = stream
		t.hub.deps.Metrics.Subscriptions(0, 1)
	}
	t.await = nil
	close(a.done)
}

func (t *tenant) run(ctx context.Context) {
	work, cancel := context.WithCancel(ctx)
	var workers errgroup.Group
	workers.Go(func() error { t.resolveLoop(work); return nil })
	workers.Go(func() error { t.permissionLoop(work); return nil })
	defer func() {
		cancel()
		if err := workers.Wait(); err != nil {
			t.hub.deps.Logger.Error("租户调度异常退出", "tenant_id", t.id.String(), "error", err)
		}
		t.unsubscribe()
	}()
	timer := t.hub.deps.Clock.NewTimer(time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.wake:
		case <-timer.C():
		}
		if t.retire() {
			return
		}
		t.mu.RLock()
		a := t.await
		t.mu.RUnlock()
		if a != nil {
			t.subscribe(work, a)
		}
		timer.Reset(t.maintain())
	}
}

func (t *tenant) retire() bool {
	h := t.hub
	h.mu.Lock()
	defer h.mu.Unlock()
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.members) > 0 || t.retireAt.IsZero() || h.deps.Clock.Until(t.retireAt) > 0 {
		return false
	}
	delete(h.tenants, t.id)
	return true
}

func (t *tenant) maintain() time.Duration {
	now := t.hub.deps.Clock.Now()
	t.mu.Lock()
	defer t.mu.Unlock()
	next := now.Add(time.Second)
	if !t.retireAt.IsZero() {
		next = earlier(next, t.retireAt)
	}
	if !t.downSince.IsZero() {
		when := t.downSince.Add(t.hub.opts.Realtime.DownAfter)
		if now.Before(when) {
			next = earlier(next, when)
		} else {
			t.eachLocked(func(s *Session) {
				if s.active {
					s.pauseLocked(upstreamDown, true)
				}
			})
		}
	}
	if !t.checkLossAt.IsZero() && !now.Before(t.checkLossAt) {
		t.inspectLossLocked(now)
	}
	return next.Sub(now)
}

// 丢弃数在后续十秒内仍然增长时补发一次，稳定后停止轮询。
func (t *tenant) inspectLossLocked(now time.Time) {
	if t.stream == nil {
		t.checkLossAt = time.Time{}
		return
	}
	total, err := t.stream.Dropped()
	t.checkLossAt = now.Add(lossInterval)
	if err != nil {
		t.hub.deps.Logger.Warn("读取实时订阅丢弃数失败", "tenant_id", t.id.String(), "error", err)
		return
	}
	if total <= t.dropped {
		t.checkLossAt = time.Time{}
		return
	}
	t.hub.deps.Metrics.Dropped("upstream", total-t.dropped)
	t.eachLocked(func(s *Session) { s.missingLocked(now.Add(-lossInterval)) })
	t.dropped = total
}

func (t *tenant) unsubscribe() {
	t.mu.Lock()
	stream := t.stream
	if stream != nil {
		t.inspectLossLocked(t.hub.deps.Clock.Now())
		t.stream = nil
	}
	t.mu.Unlock()
	if stream == nil {
		return
	}
	t.hub.deps.Metrics.Subscriptions(0, -1)
	if err := stream.Close(); err != nil && !errors.Is(err, context.Canceled) {
		t.hub.deps.Logger.Warn("退订实时消息失败", "tenant_id", t.id.String(), "error", err)
	}
}

func (t *tenant) dispatch(update *Update) {
	copyOfUpdate := *update
	u := &copyOfUpdate
	t.mu.RLock()
	defer t.mu.RUnlock()
	switch u.Kind {
	case Task:
		for s := range t.tasks {
			s.deliver(u)
		}
	case PlatformAlarm:
		for s := range t.platform {
			s.deliver(u)
		}
	case Inbox:
		// users 以租户内登录用户分组。个人提示不查设备索引，也不向租户广播。
		for s := range t.users[u.Recipient] {
			s.deliver(u)
		}
	default:
		for s, k := range t.index[u.Device] {
			if k&u.Kind != 0 {
				s.deliver(u)
			}
		}
	}
}
