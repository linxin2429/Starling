package biz

import (
	"maps"
	"slices"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/principal"
)

type visibility struct {
	allowed bool
	checked time.Time
}

type pendingRequest struct {
	sub      Subscription
	id       string
	deadline time.Time
	waiting  map[uuid.UUID]struct{}
	resolved map[uuid.UUID]visibility
}

func (p *pendingRequest) restart() {
	p.waiting = make(map[uuid.UUID]struct{}, len(p.sub.Devices))
	for _, id := range p.sub.Devices {
		p.waiting[id] = struct{}{}
	}
	p.resolved = make(map[uuid.UUID]visibility, len(p.waiting))
}

// Subscribe 发起订阅，旧订阅持续生效到新请求完成。设备解析不阻塞读协程。
func (s *Session) Subscribe(requestID string, sub Subscription) {
	t := s.tenant.Load()
	if t == nil {
		s.terminate(failure(requestID, ErrUnauthorized))
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.canChange(t, requestID) {
		return
	}
	if s.tokenPending || s.paused&reauthentication != 0 {
		s.replyLocked(requestID, nil, ErrRefresh)
		return
	}
	s.supersede(sub.ID)
	p := &pendingRequest{sub: sub, id: requestID, deadline: s.now().Add(10 * time.Second)}
	p.restart()
	s.pending[sub.ID] = p
	if err := t.reserveLocked(s); err != nil {
		delete(s.pending, sub.ID)
		t.recountLocked(s)
		s.scheduleRefreshLocked()
		s.replyLocked(requestID, nil, err)
		return
	}
	if s.scope.Scope == principal.ScopeUnspecified {
		for id := range p.waiting {
			p.resolved[id] = visibility{checked: s.now()}
		}
		clear(p.waiting)
	}
	if len(p.waiting) == 0 {
		t.applySubscriptionLocked(s, p)
		return
	}
	signal(t.resolve)
}

// Unsubscribe 取消已生效及解析中的同名订阅。目标不存在时也返回成功。
func (s *Session) Unsubscribe(requestID, id string) {
	t := s.tenant.Load()
	if t == nil {
		s.terminate(failure(requestID, ErrUnauthorized))
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.canChange(t, requestID) {
		return
	}
	s.supersede(id)
	delete(s.subs, id)
	delete(s.changed, id)
	t.reindexLocked(s)
	t.recountLocked(s)
	s.replyLocked(requestID, &SubscriptionStatus{ID: id}, nil)
}

func (s *Session) canChange(t *tenant, id string) bool {
	if s.ending != nil {
		return false
	}
	if !s.active || s.tenant.Load() != t {
		s.closeLocked(failure(id, ErrUnauthorized))
		return false
	}
	return true
}

func (s *Session) supersede(id string) {
	if p := s.pending[id]; p != nil {
		delete(s.pending, id)
		s.replyLocked(p.id, nil, errConflict)
	}
}

func (s *Session) replyLocked(id string, status *SubscriptionStatus, err error) {
	if s.conn.SSE {
		if err != nil {
			s.closeLocked(failure(id, err))
		}
		signal(s.wake)
		return
	}
	s.respondLocked(Control{RequestID: id, Subscription: status, Err: err})
}

func (s *Session) statusFor(sub Subscription) *SubscriptionStatus {
	result := &SubscriptionStatus{ID: sub.ID, Active: sub.Types & s.access.types, Denied: sub.Types &^ s.access.types}
	for _, id := range sub.Devices {
		if !s.known[id].allowed {
			result.Unavailable = append(result.Unavailable, id)
		}
	}
	return result
}

func (s *Session) counts() (subs, devices int) {
	// 替换时只计算完成后的请求集合，并至少为仍在生效的设备保留名额。
	all := make(map[uuid.UUID]struct{})
	for id, q := range s.subs {
		if s.pending[id] != nil {
			continue
		}
		subs++
		for _, device := range q.Devices {
			all[device] = struct{}{}
		}
	}
	for _, p := range s.pending {
		subs++
		for _, id := range p.sub.Devices {
			all[id] = struct{}{}
		}
	}
	return subs, max(len(all), len(s.known))
}

func (t *tenant) reserveLocked(s *Session) error {
	n, count := s.counts()
	c := t.hub.opts.Capacity
	switch {
	case n > c.SubscriptionsPerConnection:
		return quota("subscriptions_per_connection", c.SubscriptionsPerConnection)
	case count > c.DevicesPerConnection:
		return quota("devices_per_connection", c.DevicesPerConnection)
	case t.devices+count-s.quota > c.DeviceSubscriptionsPerTenant:
		return quota("device_subscriptions_per_tenant", c.DeviceSubscriptionsPerTenant)
	case !t.adjustDevicesLocked(s, count):
		return ErrUnavailable
	default:
		return nil
	}
}

// 失败、取消或替换后的释放路径只归还名额，不会从别的租户借用。
func (t *tenant) recountLocked(s *Session) {
	_, n := s.counts()
	t.adjustDevicesLocked(s, min(n, s.quota))
	// 已取消或超时的请求不能让失败设备的退避记录随连接寿命无限增长。
	maps.DeleteFunc(s.deferred, func(id uuid.UUID, _ backoff) bool {
		if _, ok := s.known[id]; ok {
			return false
		}
		for _, p := range s.pending {
			if _, ok := p.waiting[id]; ok {
				return false
			}
		}
		return true
	})
}

func (t *tenant) adjustDevicesLocked(s *Session, count int) bool {
	delta := count - s.quota
	if delta == 0 {
		return true
	}
	for {
		before := t.hub.devices.Load()
		after := before + int64(delta)
		if after > int64(t.hub.opts.Capacity.DeviceSubscriptions) {
			return false
		}
		if t.hub.devices.CompareAndSwap(before, after) {
			break
		}
	}
	t.devices += delta
	s.quota = count
	t.hub.deps.Metrics.Subscriptions(delta, 0)
	return true
}

func (t *tenant) applySubscriptionLocked(s *Session, p *pendingRequest) {
	delete(s.pending, p.sub.ID)
	previous, exists := s.subs[p.sub.ID]
	s.subs[p.sub.ID] = p.sub
	// 两个并发替换可能按任意次序完成。中间态不能越过请求配额。
	requested := s.requested()
	if err := t.reserveActiveLocked(s, len(requested)); err != nil {
		if exists {
			s.subs[p.sub.ID] = previous
		} else {
			delete(s.subs, p.sub.ID)
		}
		t.recountLocked(s)
		s.scheduleRefreshLocked()
		s.replyLocked(p.id, nil, err)
		return
	}
	for id, v := range p.resolved {
		if !s.known[id].checked.After(v.checked) {
			s.observeLocked(id, v)
			delete(s.refresh, id)
		}
	}
	delete(s.changed, p.sub.ID)
	t.reindexLocked(s)
	t.recountLocked(s)
	s.replyLocked(p.id, s.statusFor(p.sub), nil)
}

func (t *tenant) reserveActiveLocked(s *Session, count int) error {
	if count <= s.quota {
		return nil
	}
	c := t.hub.opts.Capacity
	if count > c.DevicesPerConnection {
		return quota("devices_per_connection", c.DevicesPerConnection)
	}
	if t.devices+count-s.quota > c.DeviceSubscriptionsPerTenant {
		return quota("device_subscriptions_per_tenant", c.DeviceSubscriptionsPerTenant)
	}
	if !t.adjustDevicesLocked(s, count) {
		return ErrUnavailable
	}
	return nil
}

func (s *Session) observeLocked(id uuid.UUID, v visibility) {
	if old, ok := s.known[id]; ok && old.allowed != v.allowed {
		for key, q := range s.subs {
			if slices.Contains(q.Devices, id) {
				s.changed[key] = true
			}
		}
	}
	s.known[id] = v
}

func (s *Session) requested() map[uuid.UUID]Kind {
	all := make(map[uuid.UUID]Kind, len(s.known))
	for _, sub := range s.subs {
		for _, id := range sub.Devices {
			all[id] |= sub.Types & deviceKinds
		}
	}
	return all
}

func (t *tenant) unindexLocked(s *Session) {
	delete(t.tasks, s)
	delete(t.platform, s)
	for id := range s.visible {
		delete(t.index[id], s)
		if len(t.index[id]) == 0 {
			delete(t.index, id)
		}
	}
	clear(s.visible)
}

// 原子更新设备索引及允许的类型。恢复前必须清掉权限收窄后不可见的积压。
func (t *tenant) reindexLocked(s *Session) {
	t.unindexLocked(s)
	s.types = 0
	for _, sub := range s.subs {
		s.types |= sub.Types & s.access.types
	}
	if s.types&Task != 0 {
		t.tasks[s] = struct{}{}
	}
	if s.types&PlatformAlarm != 0 {
		t.platform[s] = struct{}{}
	}
	requested := s.requested()
	maps.DeleteFunc(s.known, func(id uuid.UUID, _ visibility) bool { return requested[id] == 0 })
	maps.DeleteFunc(s.refresh, func(id uuid.UUID, _ struct{}) bool { return requested[id] == 0 })
	for id, types := range requested {
		mask := types & s.access.types
		if mask == 0 || !s.known[id].allowed {
			continue
		}
		s.visible[id] = mask
		if t.index[id] == nil {
			t.index[id] = make(map[*Session]Kind)
		}
		t.index[id][s] = mask
	}
	s.filterLocked()
	s.scheduleRefreshLocked()
	signal(s.wake)
	signal(t.resolve)
}
