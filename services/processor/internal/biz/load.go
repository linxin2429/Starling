package biz

import (
	"container/list"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	bypassWindow      = 30 * time.Second
	initialCost       = 10 * time.Millisecond
	maxDebt           = 15 * time.Minute
	maxTrackedTenants = 10000
)

type tenantLoad struct {
	id              uuid.UUID
	active          int
	bypass, updated time.Time
	average, debt   time.Duration
}

type scriptLoad struct {
	mu                 sync.Mutex
	perTenant, perPool int
	recent             list.List
	tenants            map[uuid.UUID]*list.Element
	active             map[string]int
	used, limit        int64
}

func newScriptLoad(perTenant, perPool int) *scriptLoad {
	return &scriptLoad{
		perTenant: perTenant, perPool: perPool, tenants: make(map[uuid.UUID]*list.Element),
		active: make(map[string]int), limit: 1 << 30,
	}
}

func (s *scriptLoad) tenant(id uuid.UUID) *tenantLoad {
	if elem := s.tenants[id]; elem != nil {
		s.recent.MoveToFront(elem)
		t, _ := elem.Value.(*tenantLoad)
		return t
	}
	for e := s.recent.Back(); e != nil && len(s.tenants) >= maxTrackedTenants; e = e.Prev() {
		t, _ := e.Value.(*tenantLoad)
		if t.active == 0 {
			delete(s.tenants, t.id)
			s.recent.Remove(e)
			break
		}
	}
	t := &tenantLoad{id: id}
	s.tenants[id] = s.recent.PushFront(t)
	return t
}

// admit 在等待配额之前计入未完成调用。重试消费也计入，但始终允许尝试补处理。
func (s *scriptLoad) admit(id uuid.UUID, pool string, n int, now time.Time, lagging, retry bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tenant(id)
	switch {
	case !retry && now.Before(t.bypass):
		return ErrTenantOverloaded
	case !retry && lagging && t.active+n > s.perTenant:
		t.bypass = now.Add(bypassWindow)
		return ErrTenantOverloaded
	case !retry && lagging && s.active[pool]+n > s.perPool:
		return ErrPoolUnavailable
	default:
		t.active += n
		s.active[pool] += n
		return nil
	}
}

func (s *scriptLoad) finish(id uuid.UUID, pool string, now time.Time, busy bool, cost time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tenant(id)
	t.active--
	s.active[pool]--
	if busy {
		t.bypass = now.Add(bypassWindow)
	}
	if cost > 0 {
		if t.average == 0 {
			t.average = cost
		} else {
			t.average = (7*t.average + cost) / 8
		}
	}
}

// reserve 把本次写入先算入用量，下一次采样再以实际值校正。平台故障不受过载配额限制。
func (s *scriptLoad) reserve(id uuid.UUID, size int64, now time.Time, overload bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if overload {
		if s.used+size > s.limit {
			return false
		}
		t := s.tenant(id)
		t.debt = max(0, t.debt-now.Sub(t.updated))
		t.updated = now
		cost := initialCost
		if t.average > 0 {
			cost = 2 * t.average / time.Duration(s.perTenant)
		}
		if t.debt+cost > maxDebt {
			return false
		}
		t.debt += cost
	}
	s.used += size
	return true
}

// SetRetryUsage 用最近一次 SCRIPT_RETRY 流信息刷新用量，预留一半容量给平台故障。
func (p *Pipeline) SetRetryUsage(used, capacity int64) {
	p.load.mu.Lock()
	defer p.load.mu.Unlock()
	p.load.used = used
	if capacity > 0 {
		p.load.limit = capacity / 2
	}
}
