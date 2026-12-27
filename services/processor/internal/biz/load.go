package biz

import (
	"container/list"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	bypassWindow      = 30 * time.Second
	saturationWindow  = time.Second
	backlogAge        = 500 * time.Millisecond
	backlogWindow     = 500 * time.Millisecond
	initialCost       = 10 * time.Millisecond
	maxDebt           = 15 * time.Minute
	maxTrackedTenants = 10000
)

// tenantLoad 的 active 是全部未完成的调用，main 只含主消费的调用。
// full 是 main 开始多于名额的时刻，回到名额以内时清零。
type tenantLoad struct {
	id              uuid.UUID
	active          int
	main            int
	full            time.Time
	bypass, updated time.Time
	average, debt   time.Duration
}

// backlog 是主消费在相邻两个窗口内各批最早消息的最大年龄。
type backlog struct {
	start             time.Time
	previous, current time.Duration
}

func (b *backlog) observe(age time.Duration, now time.Time) {
	switch elapsed := now.Sub(b.start); {
	case elapsed >= 2*backlogWindow:
		*b = backlog{start: now}
	case elapsed >= backlogWindow:
		*b = backlog{start: now, previous: b.current}
	}
	b.current = max(b.current, age)
}

// draining 表示积压每个窗口至少缩短十分之一，按这个速度 5 秒内就能追上。
func (b *backlog) draining() bool {
	return b.previous > 0 && b.current <= b.previous-b.previous/10
}

type scriptLoad struct {
	mu                 sync.Mutex
	backlog            backlog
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

// observe 记录主消费一批中最早消息的年龄，返回是否已经积压。
func (s *scriptLoad) observe(age time.Duration, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.backlog.observe(age, now)
	return age > backlogAge
}

// admit 在等待配额之前计入未完成调用。重试消费也计入，但始终允许尝试补处理。
// 依赖停顿后各批同时追赶，调用也会持续排队。积压没有随之缩短，才说明该租户的脚本供不应求。
func (s *scriptLoad) admit(id uuid.UUID, pool string, n int, now time.Time, lagging, retry bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tenant(id)
	switch {
	case !retry && now.Before(t.bypass):
		return ErrTenantOverloaded
	case !retry && lagging && !t.full.IsZero() && now.Sub(t.full) >= saturationWindow && !s.backlog.draining():
		t.bypass = now.Add(bypassWindow)
		return ErrTenantOverloaded
	case !retry && lagging && s.active[pool]+n > s.perPool:
		return ErrPoolUnavailable
	default:
		t.active += n
		if !retry {
			t.main += n
			if t.main > s.perTenant && t.full.IsZero() {
				t.full = now
			}
		}
		s.active[pool] += n
		return nil
	}
}

func (s *scriptLoad) finish(id uuid.UUID, pool string, now time.Time, retry, busy bool, cost time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t := s.tenant(id)
	t.active--
	s.active[pool]--
	if !retry {
		t.main--
		if t.main <= s.perTenant {
			t.full = time.Time{}
		}
		if busy {
			t.bypass = now.Add(bypassWindow)
		}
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
