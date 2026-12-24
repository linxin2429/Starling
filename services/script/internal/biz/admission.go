package biz

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

// Limits 包含副本与租户两级的准入和执行上限。
type Limits struct {
	Slots, PendingBatches, PendingBytes          int
	TenantConcurrency, TenantQueued, TenantBytes int
}

type admission struct {
	mu                      sync.Mutex
	clk                     clock.Clock
	limits                  Limits
	batches, bytes, running int
	activeTenants           int
	tenants                 map[uuid.UUID]*tenant
	queue                   []*ticket
}

type tenant struct {
	batches, bytes, running int
	draft                   bool
	occupied                time.Duration
	since                   time.Time
}

// occupiedAt 是该租户有任意批次在执行的累计时长，同一时段只计算一次。
func (t *tenant) occupiedAt(now time.Time) time.Duration {
	if t.running == 0 {
		return t.occupied
	}
	return t.occupied + now.Sub(t.since)
}

type ticket struct {
	a      *admission
	id     uuid.UUID
	tenant *tenant
	bytes  int
	draft  bool
	turn   chan struct{}
}

func newAdmission(clk clock.Clock, limits Limits) *admission {
	return &admission{clk: clk, limits: limits, tenants: make(map[uuid.UUID]*tenant)}
}

func (a *admission) admit(id uuid.UUID, n int, draft bool) (*ticket, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	t := a.tenants[id]
	if t == nil {
		t = &tenant{}
	}
	l := a.limits
	if (draft && t.draft) || t.batches >= l.TenantConcurrency+l.TenantQueued || n > l.TenantBytes-t.bytes {
		return nil, ErrTenantBusy
	}
	if a.batches >= l.PendingBatches || n > l.PendingBytes-a.bytes {
		return nil, ErrUnavailable
	}
	a.tenants[id] = t
	a.batches++
	a.bytes += n
	t.batches++
	t.bytes += n
	t.draft = t.draft || draft
	return &ticket{a: a, id: id, tenant: t, bytes: n, draft: draft, turn: make(chan struct{})}, nil
}

// finish 归还准入名额。子进程可能仍在更换，执行名额由 release 单独归还。
func (t *ticket) finish() {
	a := t.a
	a.mu.Lock()
	defer a.mu.Unlock()
	a.batches--
	a.bytes -= t.bytes
	t.tenant.batches--
	t.tenant.bytes -= t.bytes
	if t.draft {
		t.tenant.draft = false
	}
	t.removeIfIdle()
	// 该租户最后一批可能刚取得使用保留槽位的资格。
	if t.tenant.batches == 1 && t.tenant.running == 0 {
		a.dispatch()
	}
}

func (t *ticket) removeIfIdle() {
	if t.tenant.batches == 0 && t.tenant.running == 0 {
		delete(t.a.tenants, t.id)
	}
}

func (t *ticket) wait(ctx context.Context, prep time.Duration) error {
	a := t.a
	a.mu.Lock()
	before := t.tenant.occupiedAt(a.clk.Now())
	a.queue = append(a.queue, t)
	a.dispatch()
	a.mu.Unlock()
	select {
	case <-t.turn:
		return nil
	case <-ctx.Done():
		a.mu.Lock()
		defer a.mu.Unlock()
		i := slices.Index(a.queue, t)
		if i < 0 {
			// 分配和取消同时发生，调用方已持有执行名额，须走正常释放路径。
			return nil
		}
		a.queue = slices.Delete(a.queue, i, i+1)
		if t.tenant.occupiedAt(a.clk.Now())-before > prep/2 {
			return ErrTenantBusy
		}
		return ErrUnavailable
	}
}

func (t *ticket) release() {
	a := t.a
	a.mu.Lock()
	defer a.mu.Unlock()
	a.running--
	if t.tenant.running == 1 {
		t.tenant.occupied = t.tenant.occupiedAt(a.clk.Now())
		a.activeTenants--
	}
	t.tenant.running--
	t.removeIfIdle()
	a.dispatch()
}

// dispatch 选择执行数最少的租户，数量相同时遵循入队顺序。始终为尚无执行的租户保留最后一个槽位。
func (a *admission) dispatch() {
	for a.running < a.limits.Slots && len(a.queue) > 0 {
		index := a.next()
		if index < 0 {
			return
		}
		t := a.queue[index]
		a.queue = slices.Delete(a.queue, index, index+1)
		if t.tenant.running == 0 {
			t.tenant.since = a.clk.Now()
			a.activeTenants++
		}
		t.tenant.running++
		a.running++
		close(t.turn)
	}
}

func (a *admission) next() int {
	least := a.limits.TenantConcurrency
	last := a.running == a.limits.Slots-1
	if last {
		least = 1
	}
	singleOnly := last && a.activeTenants > 1 && a.activeTenants < a.running
	index := -1
	for i, t := range a.queue {
		// A 已执行两批、B 执行一批时，不能再让同样积压多批的 C 占满四槽。
		// 保留给单批租户，A 归还一槽时 C 按原顺序优先取得名额。
		if singleOnly && t.tenant.batches > 1 {
			continue
		}
		if t.tenant.running < least {
			least, index = t.tenant.running, i
			if least == 0 {
				break
			}
		}
	}
	return index
}
