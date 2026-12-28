package scriptclient

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

// quota 在所有批量入口之间共享租户配额。只有正在调用的租户占用一个表项。
// 名额占满时按到达次序排队，空出的名额直接交给队首，并让它带上可以合并的其他调用。
type quota struct {
	clock clock.Clock
	wait  time.Duration
	limit int

	mu    sync.Mutex
	users map[uuid.UUID]*lane
}

// lane 是一个租户的名额与等待队列。队列非空时名额一定已占满。
type lane struct {
	active  int
	waiting []*ticket
}

type stage uint8

const (
	queued  stage = iota
	granted       // 得到名额，由自己发出请求
	merged        // 输入已并入其他调用
)

// ticket 是一次排队的批量调用。in 已通过校验，不超过单次请求的上限。
type ticket struct {
	ref       ScriptRef
	requestID uuid.UUID
	method    method
	in        []Input
	bytes     int
	stage     stage
	grant     chan []*ticket // 得到名额时收到并入本次的其他调用
	done      chan answer    // 并入其他调用时收到自己的结果
}

// answer 是代为执行的结果。requeue 表示请求没有发出，应重新排队。
type answer struct {
	out     []Output
	result  result
	requeue bool
}

func newTicket(ref ScriptRef, method method, in []Input) *ticket {
	t := &ticket{ref: ref, method: method, in: in, grant: make(chan []*ticket, 1), done: make(chan answer, 1)}
	for _, item := range in {
		t.bytes += len(item.Data)
	}
	return t
}

// requeue 让被合并的调用重新排队，各自沿用原来的等待截止时间。
func requeue(tickets []*ticket) {
	for _, t := range tickets {
		t.done <- answer{requeue: true}
	}
}

// enter 取得租户名额。返回的 answer 非空时，本次调用已由其他调用代为执行。
func (q *quota) enter(ctx context.Context, t *ticket, until time.Time) ([]*ticket, *answer, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, unsent(err)
	}
	left := q.clock.Until(until)
	if left <= 0 {
		return nil, nil, ErrTenantOverloaded
	}
	if q.join(t) {
		return nil, nil, nil
	}
	timer := q.clock.NewTimer(left)
	defer timer.Stop()
	exhausted := ErrTenantOverloaded
	select {
	case group := <-t.grant:
		// 等待结束与名额释放可能同时发生，仍以原始截止时间为准。
		if q.clock.Until(until) > 0 {
			return group, nil, nil
		}
		requeue(group)
		q.leave(t.ref.TenantID)
		return nil, nil, exhausted
	case a := <-t.done:
		return nil, &a, nil
	case <-ctx.Done():
		exhausted = unsent(ctx.Err())
	case <-timer.C():
	}
	switch q.withdraw(t) {
	case granted:
		requeue(<-t.grant)
		q.leave(t.ref.TenantID)
	case merged:
		// 输入已随其他调用发出，等待时限不再适用。
		select {
		case a := <-t.done:
			return nil, &a, nil
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, nil, ctx.Err()
			}
			return nil, nil, ErrPoolUnavailable
		}
	case queued:
	}
	return nil, nil, exhausted
}

// join 有空闲名额时立即占用，否则排队。
func (q *quota) join(t *ticket) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	l := q.users[t.ref.TenantID]
	if l == nil {
		l = new(lane)
		q.users[t.ref.TenantID] = l
	}
	if l.active < q.limit {
		l.active++
		t.stage = granted
		return true
	}
	t.stage = queued
	l.waiting = append(l.waiting, t)
	return false
}

// withdraw 放弃排队，返回放弃时所处的阶段。只有仍在队列中时才需要移除。
func (q *quota) withdraw(t *ticket) stage {
	q.mu.Lock()
	defer q.mu.Unlock()
	if t.stage == queued {
		l := q.users[t.ref.TenantID]
		l.waiting = slices.DeleteFunc(l.waiting, func(w *ticket) bool { return w == t })
	}
	return t.stage
}

// leave 归还名额。有调用在等待时直接交给队首，不经过空闲状态，后来者不能插队。
func (q *quota) leave(id uuid.UUID) {
	q.mu.Lock()
	defer q.mu.Unlock()
	l := q.users[id]
	if len(l.waiting) == 0 {
		l.active--
		if l.active == 0 {
			delete(q.users, id)
		}
		return
	}
	head := l.waiting[0]
	head.stage = granted
	var group []*ticket
	count, size := len(head.in), head.bytes
	l.waiting = slices.DeleteFunc(l.waiting, func(t *ticket) bool {
		if t == head {
			return true
		}
		// 规则的批次有独立请求键，不能因等待名额而与其他动作重组。
		if t.method == transformRule || t.ref != head.ref || t.method != head.method ||
			count+len(t.in) > maxItems || size+t.bytes > maxBytes {
			return false
		}
		count += len(t.in)
		size += t.bytes
		t.stage = merged
		group = append(group, t)
		return true
	})
	head.grant <- group
}

// take 取得池名额或串行通道，与租户名额共用同一个绝对截止时间。
func (q *quota) take(ctx context.Context, sem chan struct{}, until time.Time) error {
	if err := ctx.Err(); err != nil {
		return unsent(err)
	}
	left := q.clock.Until(until)
	if left <= 0 {
		return ErrNotSent
	}
	select {
	case sem <- struct{}{}:
		return nil
	default:
	}
	timer := q.clock.NewTimer(left)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return unsent(ctx.Err())
	case <-timer.C():
		return ErrNotSent
	case sem <- struct{}{}:
		// 等待结束与名额释放可能同时发生，仍以原始截止时间为准。
		if q.clock.Until(until) <= 0 {
			<-sem
			return ErrNotSent
		}
		return nil
	}
}

func unsent(err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	return ErrNotSent
}
