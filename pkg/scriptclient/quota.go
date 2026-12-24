package scriptclient

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

// quota 在所有批量入口之间共享租户配额。只有正在调用或等待的租户占用一个表项。
type quota struct {
	clock clock.Clock
	wait  time.Duration
	limit int

	mu    sync.Mutex
	users map[uuid.UUID]*slots
}

type slots struct {
	active chan struct{}
	refs   int
}

func (q *quota) borrow(id uuid.UUID) *slots {
	q.mu.Lock()
	defer q.mu.Unlock()
	u := q.users[id]
	if u == nil {
		u = &slots{active: make(chan struct{}, q.limit)}
		q.users[id] = u
	}
	u.refs++
	return u
}

func (q *quota) release(id uuid.UUID, u *slots) {
	q.mu.Lock()
	defer q.mu.Unlock()
	u.refs--
	if u.refs == 0 {
		delete(q.users, id)
	}
}

// acquire 先取租户名额，再取池名额。两个队列共用同一个绝对截止时间。
func (q *quota) acquire(ctx context.Context, id uuid.UUID, pool chan struct{}, until time.Time) (func(), error) {
	u := q.borrow(id)
	if err := q.take(ctx, u.active, until, ErrTenantOverloaded); err != nil {
		q.release(id, u)
		return nil, err
	}
	if pool != nil {
		if err := q.take(ctx, pool, until, ErrNotSent); err != nil {
			<-u.active
			q.release(id, u)
			return nil, err
		}
	}
	return func() {
		if pool != nil {
			<-pool
		}
		<-u.active
		q.release(id, u)
	}, nil
}

func (q *quota) take(ctx context.Context, sem chan struct{}, until time.Time, exhausted error) error {
	if err := ctx.Err(); err != nil {
		return unsent(err)
	}
	left := q.clock.Until(until)
	if left <= 0 {
		return exhausted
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
		return exhausted
	case sem <- struct{}{}:
		// 等待结束与名额释放可能同时发生，仍以原始截止时间为准。
		if q.clock.Until(until) <= 0 {
			<-sem
			return exhausted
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
