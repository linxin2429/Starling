package biz

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
)

// 配额仅保护共享容量。每个副本只在计数时同步其他副本的新增与所有已释放的额度（ADR-0044）。
type account struct {
	owner  string
	tenant uuid.UUID
}

type quota struct {
	limit  int64
	clock  clock.Clock
	repo   TimerRepo
	logger *slog.Logger

	mu        sync.Mutex
	states    map[account]*estimate
	nextSweep time.Time
}

type estimate struct {
	counted                     bool
	started, lastUsed, lastWarn time.Time
	cost                        time.Duration
	pending, reserved           int64

	// 同一账号只在一个租户事务内刷新。刷新期间提交的增量也要保留，
	// 防止它落在 SELECT 快照之后而少计，最坏只会保守高估一个有效期。
	refreshing             chan struct{}
	committedDuringRefresh int64
}

func (e *estimate) validUntil(limit int64) time.Time {
	ttl := 10 * time.Second
	if (e.pending+e.reserved)*5 >= limit*4 {
		ttl = time.Second
	}
	return e.started.Add(max(ttl, e.cost*20))
}

// reservation 和一次事务尝试同寿命。不能在租户事务提交前扣实配额。
type reservation struct {
	account
	amount  int64
	refused bool
}

func (q *quota) take(ctx context.Context, r *reservation) (bool, error) {
	for {
		q.mu.Lock()
		now := q.clock.Now()
		e := q.get(r.account, now)
		left := e.validUntil(q.limit).Sub(now)
		if e.counted && left > 0 && (left >= e.cost || e.refreshing != nil) {
			allowed := e.pending+e.reserved < q.limit
			if allowed {
				e.reserved++
				r.amount++
			} else {
				r.refused = true
			}
			q.mu.Unlock()
			return allowed, nil
		}
		if done := e.refreshing; done != nil {
			q.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		e.refreshing = make(chan struct{})
		q.mu.Unlock()

		n, err := q.repo.CountPending(ctx, r.tenant, r.owner, q.limit+1)

		q.mu.Lock()
		if err == nil {
			e.counted = true
			e.started = now
			e.cost = q.clock.Since(now)
			e.pending = n + e.committedDuringRefresh
		}
		e.committedDuringRefresh = 0
		close(e.refreshing)
		e.refreshing = nil
		q.mu.Unlock()
		if err != nil {
			return false, err
		}
	}
}

// get 在持锁时按需回收长期闲置的租户，避免后台协程和无界的租户缓存。
func (q *quota) get(key account, now time.Time) *estimate {
	if !now.Before(q.nextSweep) {
		for k, s := range q.states {
			if s.reserved == 0 && s.refreshing == nil && now.Sub(s.lastUsed) > time.Minute &&
				now.After(s.validUntil(q.limit)) {
				delete(q.states, k)
			}
		}
		q.nextSweep = now.Add(time.Minute)
	}
	if q.states[key] == nil {
		q.states[key] = &estimate{}
	}
	e := q.states[key]
	e.lastUsed = now
	return e
}

func (q *quota) finish(ctx context.Context, r *reservation, commit bool) {
	if r.amount == 0 && !r.refused {
		return
	}
	q.mu.Lock()
	now := q.clock.Now()
	e := q.get(r.account, now)
	e.reserved -= r.amount
	warn := commit && r.refused && (e.lastWarn.IsZero() || now.Sub(e.lastWarn) >= time.Minute)
	if commit {
		e.pending += r.amount
		if e.refreshing != nil {
			e.committedDuringRefresh += r.amount
		}
		if warn {
			e.lastWarn = now
		}
	}
	r.amount, r.refused = 0, false
	q.mu.Unlock()
	if warn {
		q.logger.WarnContext(ctx, "定时器配额已满", slog.String("owner", r.owner), slog.String("tenant_id", r.tenant.String()))
	}
}
