package quota

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// Counter 按账号缓存最近一次数据库计数及此后本副本的增量，零值可用。
// K 必须含租户标识。只适用于容忍一个有效期内跨副本误差的容量保护，不能用于计费或精确配额。
type Counter[K comparable] struct {
	mu        sync.Mutex // 保护 states、其中的每个估计值和 nextSweep。
	states    map[K]*estimate
	nextSweep time.Time
}

type estimate struct {
	counted, truncated          bool
	started, lastUsed, lastWarn time.Time
	cost                        time.Duration
	pending, reserved           int64

	// 刷新期间提交的增量也要保留，防止落在 SELECT 快照之后而少计。
	// 如果已被读到，最坏只会保守高估一个有效期。
	refreshing             chan struct{}
	committedDuringRefresh int64
}

func (e *estimate) validUntil(limit int64) time.Time {
	ttl := 10 * time.Second
	if e.pending+e.reserved >= limit-limit/5 {
		ttl = time.Second
	}
	return e.started.Add(max(ttl, e.cost*20))
}

func (e *estimate) usable(limit int64, now time.Time) bool {
	// 调高限额后，原先被 LIMIT 截断的计数不能作为还有余量的依据。
	if !e.counted || (e.truncated && e.pending < limit) {
		return false
	}
	left := e.validUntil(limit).Sub(now)
	return left > 0 && (left >= e.cost || e.refreshing != nil)
}

// Reservation 记录一个事务尝试中获准的名额，须经 Begin 创建。不得跨事务并发使用或复制。
type Reservation[K comparable] struct {
	counter *Counter[K]
	account K
	clock   clock.Clock
	count   func(context.Context, K, int64) (int64, error)
	amount  int64
	refused bool
}

// Begin 创建一个账号的预留记录，不访问存储。count 在调用方事务内按账号查询实际占用量，
// 可用传入的上界（限额加一）限制扫描行数。各次调用需共用同一时钟和计数口径。
func (c *Counter[K]) Begin(account K, clk clock.Clock,
	count func(context.Context, K, int64) (int64, error),
) *Reservation[K] {
	return &Reservation[K]{counter: c, account: account, clock: clk, count: count}
}

// Account 返回申请名额时的账号。
func (r *Reservation[K]) Account() K { return r.account }

// Take 按本次调用的限额尝试预留一个名额。相同账号只会有一个计数在途。
// 不论事务提交、回滚或重试，都要调用 Finish 结清本次尝试。
func (r *Reservation[K]) Take(ctx context.Context, limit int64) (bool, error) {
	if limit <= 0 || limit > MaxLimit {
		return false, errorx.InvalidField("limit", "无效的配额上限")
	}
	c := r.counter
	for {
		c.mu.Lock()
		now := r.clock.Now()
		e := c.get(r.account, now)
		if e.usable(limit, now) {
			allowed := e.pending+e.reserved < limit
			if allowed {
				e.reserved++
				r.amount++
			} else {
				r.refused = true
			}
			c.mu.Unlock()
			return allowed, nil
		}
		if done := e.refreshing; done != nil {
			c.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		e.refreshing = make(chan struct{})
		c.mu.Unlock()

		if err := r.refresh(ctx, e, limit, now); err != nil {
			return false, err
		}
	}
}

func (r *Reservation[K]) refresh(ctx context.Context, e *estimate, limit int64, now time.Time) error {
	c := r.counter
	n, err := r.count(ctx, r.account, limit+1)
	if err == nil && n < 0 {
		err = errorx.Internal(errorx.ReasonInternal, "配额计数不能为负")
	}
	c.mu.Lock()
	if err == nil {
		e.counted, e.truncated = true, n > limit
		e.started, e.cost = now, r.clock.Since(now)
		e.pending = min(n, limit+1) + e.committedDuringRefresh
	}
	e.committedDuringRefresh = 0
	close(e.refreshing)
	e.refreshing = nil
	c.mu.Unlock()

	return err
}

// get 持锁按需清理闲置账号。限额随调用变化，因此使用较长的有效期判断能否回收。
func (c *Counter[K]) get(key K, now time.Time) *estimate {
	if c.states == nil {
		c.states = make(map[K]*estimate)
	}
	if !now.Before(c.nextSweep) {
		maps.DeleteFunc(c.states, func(_ K, e *estimate) bool {
			return e.reserved == 0 && e.refreshing == nil && now.Sub(e.lastUsed) > time.Minute &&
				now.After(e.started.Add(max(10*time.Second, e.cost*20)))
		})
		c.nextSweep = now.Add(time.Minute)
	}
	if c.states[key] == nil {
		c.states[key] = &estimate{}
	}
	e := c.states[key]
	e.lastUsed = now
	return e
}

// Finish 在提交时转为本地增量，回滚时只归还名额。重复调用不重复扣减。
// 返回值表示已提交的事务发生过拒绝且应记录告警，同一账号每分钟最多一次。
func (r *Reservation[K]) Finish(commit bool) bool {
	if r.amount == 0 && !r.refused {
		return false
	}
	c := r.counter
	c.mu.Lock()
	defer c.mu.Unlock()
	now := r.clock.Now()
	e := c.get(r.account, now)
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
	return warn
}
