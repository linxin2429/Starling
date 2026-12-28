package ratelimit

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/internal/lru"
)

// DefaultLocalCapacity 是本地限流器默认保留的 key 数量。
const DefaultLocalCapacity = 100000

// LocalOption 定制 Local。
type LocalOption func(*Local)

// WithClock 注入时钟（默认系统时钟）。
func WithClock(c clock.Clock) LocalOption { return func(l *Local) { l.clk = c } }

// Local 是进程内按 key 的令牌桶限流器，可并发使用。
//
// key 数量超过容量时按 LRU 淘汰；被淘汰的 key 再次出现时从满桶开始，
// 因此容量应大于活跃 key 数（被淘汰意味着该 key 至少有容量个其他 key 更近被访问过）。
// 多实例部署时每个实例独立计数，需要全局配额时使用 Valkey。
type Local struct {
	clk     clock.Clock
	buckets *lru.Cache[string, *bucket]
}

type bucket struct {
	mu       sync.Mutex
	lim      *rate.Limiter
	limit    Limit
	refunded float64 // 已归还但尚未重新使用的令牌，计入突发上限
	fraction bool    // 改变速率后，原有余额可能无法用新速率的整数份额表示
	last     *reservation
	pending  []*reservation // 按已告知调用方的使用时刻排序，只保存未到期的预约
}

// reservation 在到期后只向后关联。桶只保留最后一次扣减，调用方丢弃撤销函数后，旧节点可被回收。
type reservation struct {
	at    time.Time
	n     int
	space float64 // 本次扣减至下次扣减前，桶能容纳的最小退款量
	next  *reservation
}

// NewLocal 创建本地限流器；capacity ≤ 0 时使用 DefaultLocalCapacity。
func NewLocal(capacity int, opts ...LocalOption) *Local {
	if capacity <= 0 {
		capacity = DefaultLocalCapacity
	}
	l := &Local{clk: clock.Real()}
	for _, o := range opts {
		o(l)
	}
	l.buckets = lru.New[string, *bucket](capacity, 0, nil)
	return l
}

// AllowN 实现 Limiter。
func (l *Local) AllowN(_ context.Context, key string, limit Limit, n int) (Result, error) {
	if err := validate(limit, n); err != nil {
		return Result{}, err
	}
	b := l.bucket(key, limit)
	b.mu.Lock()
	defer b.mu.Unlock()
	now := l.clk.Now()
	tokens := b.advance(now, limit)
	var delay time.Duration
	if n > 0 {
		delay, _ = b.wait(now, tokens, n)
		if delay == 0 {
			b.charge(now, n, nil)
			tokens -= float64(n)
		}
	}
	reset, remaining := b.wait(now, tokens, limit.Burst)
	return Result{
		Limit: limit, Allowed: delay == 0, RetryAfter: delay,
		Remaining:  max(int(math.Floor(remaining)), 0),
		ResetAfter: reset,
	}, nil
}

// ReserveN 与 AllowN 共用同一个令牌桶，立即预约 n 个令牌，返回使用前需等待的时长和撤销函数。
// 超过 maxWait 时不占额度，返回带 retry_after_ms 的 ErrRateLimited。n 和 maxWait 均不能为负。
// 调用方负责等待。只有放弃使用时才调用撤销函数（如后续桶拒绝），可重复调用。
// 归还的额度可供下一次预约使用，已经告知其他调用方的等待时长不变。
func (l *Local) ReserveN(key string, limit Limit, n int, maxWait time.Duration) (time.Duration, func(), error) {
	if err := validate(limit, n); err != nil {
		return 0, nil, err
	}
	if maxWait < 0 {
		return 0, nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "预约等待上限不能为负数")
	}
	if n == 0 {
		return 0, func() {}, nil
	}
	b := l.bucket(key, limit)
	b.mu.Lock()
	defer b.mu.Unlock()
	now := l.clk.Now()
	tokens := b.advance(now, limit)
	delay, _ := b.wait(now, tokens, n)
	if delay > maxWait || delay == rate.InfDuration {
		return 0, nil, Result{Limit: limit, RetryAfter: delay}.Err()
	}
	r := &reservation{n: n}
	if delay == 0 {
		b.charge(now, n, r)
	} else {
		r.at = now.Add(delay)
		i := len(b.pending)
		for i > 0 && b.pending[i-1].at.After(r.at) {
			i--
		}
		b.pending = slices.Insert(b.pending, i, r)
	}
	return delay, func() { b.cancel(r) }, nil
}

func (l *Local) bucket(key string, limit Limit) *bucket {
	return l.buckets.GetOrAdd(key, func() *bucket {
		return &bucket{lim: rate.NewLimiter(rate.Limit(limit.perSecond()), limit.Burst), limit: limit}
	})
}

// available 先计入自然补充。撤销较早的预约最多能把此时的桶补满，不能抹掉后来的扣减。
func (b *bucket) available(now time.Time) float64 {
	tokens := b.lim.TokensAt(now)
	burst := float64(b.limit.Burst)
	b.refunded = min(b.refunded, burst-tokens)
	tokens += b.refunded
	if tokens >= burst {
		b.last = nil
		b.fraction = false
	} else if b.last != nil {
		b.last.space = min(b.last.space, burst-tokens)
	}
	return tokens
}

// advance 在原预约时刻扣款。即使中途取消了其他请求，也不能让等待中的分片重复使用同一段带宽。
func (b *bucket) advance(now time.Time, limit Limit) float64 {
	for len(b.pending) > 0 && !b.pending[0].at.After(now) {
		r := b.pending[0]
		b.pending[0] = nil
		b.pending = b.pending[1:]
		b.available(r.at)
		b.charge(r.at, r.n, r)
	}
	if b.limit != limit {
		b.available(now)
		b.fraction = b.fraction || b.limit.Rate != limit.Rate || b.limit.Period != limit.Period
		b.lim.SetLimitAt(now, rate.Limit(limit.perSecond()))
		b.lim.SetBurstAt(now, limit.Burst)
		b.limit = limit
	}
	return b.available(now)
}

// wait 求不影响既有预约的最早使用时刻和当前可用量。以 now 为基准，统一换算为每纳秒
// 补充整数份额的单位，避免两段小数秒相加后把已经足额的预约误判为透支。
func (b *bucket) wait(now time.Time, tokens float64, n int) (delay time.Duration, remaining float64) {
	unit, speed := b.limit.units()
	tokens *= unit
	if !b.fraction {
		tokens = math.Round(tokens)
	}
	burst := float64(b.limit.Burst) * unit
	request := float64(n) * unit
	remaining = tokens
	original, candidate := tokens, tokens-request
	delay = refillTime(-candidate, speed)
	var spent float64
	for _, r := range b.pending {
		earned := float64(r.at.Sub(now)) * speed
		cost := float64(r.n) * unit
		spent += cost
		remaining = min(remaining, tokens+earned-spent)
		// 两个余额都扣除累计补充量，故满桶的上界是 burst-earned。
		original = min(original, burst-earned) - cost
		if original+earned < 0 {
			// 调低限额后，原预约本身就会透支，偿还前不能接受即时请求。
			remaining = 0
		}
		candidate = min(candidate, burst-earned) - cost
		if candidate+earned < 0 {
			// 插入后这笔旧预约会透支。推迟到它之前的任何时刻都无济于事，从它之后再试。
			candidate = original - request
			delay = refillTime(-candidate, speed)
		}
	}
	return delay, remaining / unit
}

func (b *bucket) charge(at time.Time, n int, r *reservation) {
	if r != nil {
		if b.last != nil {
			b.last.next = r
		}
		b.last = r
		r.at = time.Time{}
		r.space = math.Inf(1)
	}
	// 先使用退回的完整令牌。若预约后调小了突发上限，仍按原承诺全额扣减，差额由后续补充偿还。
	reuse := min(n, int(math.Floor(b.refunded)))
	b.refunded -= float64(reuse)
	n -= reuse
	if n > b.limit.Burst {
		b.lim.SetBurstAt(at, n)
		defer b.lim.SetBurstAt(at, b.limit.Burst)
	}
	if n > 0 {
		b.lim.ReserveN(at, n) // n 不超过当前上限，ReserveN 一定成功。
	}
}

func (b *bucket) cancel(r *reservation) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.n == 0 {
		return
	}
	refund := float64(r.n)
	r.n = 0
	if !r.at.IsZero() {
		i := slices.Index(b.pending, r)
		b.pending = slices.Delete(b.pending, i, i+1)
		return
	}
	// 沿途任一时刻已满的部分不能再次退回。满桶会断开旧链，防止旧预约抵扣此后的消费。
	for p := r; p != nil && refund > 0; p = p.next {
		refund = min(refund, p.space)
		p.space -= refund
		if p == b.last {
			b.refunded += refund
			return
		}
	}
}

// units 把 Rate/Period 约分，返回每个令牌的份额和每纳秒补充的份额。
// 例如 2 MiB/s 对应每字节 1953125 份，每纳秒补充 4096 份。
func (l Limit) units() (unit, speed float64) {
	a, b := int64(l.Period), int64(l.Rate)
	for b != 0 {
		a, b = b, a%b
	}
	return float64(int64(l.Period) / a), float64(int64(l.Rate) / a)
}

func refillTime(missing, speed float64) time.Duration {
	if missing <= 0 {
		return 0
	}
	wait := missing / speed
	if wait >= float64(rate.InfDuration) {
		return rate.InfDuration
	}
	return time.Duration(math.Ceil(wait))
}

// Len 返回当前跟踪的 key 数量。
func (l *Local) Len() int { return l.buckets.Len() }
