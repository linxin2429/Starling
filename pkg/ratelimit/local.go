package ratelimit

import (
	"context"
	"math"
	"sync"
	"time"

	"golang.org/x/time/rate"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/internal/lru"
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
	mu    sync.Mutex
	lim   *rate.Limiter
	limit Limit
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
	b := l.buckets.GetOrAdd(key, func() *bucket {
		return &bucket{lim: rate.NewLimiter(rate.Limit(limit.perSecond()), limit.Burst), limit: limit}
	})
	b.mu.Lock()
	defer b.mu.Unlock()
	now := l.clk.Now()    // 在锁内取时间，保证同一 key 的判定时间单调
	if b.limit != limit { // 规则变更（如热更新阈值）时就地调整，保留已消耗的令牌
		b.lim.SetLimitAt(now, rate.Limit(limit.perSecond()))
		b.lim.SetBurstAt(now, limit.Burst)
		b.limit = limit
	}
	res := Result{Limit: limit, Allowed: true}
	if n > 0 {
		r := b.lim.ReserveN(now, n) // n ≤ Burst 已校验，r.OK() 恒为 true
		if delay := r.DelayFrom(now); delay > 0 {
			r.CancelAt(now)
			res.Allowed, res.RetryAfter = false, delay
		}
	}
	tokens := b.lim.TokensAt(now)
	res.Remaining = max(int(math.Floor(tokens)), 0)
	missing := float64(limit.Burst) - tokens
	if missing > 0 {
		res.ResetAfter = time.Duration(missing / limit.perSecond() * float64(time.Second))
	}
	return res, nil
}

// Len 返回当前跟踪的 key 数量。
func (l *Local) Len() int { return l.buckets.Len() }
