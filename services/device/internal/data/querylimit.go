package data

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// queryWait 是名额占满时的等待上限。单次按设备 ID 的解析约 2ms，等待足以吸收同一租户的瞬时并发；
// 名额被慢查询长时间占用时，超过此时长即拒绝。
const queryWait = 200 * time.Millisecond

// QueryLimiter 实现 biz.QueryLimiter：每副本按「租户 × 类别」限制同时执行（含等待查询池连接）的范围查询（D16）。
// 名额占满时按到达顺序等待至多 queryWait，仍没有名额则返回 RATE_LIMITED 并计入 iot_device_query_rejections_total；
// 不设跨租户的总名额，查询池占满时其他租户的请求按到达顺序等待连接（pgxpool 的获取为 FIFO），不会因别的租户被拒。
type QueryLimiter struct {
	limit      int
	retryAfter time.Duration
	metrics    *Metrics

	mu    sync.Mutex
	slots map[queryKey]*querySlots // 由 mu 保护；没有请求持有或等待时即删除，内存只与在途查询数有关
}

// queryKey 是计数的键。
type queryKey struct {
	tenant uuid.UUID
	op     biz.QueryOp
}

// querySlots 是一个键的名额。
type querySlots struct {
	held chan struct{} // 容量为名额上限；阻塞的发送方按到达顺序取得名额
	refs int           // 持有与等待名额的请求数，由 QueryLimiter.mu 保护
}

var _ biz.QueryLimiter = (*QueryLimiter)(nil)

// NewQueryLimiter 创建按租户的范围查询并发限制：limit 为每租户每类别的上限（query.concurrency_per_tenant），
// retryAfter 为被拒时建议的重试等待（取查询池的语句超时：至多等到本租户的某条查询结束）。
func NewQueryLimiter(limit int, retryAfter time.Duration, m *Metrics) *QueryLimiter {
	return &QueryLimiter{limit: limit, retryAfter: retryAfter, metrics: m, slots: make(map[queryKey]*querySlots)}
}

// Acquire 实现 biz.QueryLimiter。返回的 release 可重复调用，只有第一次生效。
func (l *QueryLimiter) Acquire(ctx context.Context, tenantID uuid.UUID, op biz.QueryOp) (func(), error) {
	k := queryKey{tenant: tenantID, op: op}
	s := l.join(k)
	wait, cancel := context.WithTimeout(ctx, queryWait)
	defer cancel()
	select {
	case s.held <- struct{}{}:
		return sync.OnceFunc(func() {
			<-s.held
			l.leave(k, s)
		}), nil
	case <-wait.Done():
	}
	l.leave(k, s)
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("等待范围查询名额: %w", err)
	}
	l.metrics.QueryRejected(op)
	return nil, biz.RateLimited(l.retryAfter)
}

func (l *QueryLimiter) join(k queryKey) *querySlots {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.slots[k]
	if s == nil {
		s = &querySlots{held: make(chan struct{}, l.limit)}
		l.slots[k] = s
	}
	s.refs++
	return s
}

func (l *QueryLimiter) leave(k queryKey, s *querySlots) {
	l.mu.Lock()
	defer l.mu.Unlock()
	s.refs--
	if s.refs == 0 {
		delete(l.slots, k)
	}
}
