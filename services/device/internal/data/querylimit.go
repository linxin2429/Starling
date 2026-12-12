package data

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// QueryLimiter 实现 biz.QueryLimiter：每副本按「租户 × 类别」计数同时执行（含等待查询池连接）的范围查询（D16）。
// 本租户本类别超出上限时立即返回 RATE_LIMITED 并计入 iot_device_query_rejections_total；不设跨租户的总名额，
// 查询池占满时其他租户的请求按到达顺序等待连接（pgxpool 的获取为 FIFO），不会因别的租户被拒。
type QueryLimiter struct {
	limit      int
	retryAfter time.Duration
	metrics    *Metrics

	mu       sync.Mutex
	inFlight map[queryKey]int // 由 mu 保护；计数归零即删除，内存只与在途查询数有关
}

// queryKey 是计数的键。
type queryKey struct {
	tenant uuid.UUID
	op     biz.QueryOp
}

var _ biz.QueryLimiter = (*QueryLimiter)(nil)

// NewQueryLimiter 创建按租户的范围查询并发限制：limit 为每租户每类别的上限（query.concurrency_per_tenant），
// retryAfter 为被拒时建议的重试等待（取查询池的语句超时：至多等到本租户的某条查询结束）。
func NewQueryLimiter(limit int, retryAfter time.Duration, m *Metrics) *QueryLimiter {
	return &QueryLimiter{limit: limit, retryAfter: retryAfter, metrics: m, inFlight: make(map[queryKey]int)}
}

// Acquire 实现 biz.QueryLimiter。返回的 release 可重复调用，只有第一次生效。
func (l *QueryLimiter) Acquire(_ context.Context, tenantID uuid.UUID, op biz.QueryOp) (func(), error) {
	k := queryKey{tenant: tenantID, op: op}
	l.mu.Lock()
	if l.inFlight[k] >= l.limit {
		l.mu.Unlock()
		l.metrics.QueryRejected(op)
		return nil, biz.RateLimited(l.retryAfter)
	}
	l.inFlight[k]++
	l.mu.Unlock()
	var once sync.Once
	return func() { once.Do(func() { l.release(k) }) }, nil
}

func (l *QueryLimiter) release(k queryKey) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inFlight[k] <= 1 {
		delete(l.inFlight, k)
		return
	}
	l.inFlight[k]--
}
