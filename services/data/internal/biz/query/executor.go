package query

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Pending 接收仍在驱动中运行的查询的完成通知。每个任务在返回超时前至多报告一次。
type Pending = func(<-chan struct{})

// Job 在一份名额内顺序执行查询，禁止在内部并发执行多条语句。
type Job func(ctx context.Context, index int, pending Pending) error

// Executor 对单副本内的所有查询共用每租户的并发预算，并对跨多设备的重查询施加副本级上限。
// 超时的名额由后台协程在驱动退出后归还。
type Executor struct {
	limit, parallel    int
	breaker            *Breaker
	abandoned          func(int)
	mu                 sync.Mutex // 保护 used、classes、heavy、background、checks 和 closed。
	used               map[uuid.UUID]int
	classes            map[workKey]int
	heavy              int
	background, checks int
	closed             bool
	wg                 sync.WaitGroup
}

// NewExecutor 建立查询预算。调用方在服务停止时调用 Close。
func NewExecutor(limit, parallel int, breaker *Breaker, abandoned func(int)) *Executor {
	return &Executor{
		limit: limit, parallel: parallel, breaker: breaker,
		abandoned: abandoned, used: make(map[uuid.UUID]int), classes: make(map[workKey]int),
	}
}

// Close 拒绝新任务，等待使用中的名额全部归还。
func (e *Executor) Close() {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.wg.Wait()
}

func (e *Executor) normalizeCost(cost int) int {
	return max(1, min(cost, max(1, e.limit)))
}

func (e *Executor) isHeavy(class Workload, cost int) bool {
	return class == Interactive && cost > e.parallel
}

// heavyLimit 限制单副本内同时执行的交互式重聚合数，避免多租户大范围聚合抢占轻量单设备查询的时序资源。
func (e *Executor) heavyLimit() int {
	return max(1, e.limit/4)
}

func (e *Executor) available(key workKey, count, cost int) (int, error) {
	tenant := key.tenant
	if e.closed || tenant == uuid.Nil || key.class > ArchiveCheck {
		return 0, biz.ErrUnavailable
	}
	avail := e.limit - e.used[tenant]
	if avail < cost {
		return 0, biz.ErrRateLimited
	}
	n := min(avail/cost, max(1, e.parallel/cost), count)
	if key.class != Interactive {
		n = min(n, 12-e.background, key.class.limit()-e.classes[key])
		if key.class == ArchiveCheck {
			n = min(n, 4-e.checks)
		}
	} else if e.isHeavy(key.class, cost) {
		n = min(n, e.heavyLimit()-e.heavy)
	}
	if n <= 0 {
		return 0, biz.ErrRateLimited
	}
	return n, nil
}

// CheckCapacity 在发起外部可见性或模型检查前快速核对名额，避免已被限流的请求空耗下游依赖。
func (e *Executor) CheckCapacity(ctx context.Context, tenant uuid.UUID, cost int) error {
	if tenant == uuid.Nil {
		return nil
	}
	cost = e.normalizeCost(cost)
	key := workKey{tenant: tenant, class: WorkloadFrom(ctx)}
	e.mu.Lock()
	defer e.mu.Unlock()
	_, err := e.available(key, 1, cost)
	if errors.Is(err, biz.ErrRateLimited) {
		return err
	}
	return nil
}

// reserve 返回可以同时执行的语句数，每条语句占用 cost 个名额。
func (e *Executor) reserve(key workKey, count, cost int) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n, err := e.available(key, count, cost)
	if err != nil {
		return 0, err
	}
	e.adjust(key, n)
	if e.isHeavy(key.class, cost) {
		e.heavy += n
	}
	e.used[key.tenant] += n * cost
	e.wg.Add(n)
	return n, nil
}

func (e *Executor) release(key workKey, cost int) {
	tenant := key.tenant
	e.mu.Lock()
	e.adjust(key, -1)
	if e.isHeavy(key.class, cost) {
		e.heavy--
	}
	e.used[tenant] -= cost
	if e.used[tenant] == 0 {
		delete(e.used, tenant)
	}
	e.mu.Unlock()
	e.wg.Done()
}

func (e *Executor) deferRelease(key workKey, cost int, done <-chan struct{}) {
	select {
	case <-done:
		e.release(key, cost)
	default:
		if e.abandoned != nil {
			e.abandoned(1)
		}
		// 将 reserve 时登记的这一份名额转给等待者，Close 同样会等待它结束。
		go func() {
			<-done
			if e.abandoned != nil {
				e.abandoned(-1)
			}
			e.release(key, cost)
		}()
	}
}

// Run 执行只读取一台设备的语句，每条占用一个名额，规则见 RunCost。
func (e *Executor) Run(ctx context.Context, tenant uuid.UUID, count int, job Job) []error {
	return e.RunCost(ctx, tenant, count, 1, job)
}

// RunCost 在可用名额内分批执行，每条语句占用 cost 个名额，按任务顺序返回错误。
// cost 超过租户名额上限时按上限计，超过单次请求并行上限时顺次执行，保证名额空闲时至少能执行一条。
// 没有足够的空余名额时全部立即返回 RATE_LIMITED。
// 各任务相互独立，允许批量最新值查询对每台设备分别降级。
func (e *Executor) RunCost(ctx context.Context, tenant uuid.UUID, count, cost int, job Job) []error {
	errs := make([]error, count)
	if count == 0 {
		return errs
	}
	cost = e.normalizeCost(cost)
	key := workKey{tenant: tenant, class: WorkloadFrom(ctx)}
	n, err := e.reserve(key, count, cost)
	if err != nil {
		for i := range errs {
			errs[i] = err
		}
		return errs
	}
	// 队列按本次任务数分配，只保存整数索引，受设备、路径、时间段的数量上限约束。
	indices := make(chan int, count)
	for i := range count {
		indices <- i
	}
	close(indices)
	var workers sync.WaitGroup
	for range n {
		workers.Go(func() {
			for i := range indices {
				var done <-chan struct{}
				errs[i] = e.run(ctx, i, job, func(ch <-chan struct{}) { done = ch })
				if done != nil {
					e.deferRelease(key, cost, done)
					return
				}
			}
			e.release(key, cost)
		})
	}
	workers.Wait()
	// 每个协程都已因超时而把名额交给后台等待者时，不再尝试发出后续语句。
	for i := range indices {
		errs[i] = biz.ErrTimeout
	}
	return errs
}

func (e *Executor) run(ctx context.Context, i int, job Job, track Pending) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if e.breaker.IsOpen() {
		return biz.ErrUnavailable
	}
	err := job(ctx, i, track)
	e.breaker.observe(err)
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return biz.ErrTimeout.WithCause(err)
	case errors.Is(err, ErrDisconnected):
		return biz.ErrUnavailable.WithCause(err)
	default:
		return err
	}
}

// FirstError 从按任务排列的结果中取出首个错误，供不允许部分成功的查询使用。
func FirstError(errs []error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
