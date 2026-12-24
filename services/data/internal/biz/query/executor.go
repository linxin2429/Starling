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

// Executor 对单副本内的所有查询共用每租户的并发预算。超时的名额由后台协程在驱动退出后归还。
type Executor struct {
	limit, parallel int
	breaker         *Breaker
	abandoned       func(int)
	mu              sync.Mutex // 保护 used 和 closed。
	used            map[uuid.UUID]int
	closed          bool
	wg              sync.WaitGroup
}

// NewExecutor 建立查询预算。调用方在服务停止时调用 Close。
func NewExecutor(limit, parallel int, breaker *Breaker, abandoned func(int)) *Executor {
	return &Executor{
		limit: limit, parallel: parallel, breaker: breaker,
		abandoned: abandoned, used: make(map[uuid.UUID]int),
	}
}

// Close 拒绝新任务，等待使用中的名额全部归还。
func (e *Executor) Close() {
	e.mu.Lock()
	e.closed = true
	e.mu.Unlock()
	e.wg.Wait()
}

func (e *Executor) reserve(tenant uuid.UUID, count int) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || tenant == uuid.Nil {
		return 0, biz.ErrUnavailable
	}
	n := min(e.limit-e.used[tenant], e.parallel, count)
	if n <= 0 {
		return 0, biz.ErrRateLimited
	}
	e.used[tenant] += n
	e.wg.Add(n)
	return n, nil
}

func (e *Executor) release(tenant uuid.UUID) {
	e.mu.Lock()
	e.used[tenant]--
	if e.used[tenant] == 0 {
		delete(e.used, tenant)
	}
	e.mu.Unlock()
	e.wg.Done()
}

func (e *Executor) deferRelease(tenant uuid.UUID, done <-chan struct{}) {
	select {
	case <-done:
		e.release(tenant)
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
			e.release(tenant)
		}()
	}
}

// Run 在可用名额内分批执行，按任务顺序返回错误。没有空余名额时全部立即返回 RATE_LIMITED。
// 各任务相互独立，允许批量最新值查询对每台设备分别降级。
func (e *Executor) Run(ctx context.Context, tenant uuid.UUID, count int, job Job) []error {
	errs := make([]error, count)
	if count == 0 {
		return errs
	}
	n, err := e.reserve(tenant, count)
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
					e.deferRelease(tenant, done)
					return
				}
			}
			e.release(tenant)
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
