// Package health 管理进程的存活（liveness）与就绪（readiness）检查。
//
//   - 存活：进程能够响应即为存活，失败将导致容器被重启，因此不检查外部依赖；
//   - 就绪：手动就绪标志为 true 且全部依赖检查通过，失败时从负载均衡中摘除。
//
// 依赖检查并行执行，每项都有超时限制；结果缓存一个较短的时间，避免探针风暴打垮依赖。
package health

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// 检查状态。
const (
	StatusUp   = "UP"
	StatusDown = "DOWN"
)

// Checker 是一项依赖检查（数据库、消息总线等）。
type Checker interface {
	// Name 返回检查项名称。
	Name() string
	// Check 执行检查，返回 nil 表示健康。
	Check(ctx context.Context) error
}

type funcChecker struct {
	name string
	fn   func(ctx context.Context) error
}

func (f funcChecker) Name() string                    { return f.name }
func (f funcChecker) Check(ctx context.Context) error { return f.fn(ctx) }

// Func 用函数构造检查项。
func Func(name string, fn func(ctx context.Context) error) Checker {
	return funcChecker{name: name, fn: fn}
}

// Result 是单项检查结果。
type Result struct {
	Status   string `json:"status"`
	Error    string `json:"error,omitempty"`
	Duration string `json:"duration"`
}

// Report 是整体检查报告。
type Report struct {
	Status string            `json:"status"`
	Checks map[string]Result `json:"checks,omitempty"`
}

// Up 表示报告整体是否健康。
func (r Report) Up() bool { return r.Status == StatusUp }

// Registry 汇总全部检查项。并发安全。
type Registry struct {
	timeout  time.Duration
	cacheTTL time.Duration

	mu       sync.Mutex
	checks   []Checker
	cached   Report
	cachedAt time.Time

	ready atomic.Bool
	now   func() time.Time
}

// NewRegistry 创建检查注册表：timeout 为单项检查超时，cacheTTL 为就绪结果缓存时长（0 表示不缓存）。
// 新建的注册表默认未就绪，应在全部组件启动后调用 SetReady(true)。
func NewRegistry(timeout, cacheTTL time.Duration) *Registry {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &Registry{timeout: timeout, cacheTTL: cacheTTL, now: time.Now}
}

// Register 注册依赖检查项。
func (r *Registry) Register(c ...Checker) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks = append(r.checks, c...)
	r.cachedAt = time.Time{}
}

// SetReady 设置手动就绪标志（启动完成置 true，开始优雅退出置 false）。
func (r *Registry) SetReady(ready bool) { r.ready.Store(ready) }

// Ready 返回手动就绪标志。
func (r *Registry) Ready() bool { return r.ready.Load() }

// Liveness 返回存活报告：进程可响应即为健康。
func (r *Registry) Liveness(context.Context) Report {
	return Report{Status: StatusUp}
}

// Readiness 返回就绪报告：手动标志为 true 且全部检查通过。
func (r *Registry) Readiness(ctx context.Context) Report {
	if !r.ready.Load() {
		return Report{Status: StatusDown, Checks: map[string]Result{"ready": {Status: StatusDown, Error: "未就绪或正在退出"}}}
	}
	r.mu.Lock()
	if r.cacheTTL > 0 && !r.cachedAt.IsZero() && r.now().Sub(r.cachedAt) < r.cacheTTL {
		rep := r.cached
		r.mu.Unlock()
		return rep
	}
	checks := append([]Checker(nil), r.checks...)
	r.mu.Unlock()

	rep := r.run(ctx, checks)

	r.mu.Lock()
	r.cached, r.cachedAt = rep, r.now()
	r.mu.Unlock()
	return rep
}

func (r *Registry) run(ctx context.Context, checks []Checker) Report {
	rep := Report{Status: StatusUp, Checks: make(map[string]Result, len(checks))}
	if len(checks) == 0 {
		return rep
	}
	type item struct {
		name string
		res  Result
	}
	results := make(chan item, len(checks))
	for _, c := range checks {
		go func(c Checker) {
			cctx, cancel := context.WithTimeout(ctx, r.timeout)
			defer cancel()
			start := time.Now()
			err := runCheck(cctx, c)
			res := Result{Status: StatusUp, Duration: time.Since(start).Round(time.Millisecond).String()}
			if err != nil {
				res.Status, res.Error = StatusDown, err.Error()
			}
			results <- item{name: c.Name(), res: res}
		}(c)
	}
	for range checks {
		it := <-results
		rep.Checks[it.name] = it.res
		if it.res.Status != StatusUp {
			rep.Status = StatusDown
		}
	}
	return rep
}

// runCheck 执行检查并在超时时返回，防止单个检查阻塞整体探针。
func runCheck(ctx context.Context, c Checker) error {
	done := make(chan error, 1)
	go func() { done <- c.Check(ctx) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return errors.New("检查超时")
	}
}
