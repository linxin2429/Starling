package executor

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/services/script/internal/biz"
	"github.com/linxin2429/Starling/services/script/internal/data/frame"
)

type session struct {
	pool      *Pool
	proc      *child
	key       biz.Key
	fn        biz.Function
	load      frame.Frame
	ahead     *stream
	replace   chan chan *child
	pending   <-chan *child
	release   chan func()
	used      time.Duration
	replaceAt time.Time
}

// Used 返回已经完成的编译、执行和子进程更换的有效耗时。
func (s *session) Used() time.Duration { return s.used }

// Release 只提交归还请求，批末回收、更换均在管理协程中进行。
func (s *session) Release(done func()) {
	s.pool.cfg.Observer.WorkerBusy(-1)
	s.release <- done
}

// Load 编译源代码。草稿仅传源码，编译预算为已发布版本的一半。
func (s *session) Load(ctx context.Context, key *biz.Key, src biz.Source) error {
	s.load = frame.NewLoad(key, src)
	limit := biz.HardTimeout
	if key == nil {
		limit = biz.ExecutionTime
	}
	return s.compile(ctx, limit)
}

func (s *session) compile(ctx context.Context, limit time.Duration) error {
	response := s.proc.exchange(ctx, s.load, frame.Loaded, limit, limit)
	s.account(response)
	if response.err != nil {
		return response.err
	}
	if response.failure != "" {
		return &biz.CompileError{
			Message:  failureMessage(response.failure, true),
			Resource: true, Reason: response.failure,
		}
	}
	if response.result.Message != "" {
		return &biz.CompileError{Message: response.result.Message}
	}
	return nil
}

// Run 将内存与时限错误归到当前输入，下一条输入在同一槽位的新子进程上继续。
// 一条成功之后，next 提前送入管道。子进程中途退出时，尚未完成的输入在新子进程上重新送入。
func (s *session) Run(ctx context.Context, fn biz.Function, in biz.Input, next []biz.Input) (biz.Result, error) {
	if s.pending != nil {
		if err := s.reload(ctx); err != nil {
			return biz.Result{}, err
		}
		if deadline, ok := ctx.Deadline(); ok && s.pool.cfg.Clock.Until(deadline) < biz.HardTimeout {
			return biz.Result{}, biz.ErrBudget
		}
	}
	r := s.execute(ctx, fn, in)
	s.account(r)
	if r.err != nil {
		return biz.Result{}, r.err
	}
	if r.failure == "" {
		if s.ahead == nil && r.result.Status == biz.OK {
			if next = frame.Ahead(next); len(next) > 0 {
				s.ahead = s.proc.send(fn, next)
			}
		}
		return r.result, nil
	}
	status := biz.Exception
	if r.failure == biz.ReasonTimeout {
		status = biz.Timeout
	}
	return biz.Result{
		Status: status, Message: failureMessage(r.failure, false),
		Reason: r.failure, Duration: r.used,
	}, nil
}

// execute 优先取回已经提前送入的输入的结果。
func (s *session) execute(ctx context.Context, fn biz.Function, in biz.Input) reply {
	if s.ahead == nil {
		return s.proc.exchange(ctx, frame.NewRun(fn, in), frame.Result, biz.HardTimeout, biz.ExecutionTime)
	}
	r := s.ahead.next(ctx)
	if s.ahead.left == 0 || r.failure != "" {
		s.ahead = nil
	}
	return r
}

func (s *session) account(r reply) {
	s.used += r.used
	if r.failure == "" {
		return
	}
	s.pool.reportExit(s.proc, s.key, s.fn, r.failure, r.detail...)
	s.proc = nil
	s.replaceAt = s.pool.cfg.Clock.Now()
	ready := make(chan *child, 1)
	s.pending = ready
	s.replace <- ready
}

func (s *session) reload(ctx context.Context) error {
	wait := ctx
	if end, ok := ctx.Deadline(); ok {
		var cancel context.CancelFunc
		wait, cancel = context.WithDeadline(ctx, end.Add(-biz.HardTimeout))
		defer cancel()
	}
	select {
	case <-wait.Done():
		s.used += min(s.pool.cfg.Clock.Since(s.replaceAt), biz.HardTimeout)
		if ctx.Err() == context.Canceled {
			return context.Canceled
		}
		return biz.ErrBudget
	case s.proc = <-s.pending:
		s.pending = nil
		s.used += min(s.pool.cfg.Clock.Since(s.replaceAt), biz.HardTimeout)
		if s.proc == nil {
			return biz.ErrUnavailable
		}
		return s.compile(ctx, biz.HardTimeout)
	}
}

func failureMessage(reason string, compiling bool) string {
	switch reason {
	case biz.ReasonTimeout:
		if compiling {
			return "脚本编译超时"
		}
		return "脚本执行超时"
	case biz.ReasonMemory:
		return "超出内存上限"
	default:
		return "执行子进程异常退出"
	}
}
