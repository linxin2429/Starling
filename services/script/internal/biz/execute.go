package biz

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/clock"
)

// UseCase 负责已发布脚本与草稿的批执行。
type UseCase struct {
	clk       clock.Clock
	source    SourceProvider
	engine    Engine
	signals   Signals
	admission *admission
	breakers  *circuits
}

// New 注入外部依赖。每个副本共享同一组准入计数和熔断状态。
func New(clk clock.Clock, source SourceProvider, engine Engine, signals Signals, l Limits, b BreakerOptions) *UseCase {
	return &UseCase{
		clk: clk, source: source, engine: engine, signals: signals,
		admission: newAdmission(clk, l), breakers: newCircuits(clk, b, signals),
	}
}

type budget struct {
	end         time.Time
	preparation time.Duration
}

func (b Batch) budget(ctx context.Context) budget {
	total := BatchTimeout
	if deadline, ok := ctx.Deadline(); ok {
		total = min(total, deadline.Sub(b.Started)*3/4)
	}
	execution := time.Duration(min(len(b.Inputs), 16))*ExecutionTime + 150*time.Millisecond
	return budget{end: b.Started.Add(total), preparation: total - execution}
}

func (b Batch) valid() bool {
	if len(b.Inputs) == 0 || len(b.Inputs) > MaxItems || b.Bytes < 0 || (b.Draft != nil && len(b.Inputs) != 1) {
		return false
	}
	if b.Function != RuleTransform {
		return !b.Key.IsRule()
	}
	return len(b.Inputs) <= MaxRuleItems && b.Key.ValidRule(b.Draft != nil)
}

// Execute 从进入方法时计算预算。回源和排队只使用准备时间，避免将平台延迟计入脚本的执行时限。
func (u *UseCase) Execute(ctx context.Context, b Batch) (out []Result, err error) {
	if b.Started.IsZero() {
		b.Started = u.clk.Now()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !b.valid() {
		return nil, ErrInvalidInput
	}
	sourceErr := false
	defer func() {
		if b.Draft != nil {
			u.observeDraft(out, err)
		} else if err != nil && !sourceErr {
			u.observeRejection(b, err)
		}
	}()
	t, err := u.admit(b)
	if err != nil {
		return nil, err
	}
	defer t.finish()
	budget := b.budget(ctx)
	readyBy := b.Started.Add(budget.preparation)
	if !u.clk.Now().Before(readyBy) {
		return nil, ErrUnavailable
	}
	prep, cancel := context.WithDeadline(ctx, readyBy)
	defer cancel()
	var src Source
	if b.Draft != nil {
		src = *b.Draft
	} else {
		src, err = u.source.Load(prep, b.Key, b.Function)
		if err != nil {
			sourceErr = true
			if prep.Err() != nil {
				return nil, platform(ctx)
			}
			return nil, err
		}
	}
	return u.dispatch(prep, ctx, b, src, t, budget)
}

func (u *UseCase) admit(b Batch) (*ticket, error) {
	if b.Draft == nil {
		if err := u.breakers.check(b.Key); err != nil {
			return nil, err
		}
	}
	return u.admission.admit(b.Key.TenantID, b.Bytes, b.Draft != nil)
}

func (u *UseCase) dispatch(prep, ctx context.Context, b Batch, src Source, t *ticket, budget budget) ([]Result, error) {
	s, err := u.acquire(prep, t, b, budget.preparation)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, err
	}
	defer s.Release(t.release)
	if prep.Err() != nil || !u.clk.Now().Before(b.Started.Add(budget.preparation)) {
		return nil, platform(ctx)
	}
	exec, stop := context.WithDeadline(ctx, budget.end)
	defer stop()
	return u.execute(exec, b, src, s, budget.end)
}

func (u *UseCase) acquire(ctx context.Context, t *ticket, b Batch, prep time.Duration) (Session, error) {
	start := u.clk.Now()
	defer func() { u.signals.QueueWait(ctx, u.clk.Since(start)) }()
	if ctx.Err() != nil {
		return nil, ErrUnavailable
	}
	if err := t.wait(ctx, prep); err != nil {
		return nil, err
	}
	s, err := u.engine.Acquire(ctx, b.Key, b.Function)
	if err != nil {
		t.release()
		return nil, ErrUnavailable
	}
	return s, nil
}

func (u *UseCase) execute(ctx context.Context, b Batch, src Source, s Session, end time.Time) ([]Result, error) {
	var a *attempt
	var key *Key
	if b.Draft == nil {
		var err error
		a, err = u.breakers.begin(b.Key, b.Function)
		if err != nil {
			return nil, err
		}
		defer a.cancel()
		key = &b.Key
	}
	r := &batchRun{
		u: u, b: b, breaker: a, session: s, remaining: u.clk.Until(end),
		end: end, results: make([]Result, 0, len(b.Inputs)),
	}
	if err := s.Load(ctx, key, src); err != nil {
		return r.compileError(ctx, err)
	}
	return r.run(ctx)
}

// batchRun 只在单次请求中使用，由同一协程按原顺序追加结果。
type batchRun struct {
	u         *UseCase
	b         Batch
	breaker   *attempt
	session   Session
	remaining time.Duration
	end       time.Time
	results   []Result
	bytes     int
	success   bool
}

func (r *batchRun) compileError(ctx context.Context, err error) ([]Result, error) {
	ce, ok := errors.AsType[*CompileError](err)
	if !ok {
		return nil, platform(ctx)
	}
	if r.b.Draft != nil {
		return []Result{{Status: CompileFailed, Message: ce.Message}}, nil
	}
	if ce.Resource {
		probe := r.breaker.done != nil
		opened := r.breaker.complete(Result{Status: Exception, Reason: ce.Reason})
		if opened != nil && (probe || len(r.results) > 0 && !r.success) {
			return nil, opened
		}
	}
	if len(r.results) == 0 {
		return nil, r.b.Key.CompileFailed()
	}
	for len(r.results) < len(r.b.Inputs) {
		r.results = append(r.results, Result{Status: Exception, Message: "脚本重新加载失败，未执行"})
	}
	return r.results, nil
}

func (r *batchRun) run(ctx context.Context) ([]Result, error) {
	for i, in := range r.b.Inputs {
		if errors.Is(ctx.Err(), context.Canceled) {
			return nil, ctx.Err()
		}
		if r.u.clk.Until(r.end) < HardTimeout {
			return r.insufficient(ctx)
		}
		res, err := r.session.Run(ctx, r.b.Function, in, r.b.Inputs[i+1:])
		if errors.Is(err, ErrBudget) {
			return r.insufficient(ctx)
		}
		if err != nil {
			return r.compileError(ctx, err)
		}
		if res.Status == CompileFailed && r.b.Draft == nil {
			return nil, r.b.Key.CompileFailed()
		}
		if len(res.Data) > MaxPayload {
			res.Status, res.Data, res.Reason, res.Message = OutputTooLarge, nil, ReasonTooLarge, "输出超过单条大小上限"
		}
		if r.bytes+len(res.Data) > MaxBatchOutput {
			res.Status, res.Data, res.Reason, res.Message = OutputTooLarge, nil, ReasonBatchOutput, "输出超过整批大小上限"
		} else if err := r.breaker.complete(res); err != nil && res.Status != OK && !r.success {
			r.u.signals.Execution(ctx, res)
			return nil, err
		}
		r.append(ctx, res)
	}
	return r.results, nil
}

func (r *batchRun) append(ctx context.Context, res Result) {
	r.bytes += len(res.Data)
	r.success = r.success || res.Status == OK
	r.results = append(r.results, res)
	if r.b.Draft == nil {
		r.u.signals.Execution(ctx, res)
	}
}

func (r *batchRun) insufficient(ctx context.Context) ([]Result, error) {
	missing := len(r.b.Inputs) - len(r.results)
	// 不计 CPU 争用时本可完成的批次交给调用方重试，不能写成设备可见的超时。
	if r.session.Used()+time.Duration(missing+1)*ExecutionTime <= r.remaining {
		return nil, ErrUnavailable
	}
	for range missing {
		r.append(ctx, Result{Status: Timeout, Reason: ReasonBatchBudget, Message: "超出整批时间预算，未执行"})
	}
	return r.results, nil
}

func platform(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	return ErrUnavailable
}

func (u *UseCase) observeDraft(out []Result, err error) {
	switch {
	case err != nil:
		u.signals.Draft("rejected")
	case out[0].Status == OK:
		u.signals.Draft("ok")
	case out[0].Status == CompileFailed:
		u.signals.Draft("compile_error")
	default:
		u.signals.Draft("failed")
	}
}

func (u *UseCase) observeRejection(b Batch, err error) {
	switch {
	case errors.Is(err, ErrCircuitOpen):
		u.signals.Rejection(b.Key, b.Function, "circuit_open")
	case errors.Is(err, ErrCompileFailed):
		u.signals.Rejection(b.Key, b.Function, "compile_failed")
	case errors.Is(err, ErrTenantBusy):
		u.signals.Rejection(b.Key, b.Function, "tenant_busy")
	case errors.Is(err, ErrUnavailable):
		u.signals.Rejection(b.Key, b.Function, "overloaded")
	}
}
