package ingest

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// Repair 通过 PG 请求 schema leader 补齐列。写入端没有建表权限入口。
type Repair interface {
	Compensate(ctx context.Context, t schema.Target) error
}

// Filter 在写入前对指令的旧 revision 去重，过滤掉的记录按跳过确认。
type Filter interface {
	Filter(ctx context.Context, rows []Row) ([]Row, error)
}

// Writer 拆分一个消费批次并汇总逐条结果；拥有当前批次的全部并发操作。
type Writer struct {
	Planner Planner
	Filter  Filter
	Sink    Sink
	Repair  Repair
	Breaker *circuit.Breaker
	Gate    *circuit.Gate
	Timeout time.Duration
}

// Write 返回与输入等长、顺序相同的结果。整批最多记一次 TDengine 失败。
func (w Writer) Write(ctx context.Context, messages []Message) []Result {
	rows, results, checks := w.Planner.prepare(ctx, messages)
	if w.Filter != nil && len(rows) > 0 {
		filtered, err := w.Filter.Filter(ctx, rows)
		if err != nil {
			mark(results, rows, failure(err))
			return w.finish(results)
		}
		rows = filtered
	}
	batches := Group(Merge(rows))
	if len(batches) == 0 {
		return w.finish(results)
	}
	var g errgroup.Group
	g.SetLimit(32)
	var mu sync.Mutex
	anyFailed, anyWritten := false, false
	repairs := &repairGroup{repair: w.Repair}
	for _, batch := range batches {
		g.Go(func() error {
			work := execution{
				clock: w.Planner.Clock, sink: w.Sink, timeout: w.Timeout,
				repairs: repairs, results: make(map[int]Result), checks: checks, guard: w.Planner.Models,
			}
			work.write(ctx, batch, false)
			mu.Lock()
			defer mu.Unlock()
			anyFailed = anyFailed || work.unavailable
			for i, r := range work.results {
				results[i] = results[i].withBatch(r, batch.Target.IsMirror())
				anyWritten = anyWritten || r.Outcome == Written
			}
			return nil
		})
	}
	// 各分组把失败逐条写入 results，不因一个分组出错取消其他分组。
	if err := g.Wait(); err != nil {
		mark(results, rows, failure(err))
	}
	checks.verify(ctx, w.Planner.Models, results)
	if anyFailed {
		w.Breaker.Failure(circuit.Write, circuit.Target{})
	} else if anyWritten {
		w.Breaker.Success(circuit.Write)
	}
	return w.finish(results)
}

func (w Writer) finish(results []Result) []Result {
	if w.Gate.Paused() || w.Breaker.IsOpen() {
		for i := range results {
			if results[i].Outcome == Retry {
				results[i].Outcome = Held
			}
		}
	}
	return results
}

func mark(results []Result, rows []Row, r Result) {
	for i := range rows {
		for _, part := range rows[i].Parts {
			results[part.Index] = r
		}
	}
}

type repairGroup struct {
	repair Repair
	once   sync.Map
}

func (g *repairGroup) ensure(ctx context.Context, target schema.Target) error {
	value, _ := g.once.LoadOrStore(target, sync.OnceValue(func() error { return g.repair.Compensate(ctx, target) }))
	run, ok := value.(func() error)
	if !ok {
		return schema.ErrInvalidSchema
	}
	return run()
}

type execution struct {
	clock       clock.Clock
	sink        Sink
	timeout     time.Duration
	repairs     *repairGroup
	results     map[int]Result
	checks      modelChecks
	guard       ModelGuard
	attempted   bool
	unavailable bool
}

func (e *execution) mark(rows []Row, r Result) {
	for i := range rows {
		for _, p := range rows[i].Parts {
			e.results[p.Index] = e.results[p.Index].combineRows(r)
		}
	}
}

func (e *execution) write(ctx context.Context, b Batch, retried bool) {
	if ctx.Err() != nil {
		e.mark(b.Rows, failure(ctx.Err()))
		return
	}
	if e.attempted && !e.canResubmit(ctx, b) {
		e.mark(b.Rows, failure(schema.ErrStale))
		return
	}
	e.attempted = true
	call, cancel := context.WithTimeout(ctx, e.timeout)
	rejected, err := e.sink.Write(call, b)
	cancel()
	switch {
	case err == nil:
		e.partial(ctx, b, rejected, retried)
	case errors.Is(err, ErrMismatch):
		e.repair(ctx, b, retried)
	case errors.Is(err, ErrInvalid), errors.Is(err, ErrExpired):
		e.bisect(ctx, b, err, retried)
	default:
		if errors.Is(err, ErrUnavailable) || errors.Is(err, context.DeadlineExceeded) {
			e.unavailable = true
		}
		e.mark(b.Rows, failure(err))
	}
}

func (e *execution) repair(ctx context.Context, b Batch, retried bool) {
	if retried {
		e.mark(b.Rows, failure(ErrMismatch))
		return
	}
	if err := e.repairs.ensure(ctx, b.Target); err != nil {
		e.mark(b.Rows, failure(err))
		return
	}
	e.write(ctx, b, true)
}

func (e *execution) partial(ctx context.Context, b Batch, rejected Rejected, retried bool) {
	var stale []Row
	for i := range b.Rows {
		row := &b.Rows[i]
		err := rejected[i]
		switch {
		case err == nil:
			e.mark(b.Rows[i:i+1], Result{Outcome: Written})
		case errors.Is(err, ErrMismatch):
			stale = append(stale, *row)
		case len(row.Parts) > 1:
			e.split(ctx, *row, retried)
		default:
			e.mark(b.Rows[i:i+1], failure(err))
		}
	}
	if len(stale) > 0 {
		e.repair(ctx, b.sub(stale), retried)
	}
}

func (e *execution) budget(ctx context.Context, rows []Row) bool {
	if end, ok := ctx.Deadline(); ok && e.clock.Until(end) < e.timeout {
		e.mark(rows, failure(fmt.Errorf("剩余时间不足以拆分: %w", context.DeadlineExceeded)))
		return false
	}
	return true
}

func (e *execution) bisect(ctx context.Context, b Batch, reason error, retried bool) {
	if len(b.Rows) == 1 {
		if len(b.Rows[0].Parts) > 1 {
			e.split(ctx, b.Rows[0], retried)
			return
		}
		e.mark(b.Rows, failure(reason))
		return
	}
	mid := len(b.Rows) / 2
	for _, rows := range [][]Row{b.Rows[:mid], b.Rows[mid:]} {
		if e.budget(ctx, rows) {
			e.write(ctx, b.sub(rows), retried)
		}
	}
}

// split 逐条重写合并前的列集合，保持原始顺序。成功的后到值仍覆盖同一时间点的旧值。
func (e *execution) split(ctx context.Context, row Row, retried bool) {
	for _, p := range row.Parts {
		single := row
		single.Values, single.Parts = p.Values, []Part{p}
		rows := []Row{single}
		if e.budget(ctx, rows) {
			e.write(ctx, Group(rows)[0], retried)
		}
	}
}
