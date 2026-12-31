package biz

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
	"golang.org/x/sync/semaphore"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/alink"
)

const (
	// BatchBudget 包含入口协议解码，预留 300 ms 返回整批结果。
	BatchBudget   = 9700 * time.Millisecond
	scriptBudget  = 2200 * time.Millisecond
	publishBudget = 2 * time.Second
	dedupBudget   = 400 * time.Millisecond
	recheckBudget = 500 * time.Millisecond
)

// Dependencies 是所有消费组共用的依赖。脚本过载按进程、租户与池统计。
type Dependencies struct {
	Report    func(context.Context, Envelope, string, string, time.Duration)
	Clock     clock.Clock
	Products  Products
	Scripts   Scripts
	Timers    Timers
	Sessions  Sessions
	Window    DedupWindow
	Ingest    Ingest
	Publisher Publisher
	Notify    Notifier
	Metrics   Metrics
	// Codec 只由遥测日志使用，未启用时可以为空。
	Codec EventCodec
}

// Pipeline 按批次解析配置，随后并行执行普通消息和每个脚本租户的全部阶段。
type Pipeline struct {
	Dependencies
	load    *scriptLoad
	reports *semaphore.Weighted
}

// NewPipeline 创建供主消费、脚本重试和到期判定共用的流水线。
func NewPipeline(deps Dependencies, perTenant, perPool int) *Pipeline {
	return &Pipeline{
		Dependencies: deps, load: newScriptLoad(perTenant, perPool),
		reports: semaphore.NewWeighted(UplinkPending),
	}
}

// Result 是单条消费的结论。可重试错误由消费边界根据暂停门决定是否保留。
type Result struct {
	Label string
	Err   error
}

// work 只在所属的组内传递。异步发布不引用 work，超时返回后不会再写入。
type work struct {
	e                          Envelope
	r                          route
	p                          Product
	missing, degrade           bool
	output                     ScriptOutput
	ms                         messageSet
	out                        outcome
	key                        DedupKey
	primary                    *work
	store                      bool
	reply                      Reply
	trace                      *MessageTrace
	err                        error
	deferred                   bool
	pool, deferReason, warning string
	session                    PlanSession
	selected                   *Decision
	progress                   Completion
	bodies                     [][]byte // 遥测日志中的事件字节，与 out.events 对应
}

func (w *work) active() bool {
	return w.err == nil && !w.deferred
}

func (w *work) result() Result {
	switch {
	case Permanent(w.err):
		return Result{"invalid", w.err}
	case w.err != nil:
		return Result{"retry", w.err}
	case w.deferred:
		return Result{Label: "deferred"}
	case w.out.own:
		return Result{Label: "ok"}
	case w.out.duplicate:
		return Result{Label: "duplicate"}
	case w.out.code == alink.CodeForbidden:
		return Result{Label: "forbidden"}
	case w.out.code == alink.CodeUnsupported:
		return Result{Label: "unsupported"}
	case w.out.code >= alink.CodeScriptNotFound && w.out.code <= alink.CodeScriptTimeout:
		return Result{Label: "script_error"}
	case w.out.code != 0 && w.out.code != alink.CodeOK:
		return Result{Label: "device_error"}
	default:
		return Result{Label: "ok"}
	}
}

// HandleBatch 返回与输入一一对应的处理结论。每个租户独立推进，慢脚本不阻塞其他组的提交。
func (p *Pipeline) HandleBatch(ctx context.Context, envs []Envelope) []Result {
	start := p.Clock.Now()
	ctx, cancel := context.WithTimeout(ctx, BatchBudget)
	defer cancel()
	jobs := make([]work, len(envs))
	var age time.Duration
	for i := range envs {
		e := &envs[i]
		jobs[i].e = *e
		if !e.Retry && e.NumDelivered <= 1 {
			age = max(age, start.Sub(e.ReceiveTime))
		}
	}
	lagging := age > 0 && p.load.observe(age, start)
	items := make([]*work, len(jobs))
	for i := range jobs {
		items[i] = &jobs[i]
	}
	if p.Ingest != nil {
		p.ingestLanes(ctx, items, lagging)
	} else {
		p.resolveGroups(ctx, items, lagging)
	}
	p.trace(ctx, jobs)
	results := make([]Result, len(envs))
	for i := range jobs {
		results[i] = jobs[i].result()
		p.report(ctx, &jobs[i])
	}
	return results
}

func (p *Pipeline) resolveGroups(ctx context.Context, jobs []*work, lagging bool) {
	p.resolve(ctx, jobs)
	groups := make(map[uuid.UUID][]*work)
	for _, w := range jobs {
		if !w.active() {
			continue
		}
		var group uuid.UUID
		if w.r.script && !w.missing {
			group = w.e.TenantID
		}
		groups[group] = append(groups[group], w)
	}
	p.processGroups(ctx, groups, lagging)
}

// processGroups 单组沿用消费协程。多组仍独立推进，避免慢租户拖住普通消息。
func (p *Pipeline) processGroups(ctx context.Context, groups map[uuid.UUID][]*work, lagging bool) {
	if len(groups) <= 1 {
		for tenant, items := range groups {
			p.process(ctx, items, tenant != uuid.Nil, lagging)
		}
		return
	}
	var g sync.WaitGroup
	for tenant, items := range groups {
		g.Go(func() { p.process(ctx, items, tenant != uuid.Nil, lagging) })
	}
	g.Wait()
}

func (p *Pipeline) process(ctx context.Context, jobs []*work, scripted, lagging bool) {
	defer recoverJobs(jobs)
	if p.Ingest != nil {
		p.ingest(ctx, jobs, scripted, lagging)
		return
	}
	if scripted {
		p.runScripts(ctx, jobs, false, lagging)
	}
	p.lookup(ctx, jobs)
	p.decide(ctx, jobs)
	p.publish(ctx, jobs)
	p.record(ctx, jobs)
	p.replies(ctx, jobs, scripted)
}

// stage 为每个阶段设置独立上限，同时沿用流水线总时限。
func (p *Pipeline) stage(ctx context.Context, name string, d time.Duration) (context.Context, func()) {
	start := p.Clock.Now()
	ctx, cancel := context.WithTimeout(ctx, d)
	return ctx, func() {
		cancel()
		p.Metrics.Stage(ctx, name, p.Clock.Since(start))
	}
}

func (w *work) assign(product Product, err error) {
	switch {
	case errors.Is(err, ErrProductNotFound):
		w.missing = true
	case errors.Is(err, ErrEnvelopeInvalid):
		w.err = err
	case err != nil && w.e.Kind != Publish:
		w.degrade = true
	case err != nil:
		w.err = err
	case product.Config.TenantID != w.e.TenantID || product.Config.ProductID != w.e.ProductID:
		w.err = ErrEnvelopeInvalid
	default:
		w.p = product
	}
}

func (p *Pipeline) report(ctx context.Context, w *work) {
	if p.Report == nil {
		return
	}
	reason := w.warning
	if reason == "" {
		reason = w.deferReason
	}
	if reason == "" {
		return
	}
	var cost time.Duration
	if reason == "tenant_overload" {
		p.load.mu.Lock()
		cost = p.load.tenant(w.e.TenantID).average
		p.load.mu.Unlock()
		if cost == 0 {
			cost = initialCost
		}
	}
	p.Report(ctx, w.e, reason, w.pool, cost)
}

// recoverJobs 保护流水线中每个共享操作。协议处理另在单条边界隔离，
// 只有共享端口本身抛出 panic 时才需要重试调用中的整组信封。
func recoverJobs(jobs []*work) {
	if recover() == nil {
		return
	}
	for _, w := range jobs {
		if w.active() {
			w.err = ErrHandlerPanic
		}
	}
}

func (w *work) recoverMessage() {
	if recover() != nil {
		w.err = ErrHandlerPanic
	}
}
