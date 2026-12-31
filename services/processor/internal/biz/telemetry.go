package biz

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/alink"
)

// TelemetryBatch 是一次计算的上报数上限，与标准化帧的上限一致。
const TelemetryBatch = 1024

// assessChunk 是一个协程计算的条数。解析与校验只占 CPU，条数较多时才值得并行。
const assessChunk = 128

// settleLanes 是条数较多时执行提交后动作的协程数。
const settleLanes = 4

// ReasonPanic 是处理时发生 panic 的隔离原因，属于程序缺陷，需要单独记录。
const ReasonPanic = "handler_panic"

// redelivered 标记同一信封再次出现。首次处理时已经留下结果和追踪，这次只补应答，不算设备重发。
const redelivered = "redelivered"

// Conclusion 是一条常规遥测的处理结论。零值表示全部成功，不写进帧。
type Conclusion uint8

const (
	// Accepted 表示全部内容都已产出事件。
	Accepted Conclusion = iota
	// Partial 表示产出了事件，但有内容被丢弃，或设备码不是成功。
	Partial
	// Repeated 表示设备重发，沿用首次的设备码。
	Repeated
	// Rejected 表示报文或物模型校验不通过。
	Rejected
	// Empty 表示校验通过，但没有可以输出的内容。
	Empty
	// Isolated 表示信封、产品数据或结果损坏，提交后转入死信。
	Isolated
)

// EventCodec 把事件编码为写入日志的字节，读者按原字节使用。
type EventCodec interface {
	Encode(e *Event) ([]byte, error)
}

// Assessment 是一条常规遥测写入日志之前的结果。只有写入成功的那一份有效。
type Assessment struct {
	Conclusion    Conclusion
	Code          alink.Code
	Reason, Field string
	Dropped       []string
	Records       [][]byte
	// Debug 表示产品要求记录全部追踪。它不写进帧，接管者补做时按未开启处理。
	Debug bool

	events                           []Event
	droppedProperties, droppedEvents int
}

// Isolate 返回隔离结论。reason 是稳定的原因标识，不含报文内容。
func Isolate(reason string) Assessment { return Assessment{Conclusion: Isolated, Reason: reason} }

// Settlement 是一条已写入日志、等待执行提交后动作的上报。内容只来自已提交的帧和原始信封，
// 正常路径与接管后的补做因此执行同样的动作。
type Settlement struct {
	Envelope Envelope
	Assessment
	Outputs []Output
}

// Output 是一条已提交的事件。
type Output struct {
	MID       uuid.UUID
	EventTime time.Time
	Property  bool
	Body      []byte
}

// Assess 计算一批常规遥测。返回错误表示依赖不可用，整批须原地重试，不能跳过。
// 单条的永久错误和单个产品的持续故障记为隔离，不影响其他上报。
func (p *Pipeline) Assess(ctx context.Context, envs []Envelope) ([]Assessment, error) {
	ctx, cancel := context.WithTimeout(ctx, BatchBudget)
	defer cancel()
	jobs := make([]*work, len(envs))
	for i := range envs {
		jobs[i] = &work{e: envs[i]}
	}
	p.assess(ctx, jobs)
	for i, w := range jobs {
		if errors.Is(w.err, ErrHandlerPanic) {
			// 共享步骤发生 panic 时整批都会被标记。逐条重算，只隔离确实会触发它的上报。
			jobs[i] = &work{e: w.e}
			p.assess(ctx, jobs[i:i+1])
		}
	}
	followRepeats(jobs)
	out := make([]Assessment, len(jobs))
	for i, w := range jobs {
		switch {
		case errors.Is(w.err, ErrHandlerPanic):
			out[i] = Isolate(ReasonPanic)
		case Permanent(w.err):
			out[i] = Isolate(isolation(w.err))
		case errors.Is(w.err, ErrProductFailing):
			// 只有这个产品无法读取，继续等待会使同一分区的其他租户一起停住。
			out[i] = Isolate("product_unavailable")
		case w.err != nil:
			return nil, w.err
		default:
			out[i] = w.assessment()
		}
	}
	return out, nil
}

func isolation(err error) string {
	switch {
	case errors.Is(err, ErrProductCorrupted):
		return "product_corrupted"
	case errors.Is(err, ErrEventInvalid):
		return "event_invalid"
	default:
		return "envelope_invalid"
	}
}

func (p *Pipeline) assess(ctx context.Context, jobs []*work) {
	defer recoverJobs(jobs)
	for _, w := range jobs {
		if !w.e.PlainReport() || w.e.Delivery == nil {
			w.err = ErrEnvelopeInvalid
		}
	}
	p.resolve(ctx, jobs)
	p.lookup(ctx, jobs)
	start := p.Clock.Now()
	var group sync.WaitGroup
	for chunk := range slices.Chunk(jobs, assessChunk) {
		if len(jobs) <= assessChunk {
			p.evaluate(ctx, chunk)
			break
		}
		group.Go(func() { p.evaluate(ctx, chunk) })
	}
	group.Wait()
	for _, w := range jobs {
		if w.err == nil {
			w.follow()
		}
	}
	p.Metrics.Stage(ctx, "decide", p.Clock.Since(start))
}

func (p *Pipeline) evaluate(ctx context.Context, jobs []*work) {
	defer recoverJobs(jobs)
	p.decide(ctx, jobs)
	for _, w := range jobs {
		if w.active() && w.primary == nil {
			p.encode(w)
		}
	}
}

func (p *Pipeline) encode(w *work) {
	defer w.recoverMessage()
	if w.out.err != nil {
		// 物模型查询失败时不能输出已经算出的部分。
		w.err = w.out.err
		return
	}
	w.bodies = make([][]byte, len(w.out.events))
	for i := range w.out.events {
		if w.bodies[i], w.err = p.Codec.Encode(&w.out.events[i]); w.err != nil {
			return
		}
	}
}

// followRepeats 处理逐条重算后出现的同批重发：它们各自单独计算时看不到对方。
func followRepeats(jobs []*work) {
	first := make(map[DedupKey]*work, len(jobs))
	for _, w := range jobs {
		if w.err != nil || !w.store {
			continue
		}
		id := w.key.identity()
		if prev := first[id]; prev != nil {
			w.primary, w.bodies, w.store = prev, nil, false
			w.follow()
			continue
		}
		first[id] = w
	}
}

func (w *work) assessment() Assessment {
	out := &w.out
	a := Assessment{
		Code: out.code, Reason: out.reason, Field: out.ack.identifier, Dropped: out.dropped, Records: w.bodies,
		Debug: w.p.Config.Debug, events: out.events,
		droppedProperties: out.droppedProperties, droppedEvents: out.droppedEvents,
	}
	switch {
	case out.own:
		return Assessment{Conclusion: Repeated, Code: out.code, Reason: redelivered, Debug: a.Debug}
	case out.duplicate:
		// 拒绝原因由设备码还原。
		return Assessment{Conclusion: Repeated, Code: out.code, Debug: a.Debug}
	case len(w.bodies) == 0 && out.code != alink.CodeOK:
		a.Conclusion = Rejected
	case len(w.bodies) == 0:
		a.Conclusion = Empty
	case out.code != alink.CodeOK || out.reason != "" || len(out.dropped) > 0:
		a.Conclusion = Partial
	}
	return a
}

// Settle 执行提交后动作：写去重窗口、推送、应答和追踪，返回逐条的计数标签。
// 这些动作都允许重复执行。隔离的信封由调用方转入死信。
func (p *Pipeline) Settle(ctx context.Context, items []Settlement) []Result {
	jobs := make([]work, len(items))
	results := make([]Result, len(items))
	entries := make([]DedupEntry, 0, len(items))
	now := p.Clock.Now()
	for i := range items {
		s, w := &items[i], &jobs[i]
		if s.Conclusion == Isolated {
			results[i] = Result{"invalid", nil}
			continue
		}
		w.restore(s)
		w.out.latency = max(0, now.Sub(s.Envelope.ReceiveTime))
		if w.err == nil && w.store {
			entries = append(entries, DedupEntry{Key: w.key, Code: w.out.savedCode(&w.ms)})
		}
	}
	p.window(ctx, entries)
	lanes := 1
	if len(items) > assessChunk {
		lanes = settleLanes
	}
	var group sync.WaitGroup
	for lane := range lanes {
		group.Go(func() {
			for i := range items {
				// 同一设备固定在一个协程中，应答与推送保持上报次序。
				if items[i].Conclusion != Isolated && int(items[i].Envelope.DeviceID[15])%lanes == lane {
					results[i] = p.announce(ctx, &items[i], &jobs[i])
				}
			}
		})
	}
	group.Wait()
	p.trace(ctx, jobs)
	return results
}

// announce 推送一条已提交的上报并应答设备。
func (p *Pipeline) announce(ctx context.Context, s *Settlement, w *work) Result {
	defer w.recoverMessage()
	p.observeSettled(ctx, s, w)
	p.push(ctx, s)
	w.prepareReply()
	p.notify(ctx, w)
	if w.trace != nil {
		w.trace.EventCount = len(s.Outputs)
	}
	return w.result()
}

func (p *Pipeline) window(ctx context.Context, entries []DedupEntry) {
	if len(entries) == 0 {
		return
	}
	ctx, done := p.stage(ctx, "record", dedupBudget)
	defer done()
	if err := p.Window.Record(ctx, entries); err != nil {
		p.Metrics.DedupError()
	}
}

// restore 由已提交的结论还原应答、去重和追踪所需的字段。
func (w *work) restore(s *Settlement) {
	defer w.recoverMessage()
	w.e, w.p.Config.Debug = s.Envelope, s.Debug
	w.r = classify(w.e)
	w.ms = prepare(w.e, w.r, w.p, false, ScriptOutput{})
	var ok bool
	w.key, ok = w.ms.dedup(w.e)
	if s.Conclusion == Repeated {
		w.out = duplicate(s.Code, s.Reason == redelivered)
		return
	}
	w.store = ok
	v := verdict{code: s.Code, reason: s.Reason, identifier: s.Field, dropped: s.Dropped}
	w.out = outcome{verdict: v, ack: v}
}

func (p *Pipeline) observeSettled(ctx context.Context, s *Settlement, w *work) {
	if w.out.own {
		return
	}
	p.Metrics.Latency(ctx, "telemetry", s.Envelope.TraceParent, w.out.latency)
	if s.Conclusion == Repeated {
		return
	}
	properties, reports := 0, 0
	for i := range s.events {
		ev := &s.events[i]
		properties += len(ev.Points)
		if ev.Report != nil {
			reports++
		}
		for j := range ev.Points {
			p.Metrics.Points("rule", ev.ruleResult(&ev.Points[j]), 1)
		}
	}
	p.Metrics.Points("property", "accepted", properties)
	p.Metrics.Points("event", "accepted", reports)
	p.Metrics.Points("property", "dropped", s.droppedProperties)
	p.Metrics.Points("event", "dropped", s.droppedEvents)
}

func (p *Pipeline) push(ctx context.Context, s *Settlement) {
	for _, o := range s.Outputs {
		if o.Property {
			p.Notify.Realtime(ctx, Event{
				Identity: s.Envelope.Identity, MID: o.MID, EventTime: o.EventTime, TraceParent: s.Envelope.TraceParent,
			}, o.Body)
		}
	}
}
