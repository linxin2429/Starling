package biz

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/alink"
)

// 主消费的每分区窗口也限定了正常上行可同时等候校验的数量。
const (
	UplinkDurable     = "processor-uplink"
	UplinkPending     = 1024
	UplinkBatchSize   = 64
	UplinkConcurrency = 2
)

// Disposition 表示选择后本轮唯一允许执行的操作。
type Disposition int32

const (
	// Decided 表示完整的业务决定，包含明确无输出、拒绝和设备重发。
	Decided Disposition = iota + 1
	// Transfer 表示只向固定的脚本池转存，不能在本轮重新解析。
	Transfer
	// Replied 表示业务事件均已确认，直接使用已选的应答字节。
	Replied
	// Encoding 表示在本次脚本投递上重试原版本的应答编码，不再发送业务事件。
	Encoding
	// Finished 表示原位置已证关闭或模拟输入已跳过，本次只补技术凭证。
	Finished
)

// Decision 是一个不可分割的上行处理结果。PlanSession 只返回已选且通过关闭边界校验的字节。
// Config 仅记录所用修订与阈值，重试不能以当前配置覆盖。
type Decision struct {
	Kind                             Disposition
	Config                           ProductConfig
	Subjects                         []PlanSubject
	Events                           []Event
	Code, ReplyCode                  alink.Code
	Method, ID, Reason, Pool         string
	Reply                            Reply
	EncodeReply                      bool
	Dropped                          []string
	DroppedProperties, DroppedEvents int
	Own, Duplicate, RecordDedup      bool
	MaxEventSeq                      []int64
}

// Completion 仅为已确认项记录真实的物理位置与逐分区下游上界。缺失项不能靠相邻序号填补。
type Completion struct {
	Position    InputPosition
	MaxRetrySeq int64
	MaxEventSeq []int64
}

func (c *Completion) observe(r Published) bool {
	if r.Sequence <= 0 || r.Partition < 0 || r.Partition >= 1024 {
		return false
	}
	if n := r.Partition + 1 - len(c.MaxEventSeq); n > 0 {
		c.MaxEventSeq = append(c.MaxEventSeq, make([]int64, n)...)
	}
	c.MaxEventSeq[r.Partition] = max(c.MaxEventSeq[r.Partition], r.Sequence)
	return true
}

func (ev *Event) ruleResult(pt *Point) string {
	switch {
	case ev.Source.Epoch == "":
		return "missing"
	case ev.Simulated:
		return "simulated"
	case ev.Backfill:
		return "backfill"
	case pt.RuleEligible:
		return "eligible"
	case pt.Time.UnixMilli() > ev.ReceiveTime.UnixMilli():
		return "future"
	default:
		return "late"
	}
}

func releaseBatch(jobs []*work) {
	for _, w := range jobs {
		if s := w.session; s != nil {
			// 慢组仍持有整批 jobs。预算归还前断开事件正文到原计划的引用，
			// 只保留结果、追踪和上报所需内容。异步发布独立持有预算。
			w.session, w.selected, w.primary = nil, nil, nil
			w.out.events, w.out.ack.events = nil, nil
			w.reply, w.output, w.ms = Reply{}, ScriptOutput{}, messageSet{}
			s.Release()
		}
	}
}

// 普通上报按设备分两组，同组保留输入顺序、已选首项和批内重发依赖。
// 状态信号和脚本沿用原组，避免拆散定时器操作或脚本租户批次。
func (p *Pipeline) ingestLanes(ctx context.Context, jobs []*work, lagging bool) {
	partitions := make(map[int]OpenPlan)
	assigned := make(map[uuid.UUID]int, len(jobs))
	for _, w := range jobs {
		if w.e.Delivery == nil {
			w.err = ErrEnvelopeInvalid
			continue
		}
		w.progress.Position = *w.e.Delivery
		part := w.e.Delivery.Partition
		if partitions[part] == nil {
			partitions[part] = p.Ingest.OpenPartition(ctx, part)
		}
		if !w.e.PlainReport() {
			assigned[w.e.DeviceID] = combinedLane
		}
	}
	run := func(items []*work) {
		defer releaseBatch(items)
		defer recoverJobs(items)
		start := p.Clock.Now()
		openBatch(items, partitions)
		p.Metrics.Stage(ctx, "open", p.Clock.Since(start))
		p.resolveGroups(ctx, items, lagging)
	}
	var group sync.WaitGroup
	lanes := reportLanes(jobs, len(partitions), assigned)
	for key, items := range lanes {
		if key == combinedLane {
			continue
		}
		group.Go(func() {
			defer recoverJobs(items)
			start := p.Clock.Now()
			n := int64(len(items))
			if err := p.reports.Acquire(ctx, n); err != nil {
				for _, w := range items {
					w.err = errors.Join(ErrProcessing, err)
				}
				return
			}
			defer p.reports.Release(n)
			p.Metrics.Stage(ctx, "admit", p.Clock.Since(start))
			run(items)
		})
	}
	if other := lanes[combinedLane]; len(other) > 0 {
		run(other)
	}
	group.Wait()
}

const combinedLane = -1

func reportLanes(jobs []*work, partitions int, assigned map[uuid.UUID]int) map[int][]*work {
	lanes := make(map[int][]*work, 2*partitions)
	for _, w := range jobs {
		if w.err != nil {
			continue
		}
		key, ok := assigned[w.e.DeviceID]
		if !ok {
			key = w.progress.Position.Partition * 2
			if len(lanes[key]) > len(lanes[key+1]) {
				key++
			}
			assigned[w.e.DeviceID] = key
		}
		lanes[key] = append(lanes[key], w)
	}
	return lanes
}

func openBatch(jobs []*work, partitions map[int]OpenPlan) {
	var group sync.WaitGroup
	for _, w := range jobs {
		if w.err != nil {
			continue
		}
		open := partitions[w.progress.Position.Partition]
		group.Go(func() {
			defer w.recoverMessage()
			var chosen *Decision
			w.session, chosen, w.err = open(w.e)
			if w.err == nil && w.session == nil && w.e.Kind == Publish {
				w.err = ErrProcessing
			}
			if w.err == nil && chosen != nil {
				w.use(chosen)
			}
		})
	}
	group.Wait()
}

// use 完整替换本地候选。并发首次执行允许得到不同值，但不能保留输家的任何动作。
func (w *work) use(d *Decision) {
	w.selected = d
	w.p = Product{Config: d.Config}
	w.primary, w.output, w.missing = nil, ScriptOutput{}, false
	w.r.script = d.EncodeReply
	w.ms = messageSet{method: d.Method, id: d.ID, wantAck: true, encode: d.EncodeReply}
	w.out = outcome{
		verdict: verdict{
			events: d.Events, dropped: d.Dropped, code: d.Code, reason: d.Reason,
			droppedProperties: d.DroppedProperties, droppedEvents: d.DroppedEvents,
		},
		ack: verdict{code: d.ReplyCode}, own: d.Own, duplicate: d.Duplicate,
	}
	w.reply, w.store = d.Reply, d.RecordDedup
	w.pool, w.deferReason = d.Pool, ""
	if d.Kind == Transfer {
		w.deferReason = d.Reason
	}
	if w.store {
		w.key, w.store = w.ms.dedup(w.e)
		// 无需编码应答的原始数据仍与同租户脚本组中的重发共用去重索引。
		w.r.script = w.r.script || classify(w.e).script
	}
	w.progress.MaxEventSeq = d.MaxEventSeq
}

func (w *work) propose() Decision {
	if w.deferReason != "" {
		return Decision{Kind: Transfer, Config: w.p.Config, Pool: w.pool, Reason: w.deferReason}
	}
	w.prepareReply()
	return Decision{
		Kind: Decided, Config: w.p.Config, Events: w.out.events, Method: w.ms.method, ID: w.ms.id,
		Reply: w.reply, EncodeReply: w.ms.encode && w.reply.Payload != nil, RecordDedup: w.store,
		Code: w.out.code, ReplyCode: w.out.savedCode(&w.ms), Reason: w.out.reason,
		Own: w.out.own, Duplicate: w.out.duplicate,
		Dropped: w.out.dropped, DroppedProperties: w.out.droppedProperties, DroppedEvents: w.out.droppedEvents,
	}
}

func (w *work) selectPlan(ctx context.Context, d Decision, reply bool) {
	if w.err != nil {
		return
	}
	selected, err := w.session.Select(ctx, d, reply)
	switch {
	case err != nil:
		w.err = err
	case selected == nil:
		w.err = ErrProcessing
	default:
		w.use(selected)
	}
}

func (w *work) selectInput(ctx context.Context) {
	defer w.recoverMessage()
	if w.primary != nil {
		// 同批设备重发须等第一项实际提交。其首项若只转存，尚不能据此判定重发窗口命中。
		if w.primary.deferred || w.primary.selected == nil || w.primary.selected.Kind != Decided {
			w.err = ErrProcessing
			return
		}
		w.follow()
	}
	if w.err != nil {
		return
	}
	if w.out.err != nil {
		// 模型查询失败时即使已有 REPLY 也不能泄漏不完整的输出。
		w.err = w.out.err
		return
	}
	w.selectPlan(ctx, w.propose(), false)
}

func (p *Pipeline) transferPlan(ctx context.Context, w *work) {
	defer w.recoverMessage()
	stage, done := p.stage(ctx, "defer", publishBudget)
	defer done()
	seq, err := w.session.Transfer(stage)
	switch {
	case err != nil:
		w.err = err
	case seq <= 0:
		w.err = ErrProcessing
	default:
		w.progress.MaxRetrySeq, w.deferred = seq, true
		p.Metrics.ScriptRetry(w.pool, w.deferReason)
	}
}
