package biz

import (
	"context"
	"sync"
)

// ingest 复用原规范化、状态处理和去重窗口，所有新业务输出必须先经过选择。
// 脚本组仍按租户并行，慢组不会拖住普通组的发布和凭证。
func (p *Pipeline) ingest(ctx context.Context, jobs []*work, scripted, lagging bool) {
	defer func() {
		if recover() != nil {
			for _, w := range jobs {
				if w.err == nil {
					// 包括已转存、但还没有完成凭证的项目。
					w.err = ErrHandlerPanic
				}
			}
		}
	}()
	p.compute(ctx, jobs, scripted, lagging)
	first := make([]*work, 0, len(jobs))
	var followers []*work
	for _, w := range jobs {
		if w.primary != nil {
			followers = append(followers, w)
		} else {
			first = append(first, w)
		}
	}
	p.selectAndPublish(ctx, first)
	if len(followers) > 0 {
		p.selectAndPublish(ctx, followers)
	}
	p.finishPlans(ctx, jobs)
	p.confirmInputs(ctx, jobs)
}

func (p *Pipeline) compute(ctx context.Context, jobs []*work, scripted, lagging bool) {
	fresh := make([]*work, 0, len(jobs))
	for _, w := range jobs {
		if w.e.Kind == Publish && w.selected == nil {
			fresh = append(fresh, w)
		}
	}
	if len(fresh) == 0 {
		return
	}
	if !scripted {
		p.lookup(ctx, jobs)
		p.decide(ctx, fresh)
		return
	}
	// 物模型未命中时可能刷新产品，已有的脚本结果仍须绑定当时实际调用的版本。
	versions := make([]int64, len(fresh))
	for i, w := range fresh {
		versions[i] = w.p.Config.ScriptVersion
	}
	p.runScripts(ctx, fresh, false, lagging)
	ready := make([]*work, 0, len(fresh))
	for _, w := range fresh {
		if w.deferReason == "" {
			ready = append(ready, w)
		}
	}
	p.lookup(ctx, jobs)
	p.decide(ctx, ready)
	for i, w := range fresh {
		w.p.Config.ScriptVersion = versions[i]
	}
}

func (p *Pipeline) selectAndPublish(ctx context.Context, jobs []*work) {
	start := p.Clock.Now()
	var group sync.WaitGroup
	for _, w := range jobs {
		if w.active() && w.e.Kind == Publish && w.selected == nil {
			group.Go(func() { w.selectInput(ctx) })
		}
	}
	group.Wait()
	p.Metrics.Stage(ctx, "select", p.Clock.Since(start))
	immediate := make([]*work, 0, len(jobs))
	for _, w := range jobs {
		if !w.active() {
			continue
		}
		if w.e.Kind != Publish {
			if w.pendingSignal() {
				immediate = append(immediate, w)
			}
			continue
		}
		switch w.selected.Kind {
		case Decided:
			if len(w.out.events) == 0 {
				w.out.latency = max(0, p.Clock.Since(w.e.ReceiveTime))
			}
			immediate = append(immediate, w)
		case Transfer:
			group.Go(func() { p.transferPlan(ctx, w) })
		case Replied, Encoding, Finished:
			// 这些状态已证明业务发布，不得因写回执失败再次解码。
		default:
			w.err = ErrProcessing
		}
	}
	if len(immediate) > 0 {
		p.publish(ctx, immediate)
	}
	group.Wait()
}

func (w *work) pendingSignal() bool {
	if w.selected == nil {
		return true
	}
	if w.selected.Kind != Finished {
		w.err = ErrProcessing
	}
	return false
}

func (p *Pipeline) finishPlans(ctx context.Context, jobs []*work) {
	committed := make([]*work, 0, len(jobs))
	notify := make([]*work, 0, len(jobs))
	var encode []*work
	for _, w := range jobs {
		if !w.active() || w.e.Kind != Publish || w.selected.Kind == Finished {
			continue
		}
		if w.selected.Kind == Decided {
			committed = append(committed, w)
		}
		notify = append(notify, w)
		if w.ms.encode {
			encode = append(encode, w)
		}
	}
	p.record(ctx, committed)
	if len(encode) > 0 {
		p.runScripts(ctx, encode, true, false)
		var group sync.WaitGroup
		for _, w := range encode {
			if w.selected.Kind == Decided {
				group.Go(func() { p.freezeReply(ctx, w) })
			}
		}
		group.Wait()
	}
	for _, w := range notify {
		if w.selected.Kind == Replied || w.selected.Kind == Encoding {
			// 第一次业务发布已产生追踪，编码重试只补原连接应答。
			w.out.own = true
		}
		p.notify(ctx, w)
	}
}

func (p *Pipeline) freezeReply(ctx context.Context, w *work) {
	defer w.recoverMessage()
	d := Decision{
		Config: w.p.Config, Kind: Replied, Reason: w.out.reason, Reply: w.reply,
		MaxEventSeq: w.progress.MaxEventSeq,
	}
	switch {
	case w.e.Retry && w.err != nil:
		// SCRIPT_RETRY 上的临时故障只保留原项，后续重投从编码恢复。
		d.Kind, d.EncodeReply, d.Reply = Encoding, true, w.selected.Reply
	case w.err != nil:
		return
	case w.deferReason != "":
		d.Kind, d.EncodeReply, d.Reply = Transfer, true, w.selected.Reply
		d.Pool, d.Reason = w.pool, w.deferReason
	}
	chosen, err := w.session.Select(ctx, d, true)
	if err != nil {
		w.err = err
		return
	}
	if chosen == nil {
		w.err = ErrProcessing
		return
	}
	w.err, w.reply = nil, chosen.Reply
	switch chosen.Kind {
	case Replied:
		w.out.reason = chosen.Reason
	case Transfer:
		w.pool, w.deferReason = chosen.Pool, chosen.Reason
		p.transferPlan(ctx, w)
	default:
		w.err = ErrProcessing
	}
}

func (p *Pipeline) confirmInputs(ctx context.Context, jobs []*work) {
	batch := make([]Completion, 0, len(jobs))
	success := make([]*work, 0, len(jobs))
	for _, w := range jobs {
		if w.err == nil {
			batch = append(batch, w.progress)
			success = append(success, w)
		}
	}
	if len(batch) == 0 {
		return
	}
	stage, done := p.stage(ctx, "receipt", publishBudget)
	defer done()
	errs := p.Ingest.Confirm(stage, batch)
	for i, w := range success {
		if len(errs) != len(batch) {
			w.err = ErrProcessing
		} else {
			w.err = errs[i]
		}
	}
}
