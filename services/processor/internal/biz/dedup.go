package biz

import (
	"context"
)

func (k DedupKey) identity() DedupKey {
	k.Source, k.Bucket = [2]byte{}, 0
	return k
}

func restoredDedup(jobs []*work) map[DedupKey]*work {
	byKey := make(map[DedupKey]*work)
	// 已选择但尚未确认的首项也参与批内去重。新项须等待其确实发布，
	// 输入顺序不影响这个依赖，多个已冻结决定则保持各自内容。
	for _, w := range jobs {
		if w.active() && w.store && w.selected != nil && w.selected.Kind == Decided {
			byKey[w.key.identity()] = w
		}
	}
	return byKey
}

func (p *Pipeline) lookup(ctx context.Context, jobs []*work) {
	byKey := restoredDedup(jobs)
	var first []*work
	var keys []DedupKey
	for _, w := range jobs {
		if !w.active() || w.e.Kind != Publish || w.selected != nil || w.deferReason != "" {
			continue
		}
		if !w.prepare() || w.r.op == unsupported {
			continue
		}
		identity := w.key.identity()
		if prev := byKey[identity]; prev != nil {
			w.primary = prev
			continue
		}
		byKey[identity] = w
		w.store = true
		first = append(first, w)
		keys = append(keys, w.key)
	}
	if len(keys) == 0 {
		return
	}
	ctx, done := p.stage(ctx, "dedup", dedupBudget)
	defer done()
	hits, err := p.Window.Lookup(ctx, keys)
	if err != nil || len(hits) != len(keys) {
		p.Metrics.DedupError()
		return
	}
	for i, hit := range hits {
		p.Metrics.Dedup(hit.Found)
		if hit.Found {
			first[i].out = duplicate(hit.Code, hit.Own)
			first[i].store = false
		}
	}
}

func (w *work) follow() {
	first := w.primary
	if first == nil {
		return
	}
	w.err = first.err
	if w.err != nil {
		return
	}
	code := first.out.savedCode(&first.ms)
	w.out = duplicate(code, first.e.MID == w.e.MID)
}

// record 先等所有事件确认，再写窗口。部分成功或提前发布的 REPLY 不能屏蔽后续重投。
func (p *Pipeline) record(ctx context.Context, jobs []*work) {
	var entries []DedupEntry
	for _, w := range jobs {
		if w.e.Kind != Publish || !w.active() {
			continue
		}
		w.follow()
		if w.err != nil || w.out.own {
			continue
		}
		if w.primary != nil {
			p.Metrics.Dedup(true)
			w.out.latency = max(0, p.Clock.Since(w.e.ReceiveTime))
		}
		p.observe(ctx, w)
		if w.store {
			entries = append(entries, DedupEntry{Key: w.key, Code: w.out.savedCode(&w.ms)})
		}
	}
	if len(entries) == 0 {
		return
	}
	ctx, done := p.stage(ctx, "record", dedupBudget)
	defer done()
	if err := p.Window.Record(ctx, entries); err != nil {
		p.Metrics.DedupError()
	}
}

func (p *Pipeline) observe(ctx context.Context, w *work) {
	source := "uplink"
	if w.e.Retry {
		source = "script_retry"
	}
	p.Metrics.Latency(ctx, source, w.e.TraceParent, w.out.latency)
	if w.out.duplicate {
		return
	}
	properties, events := 0, 0
	for i := range w.out.events {
		ev := &w.out.events[i]
		properties += len(ev.Points)
		if ev.Report != nil {
			events++
		}
	}
	p.Metrics.Points("property", "accepted", properties)
	p.Metrics.Points("event", "accepted", events)
	p.Metrics.Points("property", "dropped", w.out.droppedProperties)
	p.Metrics.Points("event", "dropped", w.out.droppedEvents)
}

// replies 只处理已经提交的信封。重试编码前已判定是否追踪，命中自身记录时不再产生。
func (p *Pipeline) replies(ctx context.Context, jobs []*work, scripted bool) {
	var committed []*work
	for _, w := range jobs {
		if w.e.Kind != Publish || !w.active() {
			continue
		}
		w.prepareReply()
		if w.active() {
			committed = append(committed, w)
		}
	}
	if scripted {
		p.runScripts(ctx, committed, true, false)
	}
	for _, w := range committed {
		p.notify(ctx, w)
	}
}

func (w *work) prepare() bool {
	defer w.recoverMessage()
	w.ms = prepare(w.e, w.r, w.p, w.missing, w.output)
	var ok bool
	w.key, ok = w.ms.dedup(w.e)
	return ok
}

func (w *work) prepareReply() {
	defer w.recoverMessage()
	if !w.ms.expectsReply(w.e, w.r) {
		return
	}
	body, err := w.ms.reply(w.e, w.r, w.out)
	if err != nil {
		w.out.reason = "reply_encode_failed"
		return
	}
	w.reply = body
}

func (p *Pipeline) notify(ctx context.Context, w *work) {
	defer w.recoverMessage()
	if w.active() && w.reply.Payload != nil {
		if ctx.Err() != nil {
			w.err = ErrProcessing
		} else {
			p.Notify.Reply(ctx, w.reply)
		}
	}
	if w.out.needsTrace(w.e, w.p) {
		tr := w.ms.trace(w.e, w.p, w.out)
		w.trace = &tr
	}
}

// trace 在全部分组处理完成后一次发布本批的追踪。
func (p *Pipeline) trace(ctx context.Context, jobs []work) {
	var traces []MessageTrace
	for i := range jobs {
		if tr := jobs[i].trace; tr != nil {
			traces = append(traces, *tr)
		}
	}
	if len(traces) > 0 {
		p.Notify.Trace(ctx, traces)
	}
}
