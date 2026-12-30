package biz

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/protocol/topic"
)

// publish 中每组操作只写本组拥有的 work。登记和会话查询失败时，降级的
// OFFLINE 也必须在本阶段的同一截止时间前得到发布确认。
func (p *Pipeline) publish(ctx context.Context, jobs []*work) {
	ctx, done := p.stage(ctx, "publish", publishBudget)
	defer done()
	plan := p.plan(jobs)
	var g errgroup.Group
	if len(plan.cancel) > 0 {
		g.Go(func() error { p.cancel(ctx, plan.cancel); return nil })
	}
	if len(plan.schedule) > 0 {
		g.Go(func() error { p.schedule(ctx, plan.schedule); return nil })
	}
	if len(plan.expired) > 0 {
		g.Go(func() error { defer recoverJobs(plan.expired); p.expire(ctx, plan.expired); return nil })
	}
	p.publishEvents(ctx, plan.immediate)
	if err := g.Wait(); err != nil {
		for _, w := range jobs {
			if w.active() {
				w.err = err
			}
		}
	}
}

func (p *Pipeline) publishEvents(ctx context.Context, jobs []*work) {
	defer recoverJobs(jobs)
	count := 0
	for _, w := range jobs {
		count += len(w.out.events)
	}
	if count == 0 {
		return
	}
	events := make([]Event, 0, count)
	for _, w := range jobs {
		events = append(events, w.out.events...)
	}
	result := p.Publisher.PublishEvents(ctx, events)
	start := 0
	for _, w := range jobs {
		n := len(w.out.events)
		if n == 0 {
			continue
		}
		if len(result) != len(events) {
			w.err = ErrProcessing
			continue
		}
		p.confirm(ctx, w, result[start:start+n])
		start += n
	}
}

func (p *Pipeline) confirm(ctx context.Context, w *work, res []Published) {
	defer w.recoverMessage()
	var at time.Time
	for _, r := range res {
		if r.ConfirmedAt.After(at) {
			at = r.ConfirmedAt
		}
		if r.Err != nil {
			w.err = r.Err
			return
		}
		if w.e.Delivery != nil && !w.progress.observe(r) {
			w.err = ErrProcessing
			return
		}
	}
	w.err = w.out.err
	if w.err != nil {
		return
	}
	if at.IsZero() {
		at = p.Clock.Now()
	}
	w.out.latency = max(0, at.Sub(w.e.ReceiveTime))
	// 恢复时跳过实时产品解析。拆分计划只有打包上报推送，不能按单点是否迟到区分两种上行。
	live := w.selected == nil || len(w.selected.Subjects) == 0 || classify(w.e).info.Kind == topic.KindPackPost
	for i := range w.out.events {
		ev := &w.out.events[i]
		for j := range ev.Points {
			p.Metrics.Points("rule", ev.ruleResult(&ev.Points[j]), 1)
		}
		if live && (len(ev.Points) > 0 || ev.State != nil) {
			p.Notify.Realtime(ctx, *ev, res[i].Bytes)
		}
	}
}
