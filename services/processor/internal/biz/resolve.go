package biz

import (
	"context"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/protocol/alink"
)

// forbiddenSignal 阻止模拟信封或来源错误的信封改变会话、送达和防抖状态。
// PUBLISH 由路由和逐元素校验过滤，追踪码 403 仍可能伴随合法上报。
func (w *work) forbiddenSignal() bool {
	return w.e.Kind != Publish && (w.e.InvalidSource || w.e.Simulated)
}

func (w *work) needsProduct() bool {
	defer w.recoverMessage()
	if w.forbiddenSignal() {
		w.out.code = alink.CodeForbidden
		return false
	}
	if w.e.Kind == Publish {
		w.r = classify(w.e)
		return w.r.op != reject
	}
	// SCRIPT_RETRY 只能转存待执行脚本的 PUBLISH。投递回执与上下线均不得从该流产生。
	if w.e.Retry {
		w.err = ErrEnvelopeInvalid
		return false
	}
	return debounced(w.e)
}

func (p *Pipeline) resolve(ctx context.Context, jobs []work) {
	ctx, done := p.stage(ctx, "resolve", 2*time.Second)
	defer done()
	keys := make([]string, 0, len(jobs))
	lookup := make(map[string][]*work)
	for i := range jobs {
		w := &jobs[i]
		if !w.active() || w.selected != nil || !w.needsProduct() {
			continue
		}
		key := w.e.ProductKey
		if _, ok := lookup[key]; !ok {
			keys = append(keys, key)
		}
		lookup[key] = append(lookup[key], w)
	}
	if len(keys) == 0 {
		return
	}
	products, errs := p.Products.Resolve(ctx, keys)
	recheck := make(map[string][]*work)
	for key, items := range lookup {
		product, ok := products[key]
		err := errs[key]
		if !ok && err == nil {
			err = ErrProductUnavailable
		}
		for _, w := range items {
			w.assign(product, err)
			if w.unknownCustom() {
				recheck[key] = append(recheck[key], w)
			}
		}
	}
	p.refresh(ctx, recheck, false)
	for i := range jobs {
		w := &jobs[i]
		if !w.missing && w.selected == nil {
			w.r = w.r.permitted(w.p, w.e.Simulated)
		}
	}
}

func (w *work) unknownCustom() bool {
	_, known := w.p.Config.Publishers[w.r.info.Path]
	return w.r.op == custom && w.active() && !w.missing && !known
}

// refresh 只在确定新版可用时覆盖旧判定。超时或复核失败保留原结论。
func (p *Pipeline) refresh(ctx context.Context, byKey map[string][]*work, decide bool) {
	if len(byKey) == 0 {
		return
	}
	ctx, done := p.stage(ctx, "recheck", recheckBudget)
	defer done()
	var group errgroup.Group
	for key, jobs := range byKey {
		group.Go(func() error {
			defer recoverJobs(jobs)
			product, newer, err := p.Products.Recheck(ctx, key)
			if err != nil || !newer || ctx.Err() != nil || (decide && product.Model.Err != nil) {
				return err
			}
			for _, w := range jobs {
				w.assign(product, nil)
				w.warning = "product_refreshed"
				if decide && w.active() {
					w.decide()
				}
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return
	}
}

func (p *Pipeline) decide(ctx context.Context, jobs []*work) {
	recheck := make(map[string][]*work)
	for _, w := range jobs {
		if !w.active() || w.e.Kind != Publish || w.primary != nil || w.out.own || w.out.duplicate {
			continue
		}
		if ctx.Err() != nil {
			w.err = ErrProcessing
			continue
		}
		w.decide()
		if w.out.recheck {
			k := w.e.ProductKey
			recheck[k] = append(recheck[k], w)
		}
	}
	p.refresh(ctx, recheck, true)
	for _, w := range jobs {
		if w.active() && w.e.Kind == Publish && len(w.out.events) == 0 {
			w.out.latency = max(0, p.Clock.Since(w.e.ReceiveTime))
		}
	}
}

func (w *work) decide() {
	defer w.recoverMessage()
	w.out = w.ms.decide(w.e, w.p)
}
