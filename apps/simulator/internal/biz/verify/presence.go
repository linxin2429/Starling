package verify

import (
	"context"
	"errors"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
)

type onlinePage struct {
	count int
	times map[string]int64
}

func (e *Engine) fetchOnline(ctx context.Context, countOnly bool) (map[string]onlinePage, error) {
	pages := make(map[string]onlinePage, len(e.tenants))
	var mu sync.Mutex
	g, work := errgroup.WithContext(ctx)
	for tenant, keys := range e.tenants {
		g.Go(func() error {
			page, err := e.listOnline(work, tenant, keys, countOnly)
			if err != nil {
				return err
			}
			mu.Lock()
			pages[tenant] = page
			mu.Unlock()
			return nil
		})
	}
	return pages, g.Wait()
}

func (e *Engine) listOnline(ctx context.Context, tenant string, keys []string, countOnly bool) (onlinePage, error) {
	if countOnly {
		_, count, _, err := e.API.Online(ctx, tenant, keys, "", 1)
		return onlinePage{count: count}, err
	}
	p := onlinePage{times: map[string]int64{}}
	seen := map[string]bool{}
	for token := ""; ; {
		if seen[token] {
			return onlinePage{}, errors.New("在线列表返回重复的分页标识")
		}
		seen[token] = true
		ids, _, next, err := e.API.Online(ctx, tenant, keys, token, 500)
		if err != nil {
			return onlinePage{}, err
		}
		read := e.Clock.Now().UnixMilli()
		for _, id := range ids {
			if v := e.devices[id]; v != nil && v.TenantID != tenant {
				return onlinePage{}, errors.New("平台返回了其他租户的设备")
			}
			p.times[id] = read
		}
		if next == "" {
			return p, nil
		}
		token = next
	}
}

func (e *Engine) presence(ctx context.Context, o Options) (*Result, error) {
	if o.At.UnixMilli() < e.span.Start {
		return nil, ErrConfiguration
	}
	if o.Watch {
		return e.watch(ctx, o)
	}
	r := &Result{Kind: o.Kind, Devices: len(e.devices)}
	counts, err := e.fetchOnline(ctx, true)
	if err != nil {
		return nil, err
	}
	pages, err := e.fetchOnline(ctx, false)
	if err != nil {
		return nil, err
	}
	records, err := e.afterRead(ctx)
	if err != nil {
		return nil, err
	}
	e.checkInitial(r, records, o.At.UnixMilli(), counts, pages)
	if r.Mismatch > 0 || r.Extra > 0 {
		r.finish()
		return r, nil
	}
	return e.converge(ctx, r, o.At, records)
}

func (e *Engine) afterRead(ctx context.Context) (history, error) {
	if err := e.delay(ctx, 2*time.Second); err != nil {
		return nil, err
	}
	return e.history()
}

func latest(events []ledger.Connection, at int64) ledger.Connection {
	for i := len(events) - 1; i >= 0; i-- {
		if events[i].MS <= at {
			return events[i]
		}
	}
	return ledger.Connection{}
}

func (e *Engine) checkInitial(r *Result, h history, at int64, counts, pages map[string]onlinePage) {
	ceiling := map[string]int{}
	for id, p := range e.devices {
		event := latest(h[id], at)
		if event.Event == "up" {
			r.Connected++
		}
		if event.Event == "up" || event.Event == "down" && event.MS >= at-p.DebounceMS-5000 {
			ceiling[p.TenantID]++
		}
	}
	for tenant, c := range counts {
		r.Online += c.count
		if c.count > ceiling[tenant] {
			r.wrong(Issue{
				Kind: "presence", At: at, Expected: int64(ceiling[tenant]), Actual: int64(c.count),
				Diagnosis: "在线数超过防抖允许范围",
			})
		}
	}
	e.checkPageTimes(r, h, at, pages)
	r.observe(at)
}

func (e *Engine) checkPageTimes(r *Result, h history, at int64, pages map[string]onlinePage) {
	for _, p := range pages {
		for id, read := range p.times {
			dev := e.devices[id]
			if dev != nil {
				event := latest(h[id], read)
				if event.MS > at {
					r.Excluded++
					continue
				}
				if event.Event == "up" || event.Event == "down" && event.MS >= at-dev.DebounceMS-5000 {
					continue
				}
			}
			r.Extra++
			r.issue(Issue{Kind: "presence", Device: id, Actual: 1, At: at, Diagnosis: "持续离线的设备仍被列为在线"})
		}
	}
}

func (r *Result) observe(ms int64) {
	r.Observations = append(r.Observations, Observation{At: ms, Connected: r.Connected, Online: r.Online})
}

func (e *Engine) converge(ctx context.Context, r *Result, at time.Time, h history) (*Result, error) {
	deadline := at.Add(10 * time.Minute)
	for {
		now := e.Clock.Now()
		stable, invalid := e.stable(h, at.UnixMilli(), now.UnixMilli())
		if invalid {
			r.ExitCode = 4
			r.Reason = "检查时刻之后仍有主动断开"
			return r, nil
		}
		if stable {
			records, done, err := e.confirm(ctx, r, at, now)
			if err != nil {
				return nil, err
			}
			if done {
				return r, nil
			}
			h = records
			continue
		}
		if !now.Before(deadline) {
			e.timeout(r, h, now)
			r.finish()
			return r, nil
		}
		if err := e.delay(ctx, min(2*time.Second, deadline.Sub(now))); err != nil {
			return nil, err
		}
		var err error
		h, err = e.history()
		if err != nil {
			return nil, err
		}
	}
}

func (e *Engine) stable(h history, at, now int64) (bool, bool) {
	steady := true
	for id, p := range e.devices {
		for _, event := range h[id] {
			if event.MS > at && event.Event == "down" && event.By == "sim" {
				return false, true
			}
			if event.MS > now-p.DebounceMS-5000 {
				steady = false
			}
		}
		c := latest(h[id], now)
		if c.Event != "up" && !c.Final {
			steady = false
		}
	}
	return steady, false
}

func (e *Engine) compareOnline(r *Result, h history, pages map[string]onlinePage) {
	present := map[string]bool{}
	for _, p := range pages {
		for id := range p.times {
			present[id] = true
		}
	}
	r.Online = len(present)
	r.Connected = 0
	for id := range e.devices {
		r.Compared++
		events := h[id]
		if events[len(events)-1].Event != "up" {
			continue
		}
		r.Connected++
		if !present[id] {
			r.Missing++
			r.issue(Issue{Kind: "presence", Device: id, Expected: 1, Diagnosis: "漏报上线"})
		}
		delete(present, id)
	}
	for id := range present {
		r.Extra++
		r.issue(Issue{Kind: "presence", Device: id, Actual: 1, Diagnosis: "幽灵在线"})
	}
	r.observe(e.Clock.Now().UnixMilli())
}

func (e *Engine) watch(ctx context.Context, o Options) (*Result, error) {
	r := &Result{Kind: "presence-watch", Devices: len(e.devices)}
	for e.Clock.Now().UnixMilli() < e.span.End {
		start := e.Clock.Now()
		pages, err := e.fetchOnline(ctx, true)
		if err != nil {
			return nil, err
		}
		h, err := e.afterRead(ctx)
		if err != nil {
			return nil, err
		}
		r.Online, r.Connected = 0, 0
		for _, p := range pages {
			r.Online += p.count
		}
		for _, events := range h {
			if latest(events, start.UnixMilli()).Event == "up" {
				r.Connected++
			}
		}
		r.observe(start.UnixMilli())
		if o.Progress != nil {
			if err := o.Progress(r); err != nil {
				return nil, err
			}
		}
		next := min(e.span.End, start.Add(10*time.Second).UnixMilli())
		if err := e.delay(ctx, e.Clock.Until(time.UnixMilli(next))); err != nil {
			return nil, err
		}
	}
	return r, nil
}

func (e *Engine) timeout(r *Result, h history, now time.Time) {
	r.wrong(Issue{Kind: "presence", Diagnosis: "十分钟内未恢复稳定"})
	for id := range e.devices {
		c := latest(h[id], now.UnixMilli())
		if c.Event != "up" && !c.Final {
			r.Missing++
			r.issue(Issue{Kind: "presence", Device: id, Expected: 1})
		}
	}
}

func (e *Engine) confirm(ctx context.Context, r *Result, at, now time.Time) (history, bool, error) {
	before := now.UnixMilli()
	pages, err := e.fetchOnline(ctx, false)
	if err != nil {
		return nil, false, err
	}
	h, err := e.afterRead(ctx)
	if err != nil {
		return nil, false, err
	}
	if steady, bad := e.stable(h, at.UnixMilli(), before); steady && !bad {
		e.compareOnline(r, h, pages)
		r.finish()
		return h, true, nil
	}
	return h, false, nil
}
