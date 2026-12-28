package biz

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/sony/gobreaker/v2"

	"github.com/linxin2429/Starling/pkg/clock"
)

// BreakerOptions 指定资源类和普通失败的熔断阈值。
type BreakerOptions struct {
	ResourceConsecutive, ResourceMinSamples, FailureConsecutive int
	ResourceRatio                                               float64
	Window, OpenTimeout                                         time.Duration
}

const (
	resource        = "resource"
	ordinary        = "ordinary"
	circuitCapacity = 10000
)

var (
	errExcluded = errors.New("script: 不计入熔断")
	errFailure  = errors.New("script: 脚本失败")
)

type circuits struct {
	mu      sync.Mutex
	clk     clock.Clock
	opts    BreakerOptions
	signals Signals
	entries map[Key]*circuit
	nextGC  time.Time
}

type circuit struct {
	cb                 *gobreaker.TwoStepCircuitBreaker[struct{}]
	lastFailure, until time.Time
	category           string
	probing            bool
	window             counts
}

// 按秒聚合最近窗口的样本。只有发生过失败的键才分配存储。
type bucket struct {
	start                      time.Time
	total, resources, ordinary int
}

type counts struct {
	buckets        []bucket
	run            int
	resourceReason string
}

func (c *counts) record(now time.Time, opts BreakerOptions, r Result) string {
	minTime := now.Add(-opts.Window)
	for len(c.buckets) > 0 && !c.buckets[0].start.After(minTime) {
		c.buckets = c.buckets[1:]
	}
	if len(c.buckets) == 0 || now.Sub(c.buckets[len(c.buckets)-1].start) >= time.Second {
		c.buckets = append(c.buckets, bucket{start: now})
	}
	last := &c.buckets[len(c.buckets)-1]
	last.total++
	if isResource(r.Reason) {
		last.resources++
		c.run++
		c.resourceReason = r.Reason
	} else {
		c.run = 0
		if r.Status == OK {
			for i := range c.buckets {
				c.buckets[i].ordinary = 0
			}
		} else {
			last.ordinary++
		}
	}
	var samples, exhausted, failures int
	for _, b := range c.buckets {
		samples += b.total
		exhausted += b.resources
		failures += b.ordinary
	}
	if c.run >= opts.ResourceConsecutive ||
		samples >= opts.ResourceMinSamples && float64(exhausted) >= opts.ResourceRatio*float64(samples) {
		return resource
	}
	if failures >= opts.FailureConsecutive {
		return ordinary
	}
	return ""
}

func isResource(reason string) bool {
	return reason == ReasonTimeout || reason == ReasonMemory || reason == ReasonCrash
}

func newCircuits(clk clock.Clock, o BreakerOptions, signals Signals) *circuits {
	return &circuits{clk: clk, opts: o, signals: signals, entries: make(map[Key]*circuit)}
}

func (cs *circuits) create(key Key) *circuit {
	if len(cs.entries) >= circuitCapacity {
		cs.evict()
	}
	c := &circuit{}
	c.cb = gobreaker.NewTwoStepCircuitBreaker[struct{}](gobreaker.Settings{
		Name: "script", MaxRequests: 1, Timeout: cs.opts.OpenTimeout,
		ReadyToTrip: func(gobreaker.Counts) bool { return c.category != "" },
		IsExcluded:  func(err error) bool { return errors.Is(err, errExcluded) },
	})
	cs.entries[key] = c
	return c
}

// evict 优先回收关闭状态中最久未失败的一项。
func (cs *circuits) evict() {
	var oldest Key
	var found, closed bool
	for k, v := range cs.entries {
		free := v.cb.State() == gobreaker.StateClosed
		if !found || free && !closed || free == closed && v.lastFailure.Before(cs.entries[oldest].lastFailure) {
			oldest, found, closed = k, true, free
		}
	}
	delete(cs.entries, oldest)
}

func (cs *circuits) check(k Key) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	now := cs.clk.Now()
	if !now.Before(cs.nextGC) {
		cs.nextGC = now.Add(time.Minute)
		for key, c := range cs.entries {
			if now.Sub(c.lastFailure) >= 10*time.Minute && c.cb.State() == gobreaker.StateClosed {
				delete(cs.entries, key)
			}
		}
	}
	c := cs.entries[k]
	if c != nil && (c.probing || c.cb.State() == gobreaker.StateOpen) {
		return cs.rejected(k, c)
	}
	return nil
}

func (cs *circuits) rejected(k Key, c *circuit) error {
	ms := max(0, cs.clk.Until(c.until).Milliseconds())
	if k.IsRule() {
		return ErrCircuitOpen.WithMetadata("rule_id", k.RuleID.String(), "version", k.VersionID.String(),
			"node_id", k.NodeID, "retry_after_ms", strconv.FormatInt(ms, 10))
	}
	return ErrCircuitOpen.WithMetadata("product_id", k.ProductID.String(), "version", strconv.FormatInt(k.Version, 10),
		"retry_after_ms", strconv.FormatInt(ms, 10))
}

// attempt 将半开的加载和首条执行合并为一次探测。编译语法错误、缺少入口或平台故障不消耗探测名额。
type attempt struct {
	cs    *circuits
	key   Key
	fn    Function
	probe *circuit
	done  func(error)
}

func (cs *circuits) begin(key Key, fn Function) (*attempt, error) {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	a := &attempt{cs: cs, key: key, fn: fn}
	c := cs.entries[key]
	if c == nil || c.cb.State() == gobreaker.StateClosed {
		return a, nil
	}
	done, err := c.cb.Allow()
	if err != nil {
		return nil, cs.rejected(key, c)
	}
	c.probing = true
	a.probe, a.done = c, done
	return a, nil
}

func (a *attempt) cancel() {
	if a == nil || a.done == nil {
		return
	}
	a.cs.mu.Lock()
	defer a.cs.mu.Unlock()
	a.done(errExcluded)
	a.probe.probing = false
	a.done = nil
}

// complete 只被已执行的结果调用，返回值表示本批此时是否应被熔断。
func (a *attempt) complete(r Result) error {
	if a == nil {
		return nil
	}
	cs := a.cs
	cs.mu.Lock()
	defer cs.mu.Unlock()
	if a.done != nil {
		if err := a.resolve(r); err != nil || r.Status == OK {
			return err
		}
	}
	c := cs.entries[a.key]
	if c == nil {
		if r.Status == OK {
			return nil
		}
		c = cs.create(a.key)
	}
	if c.cb.State() != gobreaker.StateClosed {
		return cs.rejected(a.key, c)
	}
	done, err := c.cb.Allow()
	if err != nil {
		return cs.rejected(a.key, c)
	}
	now := cs.clk.Now()
	c.category = c.window.record(now, cs.opts, r)
	// 即便最后一条成功，也可能刚达到资源失败占比所需的最小样本量。
	// gobreaker 只在失败时检查 ReadyToTrip，计数和结果仍以窗口中的真实样本为准。
	if r.Status != OK || c.category != "" {
		c.lastFailure = now
		done(errFailure)
	} else {
		done(nil)
	}
	if c.category == resource {
		return a.opened(c, c.window.resourceReason)
	}
	if c.category == ordinary {
		return a.opened(c, r.Reason)
	}
	return nil
}

func (a *attempt) resolve(r Result) error {
	c := a.probe
	defer func() { a.done = nil; c.probing = false }()
	if isResource(r.Reason) || (r.Status != OK && c.category == ordinary) {
		if isResource(r.Reason) {
			c.category = resource
		}
		a.done(errFailure)
		return a.opened(c, r.Reason)
	}
	a.done(nil)
	a.cs.signals.Circuit(a.key, a.fn, false, c.category, r.Reason)
	c.category = ""
	c.window = counts{}
	return nil
}

func (a *attempt) opened(c *circuit, reason string) error {
	c.lastFailure = a.cs.clk.Now()
	c.until = c.lastFailure.Add(a.cs.opts.OpenTimeout)
	a.cs.signals.Circuit(a.key, a.fn, true, c.category, reason)
	return a.cs.rejected(a.key, c)
}
