package ruleengine

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

func (s *simulator) parameters(e *virtualEvent, obj *objectSlot) error {
	params := obj.params
	for _, key := range slices.Sorted(maps.Keys(params.Values)) {
		digest, err := evidenceDigest(params.Values[key])
		if err != nil {
			return err
		}
		s.record(e, Record{Kind: "PARAMETER", Path: key, State: params.Sources[key], Digest: digest})
	}
	return nil
}

// 普通限流立即结束拟动作，托管首次激活只保留一份待核实信号。虚拟时钟按准入余额推算最早复核时刻。
func (s *simulator) deferAction(e *virtualEvent, obj *objectSlot, d Decision, reason string, budget Budget) {
	if !obj.state.Active || len(d.Actions) != 1 || d.Actions[0].Kind != ManagedSignal ||
		d.Actions[0].Signal != "RAISE" {
		s.record(e, Record{Kind: "QUOTA", State: "SKIPPED", Reason: reason})
		return
	}
	action := &d.Actions[0]
	if obj.held != nil {
		s.record(e, Record{Kind: "QUOTA", State: "COALESCED", Path: action.Path, Reason: reason})
		return
	}
	g := obj.plan.def.Guard
	at := obj.last.Add(g.Cooldown)
	if reason == "RATE_LIMITED" {
		rate := int64(cmp.Or(g.Rate, 100))
		missing := int64(time.Second) - budget.NanoTokens
		at = budget.At.Add(time.Duration((missing + rate - 1) / rate))
	}
	at = earlier(ceilMilli(at), action.Deadline)
	obj.held = &virtualEvent{
		at: at, object: e.object, order: orderReview, ordinal: e.ordinal,
		review: &d, signal: e.signal,
	}
	s.push(obj.held)
	s.record(e, Record{Kind: "QUOTA", State: "WAITING", Reason: reason, Path: action.Path})
}

func (s *simulator) checkReview(e *virtualEvent, obj *objectSlot) {
	if obj.held == nil || obj.state.Active && !obj.state.Closed {
		return
	}
	it := &obj.held.review.Actions[0]
	s.record(e, Record{Kind: "QUOTA", State: "CANCELED", Reason: "INACTIVE", Path: it.Path})
	obj.held = nil
}

func (s *simulator) review(e *virtualEvent) error {
	obj := s.objects[e.object]
	if obj.held != e {
		return nil
	}
	obj.held = nil
	d := e.review
	it := &d.Actions[0]
	if !obj.state.Active || obj.state.Closed || !e.at.Before(it.Deadline) || !obj.plan.calendars[""].open(e.at) {
		s.record(e, Record{Kind: "QUOTA", Path: it.Path, State: "CANCELED", Reason: "REVIEW_REJECTED"})
		return nil
	}
	run := &virtualRun{plan: obj.plan, object: e.object, ordinal: e.ordinal}
	if !s.admit(e, run, obj, *d) {
		return nil
	}
	s.record(e, Record{Kind: "QUOTA", Path: it.Path, State: "RELEASED"})
	return s.consume(e, run, *d)
}
