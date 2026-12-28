package ruleengine

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"time"
)

type virtualRun struct {
	plan                       *Plan
	parent                     *virtualRun
	prefix, parentPath, object string
	ordinal                    int
	cursor                     *Cursor
	childIntent                *Intent
	deadline                   time.Time
}

func (s *simulator) account(e *virtualEvent, d Decision) bool {
	s.nodes += d.Nodes
	s.actions += len(d.Actions)
	if s.nodes > simNodes {
		s.stop("TRUNCATED", "NODES", e)
		return false
	}
	if s.actions > simActions {
		s.stop("TRUNCATED", "ACTIONS", e)
		return false
	}
	for _, t := range d.Trace {
		s.record(e, Record{Kind: "NODE", Path: cmp.Or(t.Path, t.NodeID), State: string(t.Truth), Reason: t.Reason})
	}
	return s.active()
}

func (s *simulator) admit(e *virtualEvent, r *virtualRun, obj *objectSlot, d Decision) bool {
	if len(d.Actions) == 0 {
		return true
	}
	p := r.plan
	budget, last, reason := p.Admit(e.at, s.budgets[p], obj.last, d.Recovery)
	s.budgets[p] = budget
	obj.last = last
	if reason != "" {
		s.deferAction(e, obj, d, reason, budget)
		return false
	}
	return true
}

func (s *simulator) consume(e *virtualEvent, r *virtualRun, d Decision) error {
	if r.cursor == nil && d.Cursor != nil {
		s.runs = append(s.runs, r)
	}
	r.cursor = d.Cursor
	if r.cursor == nil {
		if r.parent != nil {
			s.childResult(e, r, cmp.Or(d.Outcome, "SUCCEEDED"))
		}
		return nil
	}
	for i := range d.Actions {
		if !s.active() {
			break
		}
		if err := s.action(e, r, &d.Actions[i]); err != nil {
			return err
		}
	}
	return nil
}

func (s *simulator) action(e *virtualEvent, r *virtualRun, it *Intent) error {
	path := r.prefix + it.Path
	s.occurrences[path]++
	deadline := earlier(it.Deadline, r.deadline)
	var sendUntil time.Time
	if it.Kind == Notify {
		sendUntil = r.plan.nodes[it.NodeID].Action.NotificationDeadline(e.at, deadline)
	}
	digest, err := evidenceDigest(struct {
		Target, Method, Binding, Version string
		Revision                         int64
		Inputs                           map[string]Value
		SendUntil                        time.Time
	}{it.Target, it.Method, it.BindingID, it.VersionID, it.Revision, it.Inputs, sendUntil})
	if err != nil {
		return err
	}
	action := Record{
		Kind: "ACTION", Path: it.Path, Action: string(it.Kind), EventTime: it.EventTime,
		State: cmp.Or(it.Signal, it.Completion), Digest: digest,
	}
	if it.Kind == ManagedSignal {
		action.Evidence = e.signal
	}
	s.record(e, action)
	s.enqueueReceipt(r, Receipt{Path: it.Path, Time: deadline, Status: "TIMEOUT"}, orderTimeout)
	switch {
	case it.Kind == Delay:
		s.enqueueReceipt(r, Receipt{Path: it.Path, Revision: 1, Time: it.FireTime, Status: "SUCCEEDED"}, orderReceipt)
	case it.Kind == CallScene && r.plan.children[it.NodeID] != nil:
		child := &virtualRun{
			plan: r.plan.children[it.NodeID], parent: r, parentPath: it.Path, prefix: path + "/",
			object: r.object, ordinal: r.ordinal, childIntent: it, deadline: deadline,
		}
		s.push(&virtualEvent{at: e.at, order: orderChild, ordinal: r.ordinal, object: r.object, run: child})
	default:
		fixtures := s.fixtures[fixtureKey{path, s.occurrences[path]}]
		for i := range fixtures {
			receipt := fixtures[i]
			if receipt.Time.Before(e.at) {
				s.record(e, Record{Kind: "RECEIPT", Path: it.Path, Reason: "BEFORE_ACTION"})
				continue
			}
			receipt.Path = it.Path
			s.enqueueReceipt(r, receipt, orderReceipt)
		}
	}
	return nil
}

func (s *simulator) enqueueReceipt(r *virtualRun, receipt Receipt, order int) {
	s.push(&virtualEvent{
		at: receipt.Time, order: order, object: r.object, ordinal: r.ordinal,
		run: r, receipt: receipt,
	})
}

func (s *simulator) receipt(ctx context.Context, e *virtualEvent) error {
	r := e.run
	if r.cursor == nil || !r.live(e.at) {
		return nil
	}
	receipt := e.receipt
	item, ok := r.cursor.Pending[receipt.Path]
	if !ok {
		return nil
	}
	if e.order == orderTimeout {
		if item.Revision == math.MaxInt64 {
			return ErrInvalid
		}
		receipt.Revision = item.Revision + 1
	}
	d, err := r.plan.Resume(ctx, *r.cursor, receipt)
	if err != nil {
		return err
	}
	if !s.account(e, d) {
		return nil
	}
	state := receipt.Status
	if !d.Required {
		state = "STALE"
	}
	s.record(e, Record{Kind: "RECEIPT", Path: receipt.Path, State: state})
	return s.consume(e, r, d)
}

func (r *virtualRun) live(at time.Time) bool {
	if r.parent == nil {
		return true
	}
	if r.parent.cursor == nil || at.After(r.deadline) {
		return false
	}
	_, ok := r.parent.cursor.Pending[r.parentPath]
	return ok && r.parent.live(at)
}

func (s *simulator) child(ctx context.Context, e *virtualEvent) error {
	r := e.run
	if !r.live(e.at) {
		return nil
	}
	p, it := r.plan, r.childIntent
	params, diagnostics := p.Bind(nil, nil)
	if len(diagnostics) != 0 {
		s.stop("NOT_REPRODUCIBLE", "MISSING_CHILD_PARAMETERS", e)
		return nil
	}
	env := Envelope{
		Source: Child, MID: r.prefix, RootMID: it.Cause.RootMID, CausationMID: it.Cause.MID, Hop: it.Cause.Hop,
		TenantID: "virtual", BindingID: it.BindingID, DeviceID: e.object, EventTime: e.at, ReceiveTime: e.at,
		Fields: make(map[string]Reading, len(it.Inputs)),
	}
	for _, a := range r.parent.plan.nodes[it.NodeID].Action.Inputs {
		env.Fields[a.Key] = Reading{Value: it.Inputs[a.Key], Unit: a.Unit, SampleTime: e.at}
	}
	d, err := p.Step(ctx, Frame{Params: params}, Snapshot{}, Stimulus{Kind: Observe, Now: e.at, Envelope: env})
	if err != nil {
		return err
	}
	if !s.account(e, d) {
		return nil
	}
	key := childKey{p, e.object}
	obj := s.children[key]
	if obj == nil {
		obj = &objectSlot{plan: p, params: params}
		s.children[key] = obj
	}
	if !s.admit(e, r, obj, d) {
		s.childResult(e, r, "FAILED")
		return nil
	}
	return s.consume(e, r, d)
}

type childKey struct {
	p  *Plan
	id string
}

func (s *simulator) childResult(e *virtualEvent, r *virtualRun, status string) {
	s.enqueueReceipt(r.parent, Receipt{Path: r.parentPath, Revision: 1, Time: e.at, Status: status}, orderReceipt)
}

func (s *simulator) pending() {
	for _, id := range slices.Sorted(maps.Keys(s.objects)) {
		o := s.objects[id]
		if next := o.held; next != nil {
			s.appendPending(Record{
				EventTime: next.at, Ordinal: next.ordinal, Object: id, Kind: "QUOTA",
				Path: next.review.Actions[0].Path, State: "WAITING",
			})
		}
		if !o.state.FireTime.IsZero() {
			s.appendPending(Record{
				EventTime: o.state.FireTime, Ordinal: o.timerOrdinal, Object: id, Kind: "TIMER",
				Path: s.plan.windowID, State: "WAITING", Generation: o.state.Generation,
			})
		}
	}
	for _, r := range s.runs {
		if r.cursor == nil || !r.live(s.end) {
			continue
		}
		for _, path := range slices.Sorted(maps.Keys(r.cursor.Pending)) {
			item := r.cursor.Pending[path]
			at := earlier(item.Deadline, r.deadline)
			if !item.FireTime.IsZero() {
				at = earlier(at, item.FireTime)
			}
			s.appendPending(Record{
				EventTime: at, Ordinal: r.ordinal, Object: r.object, Kind: "RECEIPT",
				Path: r.prefix + path, State: "WAITING", Action: string(r.plan.nodes[item.NodeID].effect().Kind),
			})
		}
	}
}
