package ruleengine

import (
	"cmp"
	"context"
	"maps"
	"math"
	"time"
)

// 一次调用的工作区，所有可变值归本次调用所有。
type evaluation struct {
	p        *Plan
	params   map[string]Value
	decision Decision
	now      time.Time
	cause    Cause
	emission Observation
	entry    string
	current  Cursor
	failure  error
}

// Step 在不改变输入、计划和旧快照的前提下，计算一次可原子提交的决定。
// 唤醒时只结算原计划对应的一个逻辑毫秒，积压的其他时刻由新的代次继续。
func (p *Plan) Step(ctx context.Context, frame Frame, before Snapshot, in Stimulus) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	version, ok := p.checkpointVersion()
	if !ok || !before.acceptsVersion(version) {
		return Decision{}, ErrInvalid
	}
	if in.Kind == Observe && !p.Match(in.Envelope) {
		return Decision{Next: before}, nil
	}
	if in.Now.IsZero() || !in.Envelope.validCause() {
		return Decision{}, ErrInvalid
	}
	if !p.prepare(&frame) {
		return Decision{}, ErrInvalid
	}
	x := evaluation{p: p, params: frame.Params.Values, now: in.Now, cause: in.Envelope.cause()}
	x.decision.Required = p.cross || p.window != nil
	if p.window == nil {
		if err := x.stateless(frame, in); err != nil {
			return Decision{}, err
		}
	} else {
		before.FormatVersion = version
		if err := x.advance(ctx, frame, before, in); err != nil {
			return Decision{}, err
		}
	}
	if x.entry != "" {
		x.begin(ctx)
		x.current.FormatVersion = version
	}
	return x.finish(ctx)
}

// 首次激活前宿主只提供键和生效时间，持久状态一律按其原格式接管。
func (s *Snapshot) acceptsVersion(version int) bool {
	return s.FormatVersion == version || s.Revision == 0 && s.FormatVersion == 0
}

func (e Envelope) validCause() bool {
	return e.MID != "" && e.Hop >= 0 && e.Hop <= 8 && (e.Hop == 0 || e.RootMID != "" && e.CausationMID != "")
}

func (x *evaluation) finish(ctx context.Context) (Decision, error) {
	if err := ctx.Err(); err != nil {
		return Decision{}, err
	}
	if x.failure != nil {
		return Decision{}, x.failure
	}
	if len(x.decision.Actions) > maxActions {
		return Decision{}, ErrBudget
	}
	if len(x.current.Pending) > 0 {
		x.trimFrozen()
		if _, err := x.current.MarshalBinary(); err != nil {
			return Decision{}, err
		}
		x.decision.Cursor = &x.current
		x.decision.Outcome = "PENDING"
	} else if x.current.Steps > 0 {
		x.decision.Outcome = x.current.outcome()
	}
	x.decision.Diagnostics = sortedDiagnostics(x.decision.Diagnostics)
	return x.decision, nil
}

func (c *Cursor) outcome() string {
	if c.Indeterminate {
		return "UNKNOWN"
	}
	if c.Failed {
		return "FAILED"
	}
	return "SUCCEEDED"
}

func (x *evaluation) note(reason string) {
	d := &x.decision
	d.Diagnostics = append(d.Diagnostics, Diagnostic{NodeID: x.p.windowID, Reason: reason})
	d.Trace = append(d.Trace, Trace{NodeID: x.p.windowID, Reason: reason})
}

func (x *evaluation) advance(ctx context.Context, f Frame, before Snapshot, in Stimulus) error {
	key := before.Key
	digest := x.p.StateDigest(f.Params)
	if !before.matches(x.p.windowID, in.Envelope, digest) {
		return ErrInvalid
	}
	x.decision.Next = before.clone()
	s := &x.decision.Next
	if s.Closed {
		x.note("CLOSED_EPOCH")
		return nil
	}
	if in.Kind == Wake && !s.validWake(in) {
		x.note("STALE_TIMER")
		return nil
	}
	if err := x.apply(ctx, f, in); err != nil {
		return err
	}
	if !x.decision.Changed {
		return nil
	}
	if before.Revision == math.MaxInt64 || s.Key != key {
		return ErrInvalid
	}
	s.Semantic = digest
	s.Revision++
	if err := x.reconcileTimer(in.Kind == Wake); err != nil {
		return err
	}
	_, err := s.MarshalBinary()
	return err
}

func (x *evaluation) apply(ctx context.Context, f Frame, in Stimulus) error {
	s := &x.decision.Next
	x.decision.Nodes++
	switch in.Kind {
	case Deactivate:
		s.Closed = true
		s.Queue, s.Hits, s.HitHops = nil, nil, nil
		s.Deadline, s.EndPeriod, s.UncertainUntil = time.Time{}, time.Time{}, time.Time{}
		x.decision.Changed = true
	case Activate:
		if s.Revision == 0 {
			x.initialize()
		}
	case Observe:
		if err := x.observe(ctx, f, in.Envelope); err != nil {
			return err
		}
	case Wake:
		if !s.next().Add(lateness(x.p.window)).Equal(in.FireTime) {
			return ErrInvalid
		}
		if err := x.settle(ctx); err != nil {
			return err
		}
	default:
		return ErrInvalid
	}
	return nil
}

func (s *Snapshot) matches(id string, e Envelope, digest [32]byte) bool {
	k := s.Key
	if !k.valid() || k.NodeID != id || s.ValidFrom.IsZero() || k.TenantID != e.TenantID || k.BindingID != e.BindingID {
		return false
	}
	if k.ObjectID != cmp.Or(e.ObjectID, e.DeviceID, e.BindingID) {
		return false
	}
	if s.Revision != 0 {
		return s.Semantic == digest && s.valid()
	}
	return s.Semantic == [32]byte{} || s.Semantic == digest
}

func (s *Snapshot) validWake(in Stimulus) bool {
	return !s.FireTime.IsZero() && in.Generation == s.Generation && in.FireTime.Equal(s.FireTime) &&
		!in.Now.Before(s.FireTime)
}

func (x *evaluation) initialize() {
	s := &x.decision.Next
	w := x.p.window
	if w.Kind == Missing && !s.Active {
		s.Start = s.ValidFrom
		s.Deadline = ceilMilli(s.ValidFrom.Add(w.FirstGrace))
		s.FirstCause = x.cause
		s.EndPeriod = x.p.calendars[""].end(s.Start, s.Deadline)
	}
	x.decision.Changed = true
}

func ceilMilli(t time.Time) time.Time {
	return t.Add(time.Millisecond - time.Nanosecond).Truncate(time.Millisecond).UTC()
}

func (x *evaluation) observe(ctx context.Context, f Frame, e Envelope) error {
	s := &x.decision.Next
	t := x.p.eventTime(e)
	if t.IsZero() || e.ReceiveTime.IsZero() {
		return ErrInvalid
	}
	if x.p.window.Kind == Offline {
		x.offline(e)
		return nil
	}
	if t.Before(s.ValidFrom) || e.ReceiveTime.Before(s.ValidFrom) {
		x.note("BEFORE_STATE_EPOCH")
		return nil
	}
	if x.p.window.Kind == Missing {
		if !x.p.renews(e) {
			x.note("INVALID_PRIMARY")
			return nil
		}
		t = e.ReceiveTime
	}
	if s.Revision == 0 {
		x.initialize()
	}
	switch e.Source {
	case Security:
		x.security(e)
		return nil
	case Aggregate:
		if !x.aggregate(e) {
			return nil
		}
	default:
	}
	values, err := x.p.project(f, e, t)
	if err != nil {
		return err
	}
	o := Observation{Time: t, Received: e.ReceiveTime, Cause: x.cause, Values: values}
	x.prefix(ctx, &o)
	if e.Source == Aggregate {
		x.applyHold(ctx, o, t)
		x.deadline(t)
		s.Watermark = t
		return nil
	}
	return x.enqueue(ctx, o)
}

// 窗口前只允许不会滤掉观测的纯映射；失败也必须作为无效观测进入连续性判定。
func (x *evaluation) prefix(ctx context.Context, o *Observation) {
	for id := x.p.def.EntryID; id != x.p.windowID; {
		n := x.p.nodes[id]
		x.decision.Nodes++
		outputs, ok := x.assign(ctx, id, o.Values, n.Map.Outputs)
		if !ok {
			o.Values["$invalid"] = Reading{Invalid: true, Reason: "MAPPING_FAILED"}
			return
		}
		x.p.addOutputs(o.Values, id, outputs)
		x.p.release(o.Values, id)
		if !x.bounded(o.Values) {
			return
		}
		id = n.Map.Next
	}
}

func (x *evaluation) emit(id string, at time.Time, o Observation, recovery bool) {
	if id == "" {
		return
	}
	x.entry = id
	x.emission = o
	x.emission.Time = at
	x.emission.Values = maps.Clone(o.Values)
	x.emission.Cause.MID = x.cause.MID
	x.emission.Cause.CausationMID = x.cause.MID
	x.decision.Recovery = recovery
	x.decision.Required = true
}

func (x *evaluation) stateless(frame Frame, in Stimulus) error {
	p := x.p
	if in.Envelope.Source == Aggregate {
		if !x.aggregate(in.Envelope) {
			return nil
		}
		x.decision.Changed = false
		x.decision.Next = Snapshot{}
	}
	if in.Kind != Observe {
		return ErrInvalid
	}
	at := p.eventTime(in.Envelope)
	if at.IsZero() {
		return ErrInvalid
	}
	if !p.calendars[""].open(at) {
		x.note("OUTSIDE_PERIOD")
		return nil
	}
	vals, err := p.project(frame, in.Envelope, at)
	if err != nil {
		return err
	}
	x.entry = p.def.EntryID
	x.emission = Observation{Time: at, Cause: x.cause, Values: vals}
	return nil
}
