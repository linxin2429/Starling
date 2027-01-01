package ruleengine

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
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
	crossed := !in.GapEnd.IsZero() && !later(s.ValidFrom, s.ResumedAt).After(in.GapEnd)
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
		if crossed {
			x.restart(in.GapEnd)
		}
		if err := x.observe(ctx, f, in.Envelope); err != nil {
			return err
		}
	case Wake:
		if !s.next().Add(lateness(x.p.window)).Equal(in.FireTime) {
			return ErrInvalid
		}
		if crossed {
			// 原截止依据的证据不完整，本次不结算，由新代次的等待继续。
			x.restart(in.GapEnd)
			return nil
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

// initialize 为还没有状态的对象建立计时起点。跨越缺口时已经建立状态并重新计时，不再按首报宽限覆盖。
func (x *evaluation) initialize() {
	s := &x.decision.Next
	if x.decision.Changed {
		return
	}
	w := x.p.window
	if w.Kind == Missing && !s.Active {
		s.Start = s.ValidFrom
		s.Deadline = ceilMilli(s.ValidFrom.Add(w.FirstGrace))
		s.FirstCause = x.cause
		s.EndPeriod = x.p.calendars[""].end(s.Start, s.Deadline)
	}
	x.decision.Changed = true
}

// restart 在来源缺口之后重新计时。丢弃界限之前的计时、命中、基线和排队中不晚于界限的观测，已触发的状态只由新证据改变。
// 离线窗口的起点是断开时刻，宿主只在核实离线已经结束时传入界限，此时只取消等待。
func (x *evaluation) restart(gap time.Time) {
	s, w := &x.decision.Next, x.p.window
	if s.Revision == 0 {
		x.initialize()
	}
	due, evidence := s.Deadline, s.Evidence
	s.resetPending()
	s.Hits, s.HitHops, s.Previous, s.UncertainUntil = nil, nil, Value{}, time.Time{}
	s.Queue = slices.DeleteFunc(s.Queue, func(o Observation) bool { return !o.Time.After(gap) })
	x.decision.Changed = true
	x.note(ReasonSourceGap)
	if w.Kind == Offline {
		return
	}
	s.ResumedAt = gap.Add(time.Microsecond)
	from := later(ceilMilli(s.ResumedAt), s.Watermark)
	switch {
	case w.Kind == Missing && !s.Active:
		// 设备可能一直沉默，不能等下一条上报才开始计时。界限之后的整个宽度都没有丢失，到期时不会误报。
		s.Start, s.Deadline = from, later(due, from.Add(w.Width))
		s.FirstCause, s.Evidence = x.cause, evidence
		s.EndPeriod = x.p.calendars[""].end(s.Start, s.Deadline)
	case w.Kind == CountIn && s.Active:
		// 满一个宽度之前，丢失的命中可能仍在窗口内，不能判断已经恢复。
		s.Start, s.UncertainUntil, s.Evidence = from, from.Add(w.Width), evidence
	default:
	}
}

func ceilMilli(t time.Time) time.Time {
	return t.Add(time.Millisecond - time.Nanosecond).Truncate(time.Millisecond).UTC()
}

// admit 返回观测计时所用的时刻，不参与时返回假。采样与接收都不能早于绑定的生效时刻。跨越缺口之后，界限之后收到的上报都没有
// 丢失，按接收时刻计时的缺报只看接收时刻。其余算子按采样时刻计时，采样不晚于界限的那一段可能还有丢失的上报，不能参与。
func (x *evaluation) admit(e Envelope, t time.Time) (time.Time, bool) {
	s := &x.decision.Next
	missing := x.p.window.Kind == Missing
	if t.Before(s.ValidFrom) || e.ReceiveTime.Before(later(s.ValidFrom, s.ResumedAt)) ||
		!missing && t.Before(s.ResumedAt) {
		x.note("BEFORE_STATE_EPOCH")
		return t, false
	}
	if !missing {
		return t, true
	}
	if !x.p.renews(e) {
		x.note("INVALID_PRIMARY")
		return t, false
	}
	return e.ReceiveTime, true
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
	t, ok := x.admit(e, t)
	if !ok {
		return nil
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
