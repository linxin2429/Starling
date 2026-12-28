package ruleengine

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strings"
	"time"
)

func logical(t time.Time) time.Time { return t.UTC().Truncate(time.Millisecond) }

func compareObservation(a, b Observation) int {
	return cmp.Or(logical(a.Time).Compare(logical(b.Time)), a.Received.Compare(b.Received),
		strings.Compare(a.Cause.MID, b.Cause.MID))
}

func (s *Snapshot) business() time.Time {
	return earlier(earlier(s.Deadline, s.EndPeriod), s.UncertainUntil)
}

func (s *Snapshot) next() time.Time {
	next := s.business()
	if len(s.Queue) > 0 {
		next = earlier(next, logical(s.Queue[0].Time))
	}
	return next
}

func (x *evaluation) reconcileTimer(consumed bool) error {
	s := &x.decision.Next
	fire := s.next()
	if !fire.IsZero() {
		fire = fire.Add(lateness(x.p.window))
	}
	if !consumed && s.FireTime.Equal(fire) {
		return nil
	}
	if fire.IsZero() {
		if !consumed && !s.FireTime.IsZero() {
			x.decision.Timer = &TimerIntent{Generation: s.Generation, Cancel: true}
		}
	} else {
		if s.Generation == math.MaxInt64 {
			return ErrInvalid
		}
		s.Generation++
		x.decision.Timer = &TimerIntent{Generation: s.Generation, FireTime: fire}
	}
	s.FireTime = fire
	return nil
}

func (x *evaluation) enqueue(ctx context.Context, o Observation) error {
	s := &x.decision.Next
	t := logical(o.Time)
	if !t.After(s.Watermark) {
		x.note("LATE")
		return nil
	}
	for i := range s.Queue {
		if s.Queue[i].Cause.MID == o.Cause.MID {
			x.note("DUPLICATE")
			return nil
		}
	}
	earliest := s.next()
	direct := lateness(x.p.window) == 0 && !o.Time.After(o.Received) && (earliest.IsZero() || t.Before(earliest))
	if !direct && len(s.Queue) >= maxQueue {
		return ErrBudget
	}
	i, _ := slices.BinarySearchFunc(s.Queue, o, compareObservation)
	s.Queue = slices.Insert(s.Queue, i, o)
	x.decision.Changed = true
	if direct {
		return x.settle(ctx)
	}
	return nil
}

// 一次只结算队头或最早业务截止。每次从刚提交的前缀重新求业务截止 C，
// 即使 D<C 也不能让在 C+L 后才接收的点取消仍待定的业务截止。
func (x *evaluation) settle(ctx context.Context) error {
	s := &x.decision.Next
	due, c := s.next(), s.business()
	if due.IsZero() || x.p.window.Kind != Offline && !due.After(s.Watermark) {
		return ErrInvalid
	}
	batch := x.takeBatch(due, c)
	x.decision.Changed = true
	if len(batch) == 0 && !due.Equal(c) {
		return nil
	}
	if due.After(s.Watermark) {
		s.Watermark = due
	}
	if !x.inPeriod(due) {
		return nil
	}
	return x.dispatchBatch(ctx, batch, due)
}

func (x *evaluation) takeBatch(due, c time.Time) []Observation {
	s := &x.decision.Next
	var batch []Observation
	for len(s.Queue) > 0 && logical(s.Queue[0].Time).Equal(due) {
		o := s.Queue[0]
		s.Queue[0] = Observation{}
		s.Queue = s.Queue[1:]
		if !c.IsZero() && o.Received.After(c.Add(lateness(x.p.window))) {
			x.note("LATE")
			continue
		}
		batch = append(batch, o)
	}
	return batch
}

func (x *evaluation) inPeriod(due time.Time) bool {
	s := &x.decision.Next
	if s.EndPeriod.Equal(due) {
		s.EndPeriod = time.Time{}
		if !s.Active {
			s.resetPending()
			s.Hits, s.HitHops = nil, nil
			s.Previous = Value{}
			s.UncertainUntil = time.Time{}
		}
	}
	if !s.Active && !x.p.calendars[""].open(due) {
		if s.PossiblyActive && (x.p.window.Kind == Hold || x.p.window.Kind == Missing) {
			if !s.Recovering {
				s.resetPending()
			}
			return true
		}
		s.resetPending()
		s.Hits, s.HitHops, s.UncertainUntil = nil, nil, time.Time{}
		x.note("OUTSIDE_PERIOD")
		return false
	}
	return true
}

func (x *evaluation) dispatchBatch(ctx context.Context, batch []Observation, due time.Time) error {
	switch x.p.window.Kind {
	case CountIn:
		return x.rolling(ctx, batch, due)
	case Consecutive:
		x.consecutive(ctx, batch, due)
	case Missing:
		x.missing(batch, due)
	case Offline:
		x.offlineDue(due)
	default:
		if len(batch) > 0 {
			x.processOne(ctx, batch, due)
		}
		x.deadline(due)
	}
	return nil
}

func (s *Snapshot) resetPending() {
	s.Start, s.Last, s.Deadline, s.EndPeriod = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	s.Evidence = Observation{}
	s.FirstCause = Cause{}
	s.Count = 0
	s.Recovering = false
}

func (x *evaluation) processOne(ctx context.Context, batch []Observation, t time.Time) {
	o := batch[0]
	o.Sources = append(o.Sources, o.Cause.MID)
	for i := 1; i < len(batch); i++ {
		if !sameValues(o.Values, batch[i].Values) {
			x.note("CONFLICT")
			o.Values["$invalid"] = Reading{Reason: "CONFLICT"}
			break
		}
		o.Sources = append(o.Sources, batch[i].Cause.MID)
		o.Cause.Hop = max(o.Cause.Hop, batch[i].Cause.Hop)
	}
	switch x.p.window.Kind {
	case Hold:
		x.applyHold(ctx, o, t)
	case Quiet, LastInPeriod:
		x.debounce(ctx, o, t)
	case Change:
		x.change(o, t)
	default:
	}
}

func sameValues(a, b map[string]Reading) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		left := a[k]
		right, ok := b[k]
		if !ok || left.Value != right.Value || left.Unit != right.Unit || left.Invalid != right.Invalid ||
			left.Reason != right.Reason || left.ModelVersion != right.ModelVersion {
			return false
		}
	}
	return true
}

func (x *evaluation) condition(ctx context.Context, o Observation, name, src string) Truth {
	var v outcome
	if invalid, ok := o.Values["$invalid"]; ok {
		v = outcome{truth: Unknown, reason: invalid.Reason}
		if invalid.Invalid {
			v.truth = Invalid
		}
	} else {
		v = x.p.expressions[src].evaluate(ctx, scope{x.params, o.Values})
	}
	x.decision.record(x.p.windowID, name, v)
	return v.truth
}

func (x *evaluation) remember(o Observation) {
	s := &x.decision.Next
	s.Evidence = o
	s.Evidence.Values = x.p.retain(o.Values)
}

func (x *evaluation) applyHold(ctx context.Context, o Observation, t time.Time) {
	s, w := &x.decision.Next, x.p.window
	enter := x.condition(ctx, o, "enter", w.Enter)
	exit := x.condition(ctx, o, "exit", w.Exit)
	if enter == True && exit == True {
		x.note("OVERLAPPING_HYSTERESIS")
		s.resetPending()
		return
	}
	recovering := s.Active || s.PossiblyActive && exit == True
	hit, duration := enter, w.EnterFor
	if recovering {
		hit, duration = exit, w.ExitFor
	} else if !x.p.calendars[""].open(t) {
		hit = False
	}
	if hit != True {
		s.resetPending()
		if s.Active && enter == True && exit == False {
			x.repeat(o, t)
		}
		return
	}
	x.extendHold(o, t, duration, recovering)
}

func (x *evaluation) extendHold(o Observation, t time.Time, duration time.Duration, recovering bool) {
	s, w := &x.decision.Next, x.p.window
	if s.Recovering != recovering {
		s.resetPending()
	}
	if !s.Deadline.IsZero() && t.Sub(s.Last) > w.MaxGap {
		x.note("MAX_GAP")
		s.resetPending()
	}
	if s.Deadline.IsZero() {
		s.Start, s.Deadline, s.FirstCause = t, t.Add(duration), o.Cause
		s.Count = 0
		s.Recovering = recovering
		if !recovering {
			s.EndPeriod = x.p.calendars[""].end(t, s.Deadline)
		}
	}
	s.Last = t
	s.Count++
	s.FirstCause.Hop = max(s.FirstCause.Hop, o.Cause.Hop)
	x.remember(o)
}

func (x *evaluation) repeat(o Observation, t time.Time) {
	s, w := &x.decision.Next, x.p.window
	if w.RepeatAfter == 0 || s.LastSignal.IsZero() || !x.p.calendars[""].open(t) ||
		t.Sub(s.LastSignal) < w.RepeatAfter {
		return
	}
	s.LastSignal, s.Start, s.Last, s.Count = t, t, t, 1
	x.remember(o)
	x.emit(w.OnEnter, t, s.Evidence, false)
}

func (x *evaluation) deadline(t time.Time) {
	s, w := &x.decision.Next, x.p.window
	if s.Deadline.IsZero() || !s.Deadline.Equal(t) {
		return
	}
	s.Deadline, s.EndPeriod = time.Time{}, time.Time{}
	if w.Kind != Hold {
		x.emit(w.OnEnter, t, s.Evidence, false)
		s.resetPending()
		return
	}
	if t.Sub(s.Last) > w.MaxGap && w.MaxGap != 0 {
		x.note("MAX_GAP")
		s.resetPending()
		return
	}
	s.Evidence.Cause = s.FirstCause
	recovering := s.Active || s.Recovering
	if recovering {
		x.emit(w.OnExit, t, s.Evidence, true)
	} else {
		x.emit(w.OnEnter, t, s.Evidence, false)
	}
	s.Active, s.PossiblyActive, s.Recovering, s.LastSignal = !recovering, false, false, t
}
