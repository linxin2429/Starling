package ruleengine

import (
	"context"
	"math"
	"slices"
	"time"
)

func (x *evaluation) debounce(ctx context.Context, o Observation, t time.Time) {
	s, w := &x.decision.Next, x.p.window
	if w.Cancel != "" && x.condition(ctx, o, "cancel", w.Cancel) != False {
		s.resetPending()
		return
	}
	switch x.condition(ctx, o, "when", w.When) {
	case False:
		return
	case Unknown, Invalid:
		s.resetPending()
		return
	case True:
	}
	if s.Deadline.IsZero() {
		s.Start = t
		s.FirstCause = o.Cause
	}
	if w.Kind == Quiet || s.Deadline.IsZero() {
		s.Deadline = t.Add(w.Width)
		s.EndPeriod = x.p.calendars[""].end(t, s.Deadline)
	}
	s.Last = t
	s.Count++
	o.Cause.Hop = max(s.Evidence.Cause.Hop, o.Cause.Hop)
	x.remember(o)
}

func (x *evaluation) interrupted(t time.Time) bool {
	s := &x.decision.Next
	if s.Last.IsZero() {
		return true
	}
	return t.Sub(s.Last) > x.p.window.MaxGap || !x.p.calendars[""].end(s.Last, t).IsZero()
}

func (x *evaluation) consecutive(ctx context.Context, batch []Observation, t time.Time) {
	s, w := &x.decision.Next, x.p.window
	if len(batch) == 0 {
		return
	}
	if x.interrupted(t) {
		s.resetPending()
	}
	hop := s.FirstCause.Hop
	for i := range batch {
		if x.condition(ctx, batch[i], "when", w.When) != True {
			s.resetPending()
			return
		}
		hop = max(hop, batch[i].Cause.Hop)
	}
	if s.Count == 0 {
		s.Start, s.FirstCause = t, batch[0].Cause
	}
	s.FirstCause.Hop = hop
	s.Last = t
	if need := w.Count - s.Count; need > 0 && len(batch) >= need {
		o := batch[need-1]
		o.Cause.Hop = hop
		x.remember(o)
		x.emit(w.OnEnter, t, s.Evidence, false)
	}
	s.Count = min(w.Count, s.Count+len(batch))
}

func (x *evaluation) rolling(ctx context.Context, batch []Observation, t time.Time) error {
	s, w := &x.decision.Next, x.p.window
	cutoff := t.Add(-w.Width)
	for len(s.Hits) > 0 && !s.Hits[0].After(cutoff) {
		s.Hits = s.Hits[1:]
		s.HitHops = s.HitHops[1:]
	}
	if !s.UncertainUntil.After(t) {
		s.UncertainUntil = time.Time{}
	}
	for i := range batch {
		switch x.condition(ctx, batch[i], "when", w.When) {
		case True:
			if len(s.Hits) >= maxHits {
				return ErrBudget
			}
			s.Hits = append(s.Hits, t)
			s.HitHops = append(s.HitHops, batch[i].Cause.Hop)
			if len(s.Hits) == w.Count {
				o := batch[i]
				o.Cause.Hop = slices.Max(s.HitHops)
				x.remember(o)
			}
		case Unknown, Invalid:
			s.UncertainUntil = t.Add(w.Width)
		case False:
		}
	}
	s.Count = len(s.Hits)
	s.Deadline = time.Time{}
	if len(s.Hits) > 0 {
		s.Start, s.Last = s.Hits[0], s.Hits[len(s.Hits)-1]
		s.Deadline = s.Start.Add(w.Width)
	}
	x.resolveCount(t)
	return nil
}

func (x *evaluation) resolveCount(t time.Time) {
	s, w := &x.decision.Next, x.p.window
	if s.Count >= w.Count {
		if !s.Active && x.p.calendars[""].open(t) {
			x.emit(w.OnEnter, t, s.Evidence, false)
		}
		s.Active, s.PossiblyActive = true, false
		return
	}
	if s.UncertainUntil.After(t) {
		return
	}
	if s.Active && !x.p.managed {
		x.emit(w.OnExit, t, s.Evidence, true)
	}
	s.Active = false
	if s.Count > 0 {
		s.EndPeriod = x.p.calendars[""].end(t, s.Deadline)
	}
}

func (x *evaluation) change(o Observation, t time.Time) {
	s, w := &x.decision.Next, x.p.window
	v := o.Values["obs."+w.Alias]
	if _, blocked := o.Values["$invalid"]; blocked || v.Reason != "" || !v.Value.Valid() {
		s.Previous = Value{}
		s.Last = time.Time{}
		x.note("BASELINE_INVALID")
		return
	}
	if !s.Previous.Valid() || x.interrupted(t) {
		s.Previous, s.Last = v.Value, t
		return
	}
	s.Last = t
	if w.Epsilon > 0 && math.Abs(v.Value.Double-s.Previous.Double) < w.Epsilon {
		return
	}
	c := v.Value.compare(s.Previous)
	s.Previous = v.Value
	if c == 0 || w.Direction == "UP" && c < 0 || w.Direction == "DOWN" && c > 0 {
		return
	}
	x.remember(o)
	x.emit(w.OnEnter, t, s.Evidence, false)
}

func (x *evaluation) missing(batch []Observation, t time.Time) {
	s, w := &x.decision.Next, x.p.window
	if len(batch) == 0 {
		if !s.Deadline.Equal(t) {
			return
		}
		o := s.Evidence
		o.Cause = s.FirstCause
		s.Active, s.PossiblyActive, s.LastSignal = true, false, t
		s.Deadline, s.EndPeriod = time.Time{}, time.Time{}
		x.emit(w.OnEnter, t, o, false)
		return
	}
	x.remember(batch[len(batch)-1])
	if s.Active || s.PossiblyActive {
		s.Active, s.PossiblyActive = false, false
		x.emit(w.OnExit, t, s.Evidence, true)
	}
	if !x.p.calendars[""].open(t) {
		s.resetPending()
		return
	}
	s.Start, s.Last, s.FirstCause = t, t, s.Evidence.Cause
	s.Deadline = t.Add(w.Width)
	s.EndPeriod = x.p.calendars[""].end(t, s.Deadline)
}

func (x *evaluation) offline(e Envelope) {
	s, w := &x.decision.Next, x.p.window
	if e.Epoch < s.Epoch || e.Epoch == s.Epoch && statusRank(e.State) <= statusRank(s.Connectivity) {
		x.note("STALE_STATUS")
		return
	}
	x.decision.Changed = true
	s.Epoch, s.Connectivity = e.Epoch, e.State
	s.resetPending()
	if e.EventTime.Before(s.ValidFrom) {
		x.note("BEFORE_STATE_EPOCH")
		return
	}
	t := logical(e.EventTime)
	if !s.Watermark.IsZero() && t.Before(s.Watermark) {
		x.note("STATUS_CLOCK_SKEW")
	} else {
		s.Watermark = t
	}
	o := Observation{Time: e.EventTime, Received: e.ReceiveTime, Cause: e.cause()}
	if e.State == "ONLINE" && (s.Active || s.PossiblyActive) {
		s.Active, s.PossiblyActive = false, false
		x.emit(w.OnExit, t, o, true)
	}
	if e.State == "OFFLINE" && !s.Active && x.p.calendars[""].open(t) {
		s.Start, s.Last, s.FirstCause = t, t, e.cause()
		s.Deadline = t.Add(w.Width)
		s.EndPeriod = x.p.calendars[""].end(t, s.Deadline)
		s.Evidence = o
	}
}

func (x *evaluation) offlineDue(t time.Time) {
	s := &x.decision.Next
	if s.Connectivity == "OFFLINE" && !s.Active && s.Deadline.Equal(t) {
		s.Active, s.PossiblyActive, s.LastSignal = true, false, t
		s.Deadline, s.EndPeriod = time.Time{}, time.Time{}
		x.emit(x.p.window.OnEnter, t, s.Evidence, false)
	}
}
