package ruleengine

import (
	"slices"
	"time"
)

func lateness(w *Window) time.Duration {
	if w.Lateness == nil {
		return 5 * time.Second
	}
	return *w.Lateness
}

func (c *compiler) window(id string, w *Window) {
	t := c.p.def.Trigger
	if w.OnEnter == "" || !validDuration(lateness(w), 0, time.Minute) || t.Historical {
		c.report(id, "window", "INVALID_WINDOW")
	}
	if !validWindowSource(t, w) || c.p.cross {
		c.report(id, "window", "INVALID_WINDOW_SOURCE")
	}
	for i, name := range w.LastReads {
		if _, ok := c.reads[name]; !ok || i > 0 && name == w.LastReads[i-1] {
			c.report(id, "last_reads", "INVALID_PROJECTION")
		}
	}
	if !c.windowOperator(id, w) {
		c.report(id, "window", "INVALID_OPERATOR")
	}
}

func validWindowSource(t Trigger, w *Window) bool {
	switch w.Kind {
	case SecurityWindow:
		return t.Kind == Security
	case Offline:
		return t.Kind == Status
	case Missing:
		return t.Kind == Property && len(t.Fields) == 1 && t.Primary != ""
	default:

	}
	switch t.Kind {
	case Property:
		return t.Primary != "" && len(t.Fields) == 1
	case Event:
		return true
	case Aggregate:
		return w.Kind == Hold && w.EnterFor == 0 && w.ExitFor == 0
	default:
		return false
	}
}

func (c *compiler) windowOperator(id string, w *Window) bool {
	boolean := Field{Type: Bool}
	switch w.Kind {
	case Hold:
		c.expression(id, "window.enter", w.Enter, boolean)
		c.expression(id, "window.exit", w.Exit, boolean)
		return c.validHold(w)
	case Consecutive, CountIn, Quiet, LastInPeriod:
		c.expression(id, "window.when", w.When, boolean)
		if w.Cancel != "" {
			c.expression(id, "window.cancel", w.Cancel, boolean)
		}
		return validCounter(w)
	case Change:
		r, ok := c.reads[w.Alias]
		return ok && validChange(w, r)
	case Missing:
		return validDuration(w.Width, time.Second, maxWait) && validDuration(w.FirstGrace, time.Second, maxWait)
	case Offline:
		return validDuration(w.Width, time.Millisecond, maxWait)
	case SecurityWindow:
		return c.caps.Managed
	default:
		return false
	}
}

func (c *compiler) validHold(w *Window) bool {
	if !validDuration(w.EnterFor, 0, maxWait) || !validDuration(w.ExitFor, 0, maxWait) {
		return false
	}
	if (w.EnterFor > 0 || w.ExitFor > 0 || w.MaxGap != 0) && !validDuration(w.MaxGap, time.Millisecond, maxWait) {
		return false
	}
	return w.RepeatAfter == 0 || c.caps.Managed && validDuration(w.RepeatAfter, time.Minute, maxWait)
}

func validCounter(w *Window) bool {
	if w.Kind == Quiet || w.Kind == LastInPeriod {
		return validDuration(w.Width, time.Millisecond, maxWait)
	}
	if w.Count < 1 || w.Count > 256 || w.Cancel != "" {
		return false
	}
	if w.Kind == CountIn {
		return validDuration(w.Width, time.Millisecond, maxWait)
	}
	return validDuration(w.MaxGap, time.Millisecond, maxWait)
}

func validChange(w *Window, r Read) bool {
	if !validDuration(w.MaxGap, time.Millisecond, maxWait) || w.Epsilon < 0 || !finite(w.Epsilon) {
		return false
	}
	if w.Epsilon > 0 && r.Type != Double {
		return false
	}
	if w.Direction == "BOTH" || w.Direction == "" {
		return true
	}
	return (w.Direction == "UP" || w.Direction == "DOWN") &&
		slices.Contains([]Type{Int, Double, Date, Duration}, r.Type)
}
