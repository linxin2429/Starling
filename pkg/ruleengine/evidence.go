package ruleengine

import "time"

func (x *evaluation) aggregate(e Envelope) bool {
	s := &x.decision.Next
	a := x.p.def.Trigger.Aggregate
	if e.Correction || !e.WindowEnd.After(s.WindowEnd) {
		x.note("RECOMPUTE_ONLY")
		return false
	}
	if !e.WindowEnd.Equal(e.WindowStart.Add(a.Width)) || e.WindowEnd.Nanosecond() != 0 ||
		e.WindowEnd.After(e.ReceiveTime) || e.Quality != "OK" || e.SampleCount < a.MinSamples {
		x.note("INCOMPLETE_AGGREGATE")
		return false
	}
	if !s.Active && !s.PossiblyActive && !x.p.calendars[""].open(e.WindowEnd) {
		x.note("OUTSIDE_PERIOD")
		return false
	}
	s.WindowEnd = e.WindowEnd
	x.decision.Changed = true
	return true
}

func (x *evaluation) security(e Envelope) {
	s := &x.decision.Next
	if !e.WindowEnd.After(s.WindowEnd) {
		x.note("STALE_BUCKET")
		return
	}
	x.decision.Changed = true
	if !e.WindowStart.Equal(s.WindowEnd) || s.LastSignal.Equal(s.Last) {
		s.resetPending()
	}
	s.WindowEnd = e.WindowEnd
	s.Watermark = logical(e.WindowEnd)
	hit, need, recovering := s.securityMatch(e)
	if s.Recovering != recovering {
		s.resetPending()
	}
	if hit == Unknown {
		x.note("INCOMPLETE_BUCKET")
	}
	if hit != True || !recovering && !x.p.calendars[""].open(e.WindowEnd) {
		s.resetPending()
		return
	}
	if s.Count == 0 {
		s.Recovering = recovering
		s.Start, s.FirstCause = e.WindowStart, e.cause()
	}
	s.Last = e.WindowEnd
	s.FirstCause.Hop = max(s.FirstCause.Hop, e.Hop)
	s.Count++
	if s.Count < need {
		return
	}
	s.Evidence = Observation{Time: s.Last, Received: e.ReceiveTime, Cause: s.FirstCause}
	if recovering {
		x.emit(x.p.window.OnExit, s.Last, s.Evidence, true)
	} else {
		x.emit(x.p.window.OnEnter, s.Last, s.Evidence, false)
	}
	s.Active, s.PossiblyActive, s.Recovering, s.LastSignal = !recovering, false, false, s.Last
}

func (s *Snapshot) securityMatch(e Envelope) (Truth, int, bool) {
	if s.PossiblyActive {
		if hit, count := securityThreshold(e, true); hit == True {
			return hit, count, true
		}
	}
	hit, count := securityThreshold(e, s.Active)
	return hit, count, s.Active
}

func (e Envelope) completeBucket() bool {
	return e.Complete && !e.WindowStart.IsZero() && e.WindowEnd.After(e.WindowStart) &&
		!e.WindowEnd.After(e.ReceiveTime)
}

func securityThreshold(e Envelope, active bool) (Truth, int) {
	if !e.completeBucket() {
		return Unknown, 0
	}
	width := e.WindowEnd.Sub(e.WindowStart)
	var hit bool
	count := 1
	switch e.SecurityKind {
	case "CERT_EXPIRING":
		hit = e.certificateCondition(active)
	case "REGISTRATION_ANOMALY":
		if width != 5*time.Minute || e.Value < 0 {
			return Unknown, 0
		}
		if active {
			hit, count = e.Value == 0, 3
		} else {
			hit = e.Value >= 5
		}
	case "QUOTA_NEAR_LIMIT":
		return e.quotaThreshold(width, active)
	case "AUTH_FAILURE", "CONNECTION_FLAP":
		if width != time.Minute || e.Value < 0 {
			return Unknown, 0
		}
		threshold := int64(50)
		if e.SecurityKind == "CONNECTION_FLAP" {
			threshold = 20
		}
		if active {
			hit, count = e.Value < threshold/2, 3
		} else {
			hit, count = e.Value >= threshold, 2
		}
	default:
		return Unknown, 0
	}
	if hit {
		return True, count
	}
	return False, count
}

func (e Envelope) quotaThreshold(width time.Duration, active bool) (Truth, int) {
	if width != 5*time.Minute || e.Limit <= 0 || e.Value < 0 {
		return Unknown, 0
	}
	// 先商后余，阈值向上或向下取整，不会因接近 int64 上限溢出。
	if active {
		if e.Value <= e.Limit/5*4+e.Limit%5*4/5 {
			return True, 1
		}
	} else if e.Value >= e.Limit/10*9+(e.Limit%10*9+9)/10 {
		return True, 1
	}
	return False, 1
}

func (e Envelope) certificateCondition(active bool) bool {
	if active {
		return e.Resolved
	}
	return !e.Resolved && e.Value <= 30*86400
}
