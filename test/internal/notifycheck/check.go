package notifycheck

import "slices"

const (
	minuteMS = 60_000
	dayMS    = 24 * 60 * minuteMS
)

func instant(ms int64) bool {
	return ms > 0 && ms <= 253402300799999 // UTC 年份不超过 9999，后续截止时间运算不会溢出。
}

func (a *approval) ready() bool {
	return a.Authorized && a.Consent && a.Ownership && a.TemplateSigned && a.SourceAllowed &&
		a.TerminalReady && a.IsolatedCredentials && a.ControlledMembers && a.SingleTarget &&
		a.NoMergeForwardRetry && a.RandomMarkers && a.Approver != 0 && a.Editor != 0 && a.Approver != a.Editor
}

func (a *approval) valid(sealed int64) bool {
	c := a.Route.Content
	return a.Route.Account > 0 && a.Route.Region > 0 && a.Route.Revision > 0 &&
		c.Target > 0 && c.Template > 0 && c.Revision > 0 && c.Language > 0 && a.Observer > 0 &&
		a.StartMS > sealed && a.EndMS > a.StartMS && instant(a.EndMS) &&
		a.MaxCost != nil && a.MaxSends >= 3
}

type index struct {
	plans    map[string]*approval
	closures map[string]*closure
	markers  map[string]bool
	attempts map[string][]*attempt
	receipts map[string][]*terminal
}

func evaluate(out *Report, p *plan, l *ledger, observations []terminal, now int64) {
	for i := range l.Channels {
		if !l.Channels[i].SafetyCleared {
			out.add(fail, "safety_stop")
		}
	}
	if !validPlan(p, now) {
		out.add(invalid, "plan_metadata")
		return
	}
	out.Run, out.Commit, out.ConfigSHA256 = p.Run, p.Commit, p.ConfigSHA256
	out.SealedMS, out.ClockErrorMS = p.SealedMS, l.ClockErrorMS
	out.Reviewer, out.FromMS, out.ThroughMS = l.Reviewer, l.FromMS, l.ThroughMS
	idx := index{
		plans: make(map[string]*approval), closures: make(map[string]*closure),
		markers: make(map[string]bool), attempts: make(map[string][]*attempt), receipts: make(map[string][]*terminal),
	}
	if !idx.plan(p) {
		out.add(invalid, "invalid_matrix")
		return
	}
	idx.actual(out, l, observations)
	if len(l.Attempts) > 0 {
		checkMonitoring(out, l, now)
		checkIdentity(out, l.Attempts)
	}
	for _, ch := range matrix() {
		s := idx.scoreChannel(out, ch, l)
		out.Channels = append(out.Channels, s)
		out.include(s.decision)
		out.Matched += s.Matched
	}
	if out.Matched != out.Expected {
		out.add(pending, "incomplete_matrix")
	}
}

func validPlan(p *plan, now int64) bool {
	return p.Run > 0 && instant(p.SealedMS) && p.SealedMS <= now &&
		(validHex(p.Commit, 40) || validHex(p.Commit, 64)) && validHex(p.ConfigSHA256, 64)
}

func (idx index) plan(p *plan) bool {
	botTargets, observers := map[alias]bool{}, map[alias]bool{}
	channels := matrix()
	for i := range p.Channels {
		a := &p.Channels[i]
		if !slices.Contains(channels[:], a.Channel) || idx.plans[a.Channel] != nil || !a.valid(p.SealedMS) {
			return false
		}
		if bot(a.Channel) {
			if botTargets[a.Route.Content.Target] || observers[a.Observer] {
				return false
			}
			botTargets[a.Route.Content.Target], observers[a.Observer] = true, true
		}
		if !idx.addMarks(a) {
			return false
		}
		idx.plans[a.Channel] = a
	}
	return true
}

func (idx index) addMarks(a *approval) bool {
	if len(a.Marks) != 3 {
		return false
	}
	var rules, alarms int
	for _, m := range a.Marks {
		if m.PlannedMS < a.StartMS || m.PlannedMS >= a.EndMS || !validHex(m.SHA256, 64) || idx.markers[m.SHA256] {
			return false
		}
		switch m.Source {
		case "RULE":
			rules++
		case "ALARM":
			alarms++
		default:
			return false
		}
		idx.markers[m.SHA256] = true
	}
	return rules > 0 && alarms > 0
}

func (idx index) actual(out *Report, l *ledger, observations []terminal) {
	for i := range l.Channels {
		c := &l.Channels[i]
		if idx.plans[c.Channel] == nil || idx.closures[c.Channel] != nil {
			out.add(invalid, "unexpected_closure")
		}
		idx.closures[c.Channel] = c
	}
	for i := range l.Attempts {
		a := &l.Attempts[i]
		if !idx.markers[a.SHA256] {
			out.UnexpectedAttempts++
			out.add(fail, "unplanned_send")
		}
		idx.attempts[a.SHA256] = append(idx.attempts[a.SHA256], a)
		if instant(a.SentMS) {
			out.RequiredThroughMS = max(out.RequiredThroughMS, a.SentMS+dayMS)
		}
	}
	for i := range observations {
		r := &observations[i]
		if !idx.markers[r.SHA256] {
			out.UnexpectedReceipts++
			out.add(fail, "unplanned_receipt")
		}
		idx.receipts[r.SHA256] = append(idx.receipts[r.SHA256], r)
	}
}

func checkMonitoring(out *Report, l *ledger, now int64) {
	if !l.Continuous || !instant(l.FromMS) || l.ThroughMS < l.FromMS || l.ThroughMS > now ||
		l.ClockErrorMS == nil || *l.ClockErrorMS > 10 || l.Reviewer == 0 {
		out.add(invalid, "monitoring")
		return
	}
	if l.ThroughMS < out.RequiredThroughMS+int64(*l.ClockErrorMS) {
		out.add(pending, "observation_open")
	}
}

func (idx index) scoreChannel(out *Report, ch string, l *ledger) summary {
	s := summary{Channel: ch, Expected: 3, decision: decision{Result: pass}}
	a := idx.plans[ch]
	if a == nil {
		s.add(pending, "no_approval")
		return s
	}
	s.Route, s.Approver, s.Editor, s.Observer = a.Route, a.Approver, a.Editor, a.Observer
	s.StartMS, s.EndMS, s.MaxCost, s.MaxSends = a.StartMS, a.EndMS, a.MaxCost, a.MaxSends
	s.Planned = len(a.Marks)
	for _, m := range a.Marks {
		r := scoreMark(a, m, l, idx.attempts[m.SHA256], idx.receipts[m.SHA256])
		s.Attempts += r.Attempts
		s.Receipts += r.Receipts
		s.Duplicates += r.Duplicates
		s.include(r.decision)
		if r.Result == pass {
			s.Matched++
		}
		out.Rows = append(out.Rows, r)
	}
	if s.Attempts == 0 {
		s.add(pending, "no_attempt")
		return s
	}
	if s.Attempts < 3 && l.ThroughMS >= s.EndMS {
		s.add(fail, "missing_send")
	}
	if s.Attempts > int(s.MaxSends) {
		s.add(fail, "send_limit")
	}
	s.checkClosure(idx.closures[ch])
	return s
}

func (s *summary) checkClosure(c *closure) {
	if c == nil || c.Cost == nil {
		s.add(invalid, "missing_billing")
		return
	}
	s.Cost = c.Cost
	if !c.BillingMatched || (*c.Cost > 0 && *c.Cost >= *s.MaxCost) {
		s.add(fail, "billing")
	}
	if !c.SafetyCleared {
		s.add(fail, "safety_stop")
	}
	if !c.CredentialsRevoked {
		s.add(pending, "revocation_pending")
	}
}
