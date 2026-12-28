package notifycheck

// 分别为每类键去重。跨渠道也不能复用同一意图、通知请求、物理发送或尝试。
func checkIdentity(out *Report, attempts []attempt) {
	keys := [...]map[alias]bool{{}, {}, {}, {}}
	flows := map[alias]bool{}
	tracking := map[alias]bool{}
	requests := map[string]bool{}
	acks := map[alias]bool{}
	for i := range attempts {
		a := &attempts[i]
		for k, id := range [...]alias{a.Intent, a.Request, a.Dispatch, a.Attempt} {
			if id == 0 || keys[k][id] {
				out.add(fail, "dispatch_identity")
			}
			keys[k][id] = true
		}
		if a.ProviderRef != 0 && flows[a.ProviderRef] {
			out.add(fail, "reused_provider_ref")
		}
		flows[a.ProviderRef] = true
		if a.OutID != 0 && tracking[a.OutID] {
			out.add(fail, "reused_out_id")
		}
		tracking[a.OutID] = true
		if c := a.Webhook; c != nil {
			if requests[c.RequestSHA256] || acks[c.Receipt] {
				out.add(fail, "reused_webhook_commit")
			}
			requests[c.RequestSHA256], acks[c.Receipt] = true, true
		}
	}
	checkSeparation(out, attempts)
}

func checkSeparation(out *Report, attempts []attempt) {
	type interval struct{ first, last int64 }
	windows := map[string]interval{}
	for i := range attempts {
		a := &attempts[i]
		span, ok := windows[a.Channel]
		if !ok {
			span.first = a.SentMS
		}
		windows[a.Channel] = interval{min(span.first, a.SentMS), max(span.last, a.SentMS)}
	}
	for ch, a := range windows {
		for other, b := range windows {
			if other != ch && a.first <= b.last && b.first <= a.last {
				out.add(fail, "interleaved_channels")
				return
			}
		}
	}
}

func scoreMark(plan *approval, m mark, l *ledger, attempts []*attempt, receipts []*terminal) row {
	r := row{
		decision: decision{Result: pass}, Run: l.Run, Channel: plan.Channel, SHA256: m.SHA256,
		Source: m.Source, PlannedMS: m.PlannedMS, Observer: plan.Observer, Reviewer: l.Reviewer,
		Target: plan.Route.Content.Target, Attempts: len(attempts), Receipts: len(receipts),
		Duplicates: max(0, len(receipts)-1),
	}
	if !plan.ready() {
		if len(attempts) > 0 {
			r.add(fail, "unauthorized_send")
		} else {
			r.add(pending, "prerequisites")
		}
	}
	if len(attempts) == 0 {
		r.add(pending, "no_attempt")
		if len(receipts) > 0 {
			r.add(fail, "receipt_without_send")
		}
		return r
	}
	if len(attempts) > 1 {
		r.add(fail, "multiple_sends")
	}
	a := attempts[0]
	r.SentRoute = &a.Route
	r.Intent, r.Request, r.Dispatch, r.Attempt = a.Intent, a.Request, a.Dispatch, a.Attempt
	r.ProviderRef, r.CommittedMS, r.SentMS, r.AcceptedMS = a.ProviderRef, a.CommittedMS, a.SentMS, a.AcceptedMS
	r.checkAttempt(plan, a, l)
	if r.Duplicates > 0 {
		r.add(fail, "duplicate_receipt")
	}
	if len(receipts) == 0 {
		r.deadline(l, 0, a.CommittedMS, 10*minuteMS, "receipt")
	} else {
		r.checkTerminal(a, plan, l, receipts[0])
	}
	r.checkProvider(a, l)
	return r
}

func (r *row) checkAttempt(plan *approval, a *attempt, l *ledger) {
	if a.Channel != plan.Channel || a.Route != plan.Route || a.Source != r.Source {
		r.add(fail, "send_binding")
	}
	if !a.ProductionPath || a.Recipients != 1 {
		r.add(fail, "not_single_production_send")
	}
	if a.CommittedMS < plan.StartMS || a.SentMS >= plan.EndMS || a.CommittedMS > a.SentMS {
		r.add(fail, "send_window")
	}
	if a.AcceptedMS < a.SentMS || a.AcceptedMS > l.ThroughMS || a.CommittedMS < l.FromMS {
		r.add(invalid, "attempt_timeline")
	}
	if a.Evidence != serviceEvidence(r.Channel) {
		r.add(fail, "service_evidence")
	} else {
		r.Evidence = a.Evidence
	}
	if (a.Webhook != nil) != (r.Channel == webhook) {
		r.add(fail, "webhook_binding")
	}
}

// 缺失证据仅在本轮封存的观察截止时刻尚未越过相应期限时可记为待核。
// 不能以当前核对机时间代替完整的终端或厂商观察区间。
func (r *row) deadline(l *ledger, actual, start, limit int64, kind string) {
	if !instant(start) || !instant(l.ThroughMS) {
		r.add(invalid, "time_range")
		return
	}
	var uncertainty int64
	if l.ClockErrorMS != nil {
		uncertainty = int64(*l.ClockErrorMS)
	}
	end := start + limit
	switch {
	case actual == 0 && l.ThroughMS-uncertainty >= end:
		r.add(fail, "missing_"+kind)
	case actual == 0:
		r.add(pending, "awaiting_"+kind)
	case actual < start || actual > l.ThroughMS:
		r.add(invalid, "outside_observation")
	case actual-uncertainty > end:
		r.add(fail, "late_"+kind)
	case actual+uncertainty > end:
		r.add(invalid, "clock_boundary")
	}
}

func serviceEvidence(channel string) string {
	switch channel {
	case inbox:
		return "DELIVERED/INBOX_COMMIT"
	case webhook:
		return "DELIVERED/WEBHOOK_COMMITTED"
	case smtp:
		return "ACCEPTED/RELAY_ACCEPTED"
	case aliSMS, tencentSMS:
		return "ACCEPTED/SMS_ACCEPTED"
	case aliVoice:
		return "ACCEPTED/VOICE_ACCEPTED"
	default:
		return "ACCEPTED/BOT_ACCEPTED"
	}
}

func bot(channel string) bool {
	return channel == dingTalk || channel == feishu || channel == weCom
}
