package notifycheck

import "time"

func (r *row) checkProvider(a *attempt, l *ledger) {
	if r.Channel != aliSMS && r.Channel != tencentSMS && r.Channel != aliVoice {
		if len(a.Reports) > 0 || a.ProviderRef != 0 || a.OutID != 0 {
			r.add(fail, "unexpected_provider")
		}
		return
	}
	if a.ProviderRef == 0 || r.Channel == aliSMS && a.OutID == 0 {
		r.add(fail, "missing_provider_ref")
	}
	if len(a.Reports) == 0 {
		r.deadline(l, 0, a.SentMS, dayMS, "provider")
		return
	}
	if len(a.Reports) != 1 {
		r.add(fail, "conflicting_provider")
		return
	}
	p := &a.Reports[0]
	if !p.matches(a) {
		r.add(fail, "provider_binding")
		return
	}
	r.MatchedMS = p.MatchedMS
	r.deadline(l, p.MatchedMS, a.SentMS, dayMS, "provider")
	r.ProviderStatus = providerStatus(r.Channel, p, a)
	if r.ProviderStatus == "" {
		r.add(fail, "provider_proof")
	}
}

func (p *providerReport) matches(a *attempt) bool {
	return p.Attempt == a.Attempt && p.Account == a.Route.Account && p.Target == a.Route.Content.Target &&
		p.ProviderRef == a.ProviderRef && p.MatchedMS >= a.AcceptedMS
}

func providerStatus(channel string, p *providerReport, a *attempt) string {
	switch channel {
	case aliSMS:
		if aliSMSProof(p, a) {
			return "DELIVERED/SMS_REPORT"
		}
	case tencentSMS:
		if tencentProof(p, a) {
			return "DELIVERED/SMS_REPORT"
		}
	case aliVoice:
		if voiceProof(p, a) {
			return "DELIVERED/VOICE_PLAYED"
		}
	}
	return ""
}

// 厂商发送日按东八区计算，跨午夜前后五分钟允许相邻候选日，仍须匹配原流水。
func validDay(day string, sent int64) bool {
	if len(day) != 8 || !instant(sent) {
		return false
	}
	t := time.UnixMilli(sent).In(time.FixedZone("UTC+08", 8*3600))
	const layout = "20060102"
	return day == t.Format(layout) || day == t.Add(5*time.Minute).Format(layout) ||
		day == t.Add(-5*time.Minute).Format(layout)
}

func aliSMSProof(p *providerReport, a *attempt) bool {
	var proof struct {
		SendDay    string `json:"send_day"`
		OutID      alias  `json:"out_id"`
		Template   alias  `json:"template"`
		SendStatus uint8  `json:"send_status"`
		ErrCode    string `json:"err_code"`
	}
	return strict(p.Proof, &proof) && validDay(proof.SendDay, a.SentMS) &&
		proof.OutID == a.OutID && proof.Template == a.Route.Content.Template &&
		proof.SendStatus == 3 && proof.ErrCode == "DELIVERED"
}

func tencentProof(p *providerReport, a *attempt) bool {
	var proof struct {
		WindowFromMS int64  `json:"window_from_ms"`
		WindowToMS   int64  `json:"window_to_ms"`
		Offset       *uint8 `json:"offset"`
		Limit        uint16 `json:"limit"`
		Complete     bool   `json:"complete"`
		ReportStatus string `json:"report_status"`
	}
	return strict(p.Proof, &proof) && proof.WindowFromMS == a.SentMS/1000*1000-5*minuteMS &&
		proof.WindowToMS >= a.SentMS && proof.WindowToMS <= p.MatchedMS &&
		proof.Offset != nil && *proof.Offset == 0 && proof.Limit == 100 &&
		proof.Complete && proof.ReportStatus == "SUCCESS"
}

func voiceProof(p *providerReport, a *attempt) bool {
	var proof struct {
		QueryDay string `json:"query_day"`
		ProdID   string `json:"prod_id"`
		CallMS   int64  `json:"call_ms"`
		Duration uint32 `json:"duration"`
		State    uint32 `json:"state"`
	}
	return strict(p.Proof, &proof) && validDay(proof.QueryDay, a.SentMS) &&
		proof.ProdID == "11000000300006" && instant(proof.CallMS) && instant(a.SentMS) &&
		proof.CallMS >= a.SentMS-5*minuteMS && proof.CallMS <= a.SentMS+5*minuteMS &&
		proof.Duration > 0 && int64(proof.Duration)*1000 <= p.MatchedMS-a.SentMS && proof.State == 200000
}
