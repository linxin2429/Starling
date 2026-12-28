package notifycheck

func (r *row) checkTerminal(a *attempt, plan *approval, l *ledger, t *terminal) {
	r.ObservedMS = t.ObservedMS
	r.Observed, r.ObservedBy = &t.Content, t.Observer
	if t.Run != r.Run || t.Channel != r.Channel || t.Content != plan.Route.Content ||
		t.Observer != r.Observer || !t.Independent {
		r.add(fail, "receipt_binding")
	}
	if t.ObservedMS < a.SentMS {
		r.add(fail, "receipt_before_send")
	}
	r.deadline(l, t.ObservedMS, a.CommittedMS, 10*minuteMS, "receipt")
	if !terminalProof(r.Channel, a, t) {
		r.add(fail, "terminal_proof")
	} else if r.Channel == inbox || r.Channel == webhook {
		r.MatchedMS = a.AcceptedMS
	}
}

func terminalProof(channel string, a *attempt, t *terminal) bool {
	switch channel {
	case inbox:
		return inboxProof(a, t)
	case webhook:
		return webhookProof(a, t)
	case smtp:
		var p struct {
			MessageID   alias `json:"message_id"`
			MailboxRead bool  `json:"mailbox_read"`
			SpamChecked bool  `json:"spam_checked"`
		}
		return strict(t.Proof, &p) && p.MessageID == a.Dispatch && p.MailboxRead && p.SpamChecked
	case aliSMS, tencentSMS:
		var p struct {
			TerminalRead bool `json:"terminal_read"`
		}
		return strict(t.Proof, &p) && p.TerminalRead
	case aliVoice:
		var p struct {
			Answered       bool `json:"answered"`
			FullRecitation bool `json:"full_recitation"`
		}
		return strict(t.Proof, &p) && p.Answered && p.FullRecitation
	default:
		return botProof(channel, a, t)
	}
}

func inboxProof(a *attempt, t *terminal) bool {
	var p struct {
		Dispatch       alias  `json:"dispatch"`
		CommittedRows  uint16 `json:"committed_rows"`
		OwnerGET       bool   `json:"owner_get"`
		UnreadBefore   bool   `json:"unread_before"`
		ReadAfter      bool   `json:"read_after"`
		MarkIdempotent bool   `json:"mark_idempotent"`
		OtherHidden    bool   `json:"other_hidden"`
	}
	return strict(t.Proof, &p) && p.Dispatch == a.Dispatch && p.CommittedRows == 1 &&
		p.OwnerGET && p.UnreadBefore && p.ReadAfter && p.MarkIdempotent && p.OtherHidden
}

func webhookProof(a *attempt, t *terminal) bool {
	var p struct {
		MessageID              alias  `json:"message_id"`
		RequestSHA256          string `json:"request_sha256"`
		Receipt                alias  `json:"receipt"`
		CommittedMS            int64  `json:"committed_ms"`
		Persisted              bool   `json:"persisted"`
		IndependentResponseKey bool   `json:"independent_response_key"`
	}
	c := a.Webhook
	return c != nil && strict(t.Proof, &p) && p.MessageID == a.Dispatch && p.Persisted &&
		validHex(p.RequestSHA256, 64) && c.RequestSHA256 == p.RequestSHA256 &&
		p.Receipt != 0 && c.Receipt == p.Receipt && p.CommittedMS == c.CommittedMS &&
		c.CommittedMS == t.ObservedMS && c.CommittedMS <= a.AcceptedMS &&
		c.SignatureVerified && p.IndependentResponseKey
}

func botProof(channel string, a *attempt, t *terminal) bool {
	var p struct {
		Sender          alias `json:"sender"`
		ReadOnly        bool  `json:"read_only"`
		FullMarker      bool  `json:"full_marker"`
		NoExtraMentions bool  `json:"no_extra_mentions"`
	}
	return bot(channel) && strict(t.Proof, &p) && p.Sender == a.Route.Account && p.ReadOnly &&
		p.FullMarker && (channel != weCom || p.NoExtraMentions)
}
