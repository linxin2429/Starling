package notifycheck

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// 全部别名、摘要、时间和查证事实都是测试数据，既不访问外部渠道，也不生成可复用的演练证据。
type fixture struct {
	p   plan
	l   ledger
	t   []terminal
	now time.Time
}

const (
	inboxAt = iota * 3
	webhookAt
	smtpAt
	aliSMSAt
	tencentAt
	voiceAt
	dingAt
	feishuAt
	weComAt
)

func sample() *fixture {
	base := time.Date(2026, 12, 15, 1, 0, 0, 0, time.UTC)
	f := &fixture{
		p: plan{
			Version: 1, Run: 5, Commit: strings.Repeat("a", 40),
			ConfigSHA256: strings.Repeat("f", 64), SealedMS: base.UnixMilli() - 1,
		},
		l:   ledger{Version: 1, Run: 5, Reviewer: 17, FromMS: base.UnixMilli(), ClockErrorMS: new(uint8), Continuous: true},
		now: base.Add(48 * time.Hour),
	}
	account, observer, limit, cost := alias(10), alias(20), uint32(75), uint32(3)
	id := alias(1)
	for i, ch := range matrix() {
		start := base.UnixMilli() + int64(i)*10*minuteMS
		a := approval{
			Channel: ch, Observer: observer, Approver: 2, Editor: 3, StartMS: start, EndMS: start + 10*minuteMS,
			MaxCost: &limit, MaxSends: 3, Authorized: true, Consent: true, Ownership: true,
			TemplateSigned: true, SourceAllowed: true, TerminalReady: true, IsolatedCredentials: true,
			ControlledMembers: true, SingleTarget: true, NoMergeForwardRetry: true, RandomMarkers: true,
			Route: route{
				Account: account, Region: 2, Revision: 9,
				Content: content{Target: account, Template: 4, Revision: 7, Language: 1},
			},
		}
		for j, source := range []string{"RULE", "ALARM", "RULE"} {
			m := mark{SHA256: fmt.Sprintf("%064x", id), Source: source, PlannedMS: start + int64(j)*minuteMS}
			a.Marks = append(a.Marks, m)
			f.appendCase(&a, m, id)
			id++
		}
		f.p.Channels = append(f.p.Channels, a)
		f.l.Channels = append(f.l.Channels, closure{
			Channel: ch, Cost: &cost, BillingMatched: true, CredentialsRevoked: true, SafetyCleared: true,
		})
		account++
		observer++
	}
	f.l.ThroughMS = f.l.Attempts[26].SentMS + dayMS
	return f
}

func (f *fixture) appendCase(a *approval, m mark, id alias) {
	d := attempt{
		Channel: a.Channel, SHA256: m.SHA256, Source: m.Source, Route: a.Route,
		Intent: id, Request: id, Dispatch: id, Attempt: id, ProductionPath: true, Recipients: 1,
		CommittedMS: m.PlannedMS, SentMS: m.PlannedMS + 1000, AcceptedMS: m.PlannedMS + 2000,
	}
	t := terminal{
		Run: f.p.Run, Channel: d.Channel, SHA256: m.SHA256, Content: d.Route.Content,
		Observer: a.Observer, ObservedMS: m.PlannedMS + 4000, Independent: true,
	}
	switch d.Channel {
	case inbox:
		d.Evidence = "DELIVERED/INBOX_COMMIT"
		t.Proof = proof(`{"dispatch":%d,"committed_rows":1,"owner_get":true,"unread_before":true,`+
			`"read_after":true,"mark_idempotent":true,"other_hidden":true}`, id)
	case webhook:
		t.ObservedMS = d.AcceptedMS - 30
		d.Evidence = "DELIVERED/WEBHOOK_COMMITTED"
		d.Webhook = &commit{
			RequestSHA256: fmt.Sprintf("%064x", 100+id), Receipt: id, CommittedMS: t.ObservedMS, SignatureVerified: true,
		}
		t.Proof = proof(`{"message_id":%d,"request_sha256":"%s","receipt":%d,"committed_ms":%d,`+
			`"persisted":true,"independent_response_key":true}`, id, d.Webhook.RequestSHA256, id, t.ObservedMS)
	case smtp:
		d.Evidence = "ACCEPTED/RELAY_ACCEPTED"
		t.Proof = proof(`{"message_id":%d,"mailbox_read":true,"spam_checked":true}`, id)
	case aliSMS, tencentSMS, aliVoice:
		addReport(&d, &t)
	default:
		d.Evidence = "ACCEPTED/BOT_ACCEPTED"
		t.Proof = proof(`{"sender":%d,"read_only":true,"full_marker":true,"no_extra_mentions":true}`, a.Route.Account)
	}
	f.l.Attempts = append(f.l.Attempts, d)
	f.t = append(f.t, t)
}

func proof(format string, args ...any) jsontext.Value {
	return jsontext.Value(fmt.Sprintf(format, args...))
}

func addReport(d *attempt, t *terminal) {
	d.ProviderRef = d.Attempt
	p := providerReport{
		Attempt: d.Attempt, ProviderRef: d.ProviderRef,
		Account: d.Route.Account, Target: d.Route.Content.Target, MatchedMS: d.SentMS + 6*minuteMS,
	}
	d.Evidence = "ACCEPTED/SMS_ACCEPTED"
	t.Proof = proof(`{"terminal_read":true}`)
	switch d.Channel {
	case aliSMS:
		d.OutID = d.Attempt
		p.Proof = proof(`{"send_day":"20261215","out_id":%d,"template":4,"send_status":3,"err_code":"DELIVERED"}`,
			d.OutID)
	case tencentSMS:
		p.Proof = proof(`{"window_from_ms":%d,"window_to_ms":%d,"offset":0,"limit":100,`+
			`"complete":true,"report_status":"SUCCESS"}`, d.SentMS-5*minuteMS, p.MatchedMS)
	case aliVoice:
		d.Evidence = "ACCEPTED/VOICE_ACCEPTED"
		t.Proof = proof(`{"answered":true,"full_recitation":true}`)
		p.Proof = proof(`{"query_day":"20261215","prod_id":"11000000300006","call_ms":%d,"duration":12,"state":200000}`,
			d.SentMS+3000)
	}
	d.Reports = []providerReport{p}
}

func (f *fixture) score() Report {
	report := newReport()
	evaluate(&report, &f.p, &f.l, f.t, f.now.UnixMilli())
	return report
}

func encoded(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

func (f *fixture) inputs(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o700))
	p := encoded(t, f.p)
	f.l.PlanSHA256 = digest(p)
	var rows bytes.Buffer
	for i := range f.t {
		rows.Write(encoded(t, &f.t[i]))
		rows.WriteByte('\n')
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-plan.json"), p, 0o400))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-ledger.json"), encoded(t, f.l), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-terminal.jsonl"), rows.Bytes(), 0o600))
	return dir, f.l.PlanSHA256
}
