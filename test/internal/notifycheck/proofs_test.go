package notifycheck

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestTerminalMatrix(t *testing.T) {
	cases := []struct {
		name             string
		at               int
		old, replacement string
	}{
		{"inbox physical key", inboxAt, `"dispatch":1`, `"dispatch":2`},
		{"inbox unique commit", inboxAt, `"committed_rows":1`, `"committed_rows":2`},
		{"push only", inboxAt, `"owner_get":true`, `"owner_get":false`},
		{"inbox unread", inboxAt, `"unread_before":true`, `"unread_before":false`},
		{"inbox read", inboxAt, `"read_after":true`, `"read_after":false`},
		{"inbox repeated mark", inboxAt, `"mark_idempotent":true`, `"mark_idempotent":false`},
		{"inbox leak", inboxAt, `"other_hidden":true`, `"other_hidden":false`},
		{"webhook wrong id", webhookAt, `"message_id":4`, `"message_id":3`},
		{"webhook other ack", webhookAt, `"receipt":4`, `"receipt":3`},
		{"webhook 2xx", webhookAt, `"persisted":true`, `"persisted":false`},
		{"webhook wrong key", webhookAt, `"independent_response_key":true`, `"independent_response_key":false`},
		{"mailbox id", smtpAt, `"message_id":7`, `"message_id":8`},
		{"relay 250", smtpAt, `"mailbox_read":true`, `"mailbox_read":false`},
		{"spam folder", smtpAt, `"spam_checked":true`, `"spam_checked":false`},
		{"ali provider only", aliSMSAt, `true`, `false`},
		{"tencent provider only", tencentAt, `true`, `false`},
		{"voice no person", voiceAt, `"answered":true`, `"answered":false`},
		{"voice no repeat", voiceAt, `"full_recitation":true`, `"full_recitation":false`},
		{"bot author", dingAt, `"sender":16`, `"sender":17`},
		{"bot writable", dingAt, `"read_only":true`, `"read_only":false`},
		{"bot incomplete marker", feishuAt, `"full_marker":true`, `"full_marker":false`},
		{"bot mention", weComAt, `"no_extra_mentions":true`, `"no_extra_mentions":false`},
		{"unexpected proof field", weComAt, `"sender":18`, `"sender":18,"unexpected":0`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := sample()
			p := &f.t[tc.at].Proof
			require.Contains(t, string(*p), tc.old)
			*p = bytes.Replace(*p, []byte(tc.old), []byte(tc.replacement), 1)
			out := f.score()
			require.Equal(t, fail, out.Result)
			require.Contains(t, out.Rows[tc.at].Issues, "terminal_proof")
		})
	}
}

func TestProviderMatrix(t *testing.T) {
	cases := []struct {
		name             string
		at               int
		old, replacement string
	}{
		{"wrong out id", aliSMSAt, `"out_id":10`, `"out_id":11`},
		{"other template", aliSMSAt, `"template":4`, `"template":3`},
		{"wrong day", aliSMSAt, "20261215", "20261216"},
		{"pending SMS", aliSMSAt, `"send_status":3`, `"send_status":1`},
		{"failed SMS", aliSMSAt, "DELIVERED", "FAIL"},
		{"unbounded query", tencentAt, `"window_from_ms":`, `"window_from_ms":1`},
		{"missing page", tencentAt, `"complete":true`, `"complete":false`},
		{"offset", tencentAt, `"offset":0`, `"offset":1`},
		{"limit", tencentAt, `"limit":100`, `"limit":10`},
		{"ambiguous SMS", tencentAt, "SUCCESS", "FAIL"},
		{"voice product", voiceAt, "11000000300006", "11000000300007"},
		{"wrong call", voiceAt, `"call_ms":`, `"call_ms":1`},
		{"duration", voiceAt, `"duration":12`, `"duration":0`},
		{"hang up", voiceAt, "200000", "200001"},
		{"unanswered", voiceAt, "200000", "200003"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := sample()
			p := &f.l.Attempts[tc.at].Reports[0].Proof
			require.Contains(t, string(*p), tc.old)
			*p = bytes.Replace(*p, []byte(tc.old), []byte(tc.replacement), 1)
			out := f.score()
			require.Equal(t, fail, out.Result)
			require.Contains(t, out.Rows[tc.at].Issues, "provider_proof")
		})
	}
}

func TestEvidenceLinks(t *testing.T) {
	exercise(t, []fault{
		{"wrong webhook hash", fail, "terminal_proof", func(f *fixture) {
			f.l.Attempts[webhookAt].Webhook.RequestSHA256 = f.p.ConfigSHA256
		}},
		{"wrong committed time", fail, "terminal_proof", func(f *fixture) {
			f.l.Attempts[webhookAt].Webhook.CommittedMS++
		}},
		{"bad signature", fail, "terminal_proof", func(f *fixture) {
			f.l.Attempts[webhookAt].Webhook.SignatureVerified = false
		}},
		{"ordinary response", fail, "webhook_binding", func(f *fixture) { f.l.Attempts[webhookAt].Webhook = nil }},
		{"upgraded email", fail, "service_evidence", func(f *fixture) {
			f.l.Attempts[smtpAt].Evidence = "DELIVERED"
		}},
		{"upgraded bot", fail, "service_evidence", func(f *fixture) {
			f.l.Attempts[dingAt].Evidence = "DELIVERED"
		}},
		{"reused provider ref", fail, "reused_provider_ref", func(f *fixture) {
			f.l.Attempts[aliSMSAt].ProviderRef = f.l.Attempts[aliSMSAt+1].ProviderRef
		}},
		{"reused out id", fail, "reused_out_id", func(f *fixture) {
			f.l.Attempts[aliSMSAt].OutID = f.l.Attempts[aliSMSAt+1].OutID
		}},
		{"missing ref", fail, "missing_provider_ref", func(f *fixture) {
			f.l.Attempts[tencentAt].ProviderRef = 0
		}},
		{"wrong account", fail, "provider_binding", func(f *fixture) {
			f.l.Attempts[aliSMSAt].Reports[0].Account++
		}},
		{"wrong attempt", fail, "provider_binding", func(f *fixture) {
			f.l.Attempts[voiceAt].Reports[0].Attempt++
		}},
		{"recent record", fail, "provider_binding", func(f *fixture) {
			f.l.Attempts[tencentAt].Reports[0].ProviderRef++
		}},
		{"wrong destination", fail, "provider_binding", func(f *fixture) {
			f.l.Attempts[voiceAt].Reports[0].Target++
		}},
		{"conflict", fail, "conflicting_provider", func(f *fixture) {
			a := &f.l.Attempts[aliSMSAt]
			a.Reports = append(a.Reports, providerReport{})
		}},
	})
}

func TestProviderMidnight(t *testing.T) {
	midnight := time.Date(2026, 12, 14, 16, 0, 0, 0, time.UTC).UnixMilli()
	require.True(t, validDay("20261214", midnight))
	require.True(t, validDay("20261215", midnight-1))
	require.False(t, validDay("20261214", midnight+5*minuteMS))
	require.False(t, validDay("20261215", midnight-5*minuteMS-1))
}
