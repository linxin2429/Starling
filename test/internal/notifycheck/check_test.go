package notifycheck

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type fault struct {
	name, result, issue string
	change              func(*fixture)
}

func exercise(t *testing.T, faults []fault) {
	t.Helper()
	for _, tc := range faults {
		t.Run(tc.name, func(t *testing.T) {
			f := sample()
			tc.change(f)
			out := f.score()
			require.Equal(t, tc.result, out.Result, out.Issues)
			switch tc.result {
			case pass:
				require.Zero(t, out.ExitCode())
				require.Empty(t, out.Issues)
				return
			case fail:
				require.Equal(t, 1, out.ExitCode())
			case invalid:
				require.Equal(t, 4, out.ExitCode())
			case pending:
				require.Equal(t, 2, out.ExitCode())
			}
			require.Contains(t, out.Issues, tc.issue)
		})
	}
}

func TestApproval(t *testing.T) {
	exercise(t, []fault{
		{"absent round", pending, "no_approval", func(f *fixture) {
			f.p.Channels, f.l.Channels, f.l.Attempts, f.t = nil, nil, nil, nil
		}},
		{"unapproved", pending, "prerequisites", func(f *fixture) {
			f.l.Attempts, f.t = nil, nil
			f.p.Channels[0].Authorized = false
		}},
		{"missing credentials", pending, "prerequisites", func(f *fixture) {
			f.l.Attempts, f.t = f.l.Attempts[3:], f.t[3:]
			f.p.Channels[0].IsolatedCredentials = false
		}},
		{"one absent channel", pending, "no_approval", func(f *fixture) {
			f.p.Channels, f.l.Channels = f.p.Channels[1:], f.l.Channels[1:]
			f.l.Attempts, f.t = f.l.Attempts[3:], f.t[3:]
		}},
		{"one not attempted", pending, "no_attempt", func(f *fixture) {
			f.l.Attempts, f.t = f.l.Attempts[:24], f.t[:24]
		}},
		{"empty approval", invalid, "plan_metadata", func(f *fixture) { f.p.Run = 0 }},
		{"unknown commit", invalid, "plan_metadata", func(f *fixture) { f.p.Commit = "unknown" }},
		{"future seal", invalid, "plan_metadata", func(f *fixture) { f.p.SealedMS = math.MaxInt64 }},
		{"seal after schedule", invalid, "invalid_matrix", func(f *fixture) { f.p.SealedMS++ }},
		{"missing revision", invalid, "invalid_matrix", func(f *fixture) { f.p.Channels[0].Route.Revision = 0 }},
		{"zero budget missing", invalid, "invalid_matrix", func(f *fixture) { f.p.Channels[0].MaxCost = nil }},
		{"unknown channel", invalid, "invalid_matrix", func(f *fixture) { f.p.Channels[0].Channel = "OTHER" }},
		{"duplicated channel", invalid, "invalid_matrix", func(f *fixture) { f.p.Channels[1].Channel = inbox }},
		{"bot group reused", invalid, "invalid_matrix", func(f *fixture) {
			f.p.Channels[8].Route.Content.Target = f.p.Channels[7].Route.Content.Target
		}},
		{"bot observer reused", invalid, "invalid_matrix", func(f *fixture) {
			f.p.Channels[8].Observer = f.p.Channels[7].Observer
		}},
		{"replacement mark", invalid, "invalid_matrix", func(f *fixture) {
			f.p.Channels[0].Marks = append(f.p.Channels[0].Marks, mark{})
		}},
		{"duplicate mark", invalid, "invalid_matrix", func(f *fixture) {
			f.p.Channels[1].Marks[0].SHA256 = f.p.Channels[0].Marks[0].SHA256
		}},
		{"invalid digest", invalid, "invalid_matrix", func(f *fixture) {
			f.p.Channels[0].Marks[0].SHA256 = strings.Repeat("G", 64)
		}},
		{"wrong source", invalid, "invalid_matrix", func(f *fixture) { f.p.Channels[0].Marks[0].Source = "PROBE" }},
		{"no real alarm", invalid, "invalid_matrix", func(f *fixture) { f.p.Channels[0].Marks[1].Source = "RULE" }},
		{"no rule", invalid, "invalid_matrix", func(f *fixture) {
			f.p.Channels[0].Marks[0].Source, f.p.Channels[0].Marks[2].Source = "ALARM", "ALARM"
		}},
	})
}

func TestBindingAndCounts(t *testing.T) {
	exercise(t, []fault{
		{"no approval", fail, "unauthorized_send", func(f *fixture) { f.p.Channels[0].Authorized = false }},
		{"no terminal", fail, "unauthorized_send", func(f *fixture) { f.p.Channels[0].TerminalReady = false }},
		{"single person", fail, "unauthorized_send", func(f *fixture) { f.p.Channels[1].Approver = 3 }},
		{"silent retry", fail, "unauthorized_send", func(f *fixture) { f.p.Channels[4].NoMergeForwardRetry = false }},
		{"wrong provider account", fail, "send_binding", func(f *fixture) { f.l.Attempts[1].Route.Account++ }},
		{"wrong channel", fail, "send_binding", func(f *fixture) { f.l.Attempts[0].Channel = smtp }},
		{"changed route", fail, "send_binding", func(f *fixture) { f.l.Attempts[0].Route.Revision++ }},
		{"wrong trigger", fail, "send_binding", func(f *fixture) { f.l.Attempts[0].Source = "ALARM" }},
		{"mock path", fail, "not_single_production_send", func(f *fixture) { f.l.Attempts[0].ProductionPath = false }},
		{"batch", fail, "not_single_production_send", func(f *fixture) { f.l.Attempts[0].Recipients++ }},
		{"unscheduled", fail, "unplanned_send", func(f *fixture) { f.l.Attempts[0].SHA256 = "wrong" }},
		{"missing attempt", fail, "missing_send", func(f *fixture) {
			f.l.Attempts, f.t = f.l.Attempts[1:], f.t[1:]
		}},
		{"unsent receipt", fail, "receipt_without_send", func(f *fixture) { f.l.Attempts = f.l.Attempts[1:] }},
		{"repeated send", fail, "multiple_sends", func(f *fixture) {
			f.l.Attempts = append(f.l.Attempts, f.l.Attempts[0])
		}},
		{"query without original", fail, "unexpected_provider", func(f *fixture) { f.l.Attempts[0].ProviderRef = 333 }},
		{"SMS vendors shared request", fail, "dispatch_identity", func(f *fixture) {
			f.l.Attempts[tencentAt].Request = f.l.Attempts[aliSMSAt].Request
		}},
		{"missing intent", fail, "dispatch_identity", func(f *fixture) { f.l.Attempts[0].Intent = 0 }},
		{"two channels interleaved", fail, "interleaved_channels", func(f *fixture) {
			f.l.Attempts[0].SentMS = f.l.Attempts[webhookAt].SentMS
		}},
		{"webhook commit reused", fail, "reused_webhook_commit", func(f *fixture) {
			f.l.Attempts[webhookAt].Webhook = f.l.Attempts[webhookAt+1].Webhook
		}},
		{"independent proof missing", fail, "receipt_binding", func(f *fixture) { f.t[0].Independent = false }},
		{"wrong terminal", fail, "receipt_binding", func(f *fixture) { f.t[tencentAt].Content.Target++ }},
		{"wrong template", fail, "receipt_binding", func(f *fixture) { f.t[voiceAt].Content.Template++ }},
		{"wrong revision", fail, "receipt_binding", func(f *fixture) { f.t[smtpAt].Content.Revision++ }},
		{"different round", fail, "receipt_binding", func(f *fixture) { f.t[0].Run++ }},
		{"wrong observer", fail, "receipt_binding", func(f *fixture) { f.t[dingAt].Observer++ }},
		{"wrong language", fail, "receipt_binding", func(f *fixture) { f.t[feishuAt].Content.Language++ }},
		{"unplanned terminal", fail, "unplanned_receipt", func(f *fixture) { f.t[weComAt].SHA256 = "wrong" }},
	})
}

func TestClosure(t *testing.T) {
	exercise(t, []fault{
		{"unknown closure", invalid, "unexpected_closure", func(f *fixture) { f.l.Channels[0].Channel = smtp }},
		{"gaps", invalid, "monitoring", func(f *fixture) { f.l.Continuous = false }},
		{"reviewer missing", invalid, "monitoring", func(f *fixture) { f.l.Reviewer = 0 }},
		{"unbounded clock", invalid, "monitoring", func(f *fixture) { f.l.ClockErrorMS = nil }},
		{"too much skew", invalid, "monitoring", func(f *fixture) { *f.l.ClockErrorMS = 11 }},
		{"future monitoring", invalid, "monitoring", func(f *fixture) { f.l.ThroughMS = f.now.UnixMilli() + 1 }},
		{"no revocation", pending, "revocation_pending", func(f *fixture) { f.l.Channels[0].CredentialsRevoked = false }},
		{"no cost", invalid, "missing_billing", func(f *fixture) { f.l.Channels[0].Cost = nil }},
		{"unexpected charge", fail, "billing", func(f *fixture) { f.l.Channels[0].BillingMatched = false }},
		{"free route", pass, "", func(f *fixture) {
			f.p.Channels[0].MaxCost = new(uint32)
			f.l.Channels[0].Cost = new(uint32)
		}},
		{"reached cost cap", fail, "billing", func(f *fixture) { *f.l.Channels[0].Cost = 75 }},
		{"over budget", fail, "billing", func(f *fixture) { *f.l.Channels[0].Cost = 76 }},
		{"incident beats gaps", fail, "safety_stop", func(f *fixture) {
			f.l.Channels[0].SafetyCleared, f.l.Continuous = false, false
		}},
	})
}

func TestObservationAndDeadlines(t *testing.T) {
	exercise(t, []fault{
		{"observe another ms", pending, "observation_open", func(f *fixture) { f.l.ThroughMS-- }},
		{"uncertain observation", pending, "observation_open", func(f *fixture) { *f.l.ClockErrorMS = 10 }},
		{"allowed uncertainty", pass, "", func(f *fixture) {
			*f.l.ClockErrorMS = 10
			f.l.ThroughMS += 10
		}},
		{"terminal boundary", pass, "", func(f *fixture) {
			f.t[0].ObservedMS = f.l.Attempts[0].CommittedMS + 10*minuteMS
		}},
		{"clock ambiguity", invalid, "clock_boundary", func(f *fixture) {
			*f.l.ClockErrorMS = 2
			f.t[0].ObservedMS = f.l.Attempts[0].CommittedMS + 10*minuteMS - 1
		}},
		{"commit not acceptance", fail, "late_receipt", func(f *fixture) {
			f.t[0].ObservedMS = f.l.Attempts[0].CommittedMS + 10*minuteMS + 1
		}},
		{"receipt before send", fail, "receipt_before_send", func(f *fixture) {
			f.t[0].ObservedMS = f.l.Attempts[0].SentMS - 1
		}},
		{"out of span", invalid, "outside_observation", func(f *fixture) { f.t[0].ObservedMS = math.MaxInt64 }},
		{"incomplete monitoring", invalid, "attempt_timeline", func(f *fixture) { f.l.FromMS++ }},
		{"invalid start", fail, "send_window", func(f *fixture) { f.l.Attempts[0].CommittedMS = math.MinInt64 }},
		{"exclusive end", fail, "send_window", func(f *fixture) { f.l.Attempts[0].SentMS = f.p.Channels[0].EndMS }},
		{"receipt pending", pending, "awaiting_receipt", func(f *fixture) {
			f.l.ThroughMS, f.t = f.l.Attempts[26].CommittedMS+10*minuteMS-1, f.t[:26]
		}},
		{"receipt missing", fail, "missing_receipt", func(f *fixture) {
			f.l.ThroughMS, f.t = f.l.Attempts[26].CommittedMS+10*minuteMS, f.t[:26]
		}},
		{"provider boundary", pass, "", func(f *fixture) {
			a := &f.l.Attempts[voiceAt]
			a.Reports[0].MatchedMS = a.SentMS + dayMS
		}},
		{"provider late", fail, "late_provider", func(f *fixture) {
			a := &f.l.Attempts[voiceAt]
			a.Reports[0].MatchedMS = a.SentMS + dayMS + 1
		}},
		{"provider pending", pending, "awaiting_provider", func(f *fixture) {
			a := &f.l.Attempts[aliSMSAt]
			a.Reports, f.l.ThroughMS = nil, a.SentMS+dayMS-1
		}},
		{"provider missing", fail, "missing_provider", func(f *fixture) {
			a := &f.l.Attempts[aliSMSAt]
			a.Reports, f.l.ThroughMS = nil, a.SentMS+dayMS
		}},
	})
}

func TestDuplicateAfterTenMinutes(t *testing.T) {
	f := sample()
	r := f.t[smtpAt]
	r.ObservedMS = f.l.ThroughMS
	f.t = slices.Insert(f.t, smtpAt+1, r)
	report := f.score()
	require.Equal(t, fail, report.Result)
	require.Contains(t, report.Issues, "duplicate_receipt")
	require.Equal(t, 26, report.Matched)
	require.Equal(t, 1, report.Channels[2].Duplicates)
	require.Equal(t, 2, report.Rows[smtpAt].Receipts)
	require.Equal(t, 1, report.Rows[smtpAt].Duplicates)
}
