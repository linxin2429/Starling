package catalog

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func TestManagedSecurityWindowWidths(t *testing.T) {
	at := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		source, kind, scope string
		width               time.Duration
	}{
		{"device", "QUOTA_NEAR_LIMIT", "DEVICE_COUNT", 5 * time.Minute},
		{"device", "REGISTRATION_ANOMALY", "REGISTRATION", 5 * time.Minute},
		{"iam", "AUTH_FAILURE", "IAM", time.Minute},
		{"pki", "CERT_EXPIRING", "TENANT_CA", 24 * time.Hour},
	} {
		p := appliance()
		p.Template = AlarmTemplate{Kind: "PLATFORM"}
		platform := Platform{Source: tc.source, Kind: tc.kind, Scope: tc.scope}
		p.Draft.Managed.Platform = platform
		platform.SubjectID = p.TenantID
		s, err := p.sample(ManagedSample{Platform: platform, EventTime: at, Value: 90})
		require.NoError(t, err)
		require.Equal(t, tc.width, s.Envelope.WindowEnd.Sub(s.Envelope.WindowStart), tc.kind)
	}
}

func TestManagedQuotaRecovery(t *testing.T) {
	start := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	for _, tc := range testutil.SecurityOrigins() {
		if tc.Kind != "QUOTA_NEAR_LIMIT" {
			continue
		}
		t.Run(tc.Scope, func(t *testing.T) {
			c := New(new(auditStore), fridgeAccess(), clock.NewFake(start), "eval", nil)
			p := appliance()
			p.Template, p.Selector = AlarmTemplate{Kind: "PLATFORM"}, Selector{}
			source := Platform{Source: tc.Source, Kind: tc.Kind, Scope: tc.Scope}
			p.Draft.Managed.Platform = source
			source.SubjectID = p.TenantID
			sample := func(bucket int, value float64, limit int64) ManagedSample {
				at := start.Add(time.Duration(bucket) * 5 * time.Minute)
				return ManagedSample{
					ID: strconv.Itoa(bucket), Platform: source, Value: value, Limit: limit,
					EventTime: at, ReceiveTime: at,
				}
			}
			foreign := sample(1, 90, 100)
			foreign.Platform.SubjectID = "other"
			_, err := p.sample(foreign)
			require.ErrorIs(t, err, ErrDenied)
			legacy, err := p.sample(sample(1, 100, 0))
			require.NoError(t, err)
			require.Zero(t, legacy.Envelope.Limit)
			samples := []ManagedSample{
				sample(1, 100, 0), sample(2, 90, 100), sample(4, 80, 100), sample(5, 80, 100),
			}
			result, err := c.ManagedTest(t.Context(), p, samples, ruleengine.Simulation{Start: start, End: start.Add(25 * time.Minute)})
			require.NoError(t, err)
			require.Equal(t, "COMPLETE", result.Status, result.Reason)
			var actions []string
			for _, rec := range result.Trace {
				if rec.Kind == "ACTION" {
					require.Equal(t, p.TenantID, rec.Object)
					actions = append(actions, rec.State+" "+rec.EventTime.Format("15:04"))
				}
			}
			require.Equal(t, []string{"RAISE 12:10", "CLEAR 12:20"}, actions)
		})
	}
}
