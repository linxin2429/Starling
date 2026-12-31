package service

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
	"github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func TestManagedQuotaLimit(t *testing.T) {
	s := &alarmv1.AlarmSample{
		Platform: &alarmv1.AlarmPlatform{Source: "data", Kind: "QUOTA_NEAR_LIMIT", Scope: "QUOTA_RULES"},
		Value:    90,
	}
	require.Zero(t, sample(0, s).Limit)
	s.Limit = new(int64(100))
	require.Equal(t, int64(100), sample(1, s).Limit)
}

type previewAccess struct{ catalog.Access }

func (a previewAccess) Check(_ context.Context, tenant string, checks []catalog.Check) ([]workflow.Grant, catalog.Lease, error) {
	if tenant != trialTenant || len(checks) != 1 || !checks[0].RequireAll {
		return nil, nil, catalog.ErrDenied
	}
	return []workflow.Grant{checks[0].Grant}, a, nil
}

func (previewAccess) Valid() bool       { return true }
func (previewAccess) CanDispatch() bool { return false }

func TestPreviewQuotaDelayedFirstBucket(t *testing.T) {
	_, svc, db, _ := trialService(t)
	svc.Catalog = catalog.New(db, previewAccess{}, svc.Clock, "unit", nil)
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, ID: "alarm", IssuedBy: "alarm"})
	at := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	platform := alarmv1.AlarmPlatform{Source: "data", Kind: "QUOTA_NEAR_LIMIT", Scope: "QUOTA_RULES"}
	bucket := func(end time.Time, value float64) *alarmv1.AlarmSample {
		return &alarmv1.AlarmSample{
			Platform: &alarmv1.AlarmPlatform{Source: platform.Source, Kind: platform.Kind, Scope: platform.Scope, SubjectId: trialTenant},
			Value:    value, Limit: new(int64(100)), EventTime: timestamppb.New(end), ReceiveTime: timestamppb.New(end.Add(30 * time.Second)),
		}
	}
	high, low := bucket(at, 90), bucket(at.Add(10*time.Minute), 80)
	req := &rulev1.PreviewManagedRuleRequest{
		TenantId: trialTenant, PolicyId: trialRule, Samples: []*alarmv1.AlarmSample{high, low},
		Spec: &alarmv1.AlarmPolicySpec{Kind: alarmv1.AlarmKind_ALARM_KIND_PLATFORM, Platform: &platform},
		GrantRef: &alarmv1.AlarmGrantRef{
			GrantId: trialBase, AuthorizerId: trialUser, TenantEpoch: 1, PrincipalEpoch: 1, GrantEpoch: 1,
			RequiredPermissions: []string{"alarm:alarmPolicy:publish"},
		},
		SimulationInputs: &rulev1.RuleSimulationInputs{StartTime: high.ReceiveTime, EndTime: low.ReceiveTime},
	}
	require.NoError(t, protovalidate.Validate(req))
	got, err := svc.PreviewManagedRule(ctx, req)
	require.NoError(t, err)
	require.Empty(t, got.GetDiagnostics())
	require.Len(t, got.GetSignals(), 2)
	for i, kind := range []alarmv1.SignalKind{alarmv1.SignalKind_SIGNAL_KIND_RAISE, alarmv1.SignalKind_SIGNAL_KIND_CLEAR} {
		s := got.GetSignals()[i]
		require.Equal(t, kind, s.GetSignal())
		require.Equal(t, req.GetSamples()[i].GetEventTime().AsTime(), s.GetEventTime().AsTime())
		require.Equal(t, req.GetSamples()[i].GetReceiveTime().AsTime(), s.GetReceiveTime().AsTime())
	}
	req.SimulationInputs.Objects = []*rulev1.RuleSampleObject{{EffectiveTime: high.ReceiveTime}}
	got, err = svc.PreviewManagedRule(ctx, req)
	require.NoError(t, err)
	require.Empty(t, got.GetDiagnostics())
	require.Empty(t, got.GetSignals(), "明确指定的生效时间仍须排除首桶")
}
