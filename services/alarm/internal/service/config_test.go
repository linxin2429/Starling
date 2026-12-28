package service

import (
	"context"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func fixture(t *testing.T) (*testutil.Fixture, *Server) {
	t.Helper()
	f := testutil.New()
	pager, err := pagination.NewPager(idgen.NewString(), "")
	require.NoError(t, err)
	return f, &Server{Engine: f.Engine, Pager: pager, SignalBytes: 16 << 10}
}

func reqID() string { return uuid.NewV4().String() }

func as(t *testing.T, caller string) context.Context {
	t.Helper()
	return principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, ID: caller})
}

func mask(paths ...string) *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: paths} }

func TestTemplate(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	d := f.Definition()
	d.Spec.DeviceIDs = nil
	req := &v1.CreateAlarmTemplateRequest{
		RequestId: reqID(), AlarmTemplate: &v1.AlarmTemplate{
			DisplayName: "温控模板", Spec: contract.Spec(d.Spec), Overridable: []string{"threshold"},
		},
	}
	_, err := s.CreateAlarmTemplate(t.Context(), req)
	require.ErrorIs(t, err, biz.ErrDenied)
	tmpl, err := s.CreateAlarmTemplate(ctx, req)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(tmpl.GetName(), "alarmTemplates/"))
	list, err := s.ListAlarmTemplates(ctx, &v1.ListAlarmTemplatesRequest{})
	require.NoError(t, err)
	require.Equal(t, int32(1), list.GetTotalSize())
	found, err := s.GetAlarmTemplate(ctx, &v1.GetAlarmTemplateRequest{Name: tmpl.GetName()})
	require.NoError(t, err)
	found.DisplayName = "温度阈值"
	update := &v1.UpdateAlarmTemplateRequest{AlarmTemplate: found, UpdateMask: mask("display_name")}
	tmpl, err = s.UpdateAlarmTemplate(ctx, update)
	require.NoError(t, err)
	require.Equal(t, "温度阈值", tmpl.GetDisplayName())
	_, err = s.UpdateAlarmTemplate(ctx, update)
	require.ErrorIs(t, err, biz.ErrConflict)
	tmpl, err = s.PublishAlarmTemplate(ctx, &v1.PublishAlarmTemplateRequest{
		Name: tmpl.GetName(), Etag: tmpl.GetEtag(), RequestId: reqID(),
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), tmpl.GetRevision())
	_, err = s.DeleteAlarmTemplate(ctx, &v1.DeleteAlarmTemplateRequest{Name: tmpl.GetName(), Etag: tmpl.GetEtag()})
	require.NoError(t, err)
	_, err = s.GetAlarmTemplate(ctx, &v1.GetAlarmTemplateRequest{Name: tmpl.GetName()})
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func TestPolicy(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	d := f.Definition()
	d.Storm = &biz.Storm{Window: 20 * time.Second, Threshold: 20}
	d.Escalations = []biz.Escalation{{Offset: time.Minute, Route: d.Route}}
	d.Spec.DeviceIDs = nil
	req := &v1.CreateAlarmPolicyRequest{AlarmPolicy: alarmPolicy(biz.Resource{Definition: d}), RequestId: reqID()}
	p, err := s.CreateAlarmPolicy(ctx, req)
	require.NoError(t, err)
	require.NotEmpty(t, p.GetEtag())
	require.Equal(t, 20*time.Second, p.GetStorm().GetWindow().AsDuration())
	rows, err := s.ListAlarmPolicies(ctx, &v1.ListAlarmPoliciesRequest{Filter: `display_name = "冷冻"`})
	require.NoError(t, err)
	require.NotEmpty(t, rows.GetAlarmPolicies())
	p.DisplayName = "低温"
	p, err = s.UpdateAlarmPolicy(ctx, &v1.UpdateAlarmPolicyRequest{AlarmPolicy: p, UpdateMask: mask("display_name")})
	require.NoError(t, err)
	changes := []*v1.AlarmOverride{
		{DeviceId: f.Device, Parameters: &v1.AlarmParameters{Threshold: new(9.0)}},
		{DeviceId: idgen.NewString(), Parameters: &v1.AlarmParameters{ClearThreshold: new(0.0)}},
	}
	cmd := &v1.BatchUpdateAlarmOverridesRequest{Name: p.GetName(), Etag: p.GetEtag(), Overrides: changes, RequestId: reqID()}
	reply, err := s.BatchUpdateAlarmOverrides(ctx, cmd)
	require.NoError(t, err)
	p = reply.GetAlarmPolicy()
	checkOverridePages(t, f, s, p)
	preview, err := s.PreviewAlarmPolicy(ctx, &v1.PreviewAlarmPolicyRequest{Name: p.GetName()})
	require.NoError(t, err)
	require.Empty(t, preview.GetDiagnostics())
	now := f.Clock.Now()
	sim, err := s.TestAlarmPolicy(ctx, &v1.TestAlarmPolicyRequest{Name: p.GetName(), Samples: []*v1.AlarmSample{
		contract.Sample(biz.Sample{DeviceID: f.Device, Value: 9, EventTime: now, ReceiveTime: now}),
	}})
	require.NoError(t, err)
	require.Equal(t, []string{"CHECKED"}, sim.GetSimulation().GetDiagnostics())
	p, err = s.PublishAlarmPolicy(ctx, &v1.PublishAlarmPolicyRequest{Name: p.GetName(), Etag: p.GetEtag(), RequestId: reqID()})
	require.NoError(t, err)
	require.Equal(t, biz.Preparing, p.GetSyncStatus())
	f.Drain(t)
	p, err = s.GetAlarmPolicy(ctx, &v1.GetAlarmPolicyRequest{Name: p.GetName()})
	require.NoError(t, err)
	require.Equal(t, biz.Active, p.GetSyncStatus())
	_, err = s.ReconcileAlarmSignal(ctx, &v1.ReconcileAlarmSignalRequest{
		Name: p.GetName(), RecordId: idgen.NewString(), RequestId: reqID(),
	})
	require.ErrorIs(t, err, biz.ErrNotFound)
	checkPolicyRetirement(t, f, s, p)
}

func checkOverridePages(t *testing.T, f *testutil.Fixture, s *Server, p *v1.AlarmPolicy) {
	t.Helper()
	ctx := f.Context(t)
	q := &v1.ListAlarmOverridesRequest{Parent: p.GetName(), PageSize: 1}
	a, err := s.ListAlarmOverrides(ctx, q)
	require.NoError(t, err)
	require.Equal(t, int32(2), a.GetTotalSize())
	require.NotEmpty(t, a.GetNextPageToken())
	q.PageToken = a.GetNextPageToken()
	b, err := s.ListAlarmOverrides(ctx, q)
	require.NoError(t, err)
	require.Empty(t, b.GetNextPageToken())
	require.NotEqual(t, a.GetAlarmOverrides()[0].GetDeviceId(), b.GetAlarmOverrides()[0].GetDeviceId())
	q.PageToken += "x"
	_, err = s.ListAlarmOverrides(ctx, q)
	require.Error(t, err)
}

func checkPolicyRetirement(t *testing.T, f *testutil.Fixture, s *Server, p *v1.AlarmPolicy) {
	t.Helper()
	ctx := f.Context(t)
	get := &v1.GetAlarmPolicyRequest{Name: p.GetName()}
	_, err := s.RollbackAlarmPolicy(ctx, &v1.RollbackAlarmPolicyRequest{
		Name: p.GetName(), Etag: p.GetEtag(), Revision: 1, RequestId: reqID(),
	})
	require.NoError(t, err)
	f.Drain(t)
	p, err = s.GetAlarmPolicy(ctx, get)
	require.NoError(t, err)
	require.Equal(t, int64(2), p.GetActiveRevision())
	_, err = s.DisableAlarmPolicy(ctx, &v1.DisableAlarmPolicyRequest{Name: p.GetName(), Etag: p.GetEtag(), RequestId: reqID()})
	require.NoError(t, err)
	f.Drain(t)
	p, err = s.GetAlarmPolicy(ctx, get)
	require.NoError(t, err)
	require.Equal(t, biz.Disabled, p.GetSyncStatus())
	_, err = s.DeleteAlarmPolicy(ctx, &v1.DeleteAlarmPolicyRequest{Name: p.GetName(), Etag: p.GetEtag()})
	require.NoError(t, err)
}

func TestSilence(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	now := f.Clock.Now()
	q := &v1.AlarmSilence{
		PolicyId: p.ID, DeviceIds: []string{f.Device}, Levels: []int32{3}, DisplayName: "维护",
		Weekly:    &v1.WeeklySilence{Weekday: 6, StartMinute: 60, EndMinute: 160, TimeZone: "UTC"},
		StartTime: contract.Stamp(now), EndTime: contract.Stamp(now.Add(time.Hour)), Reason: "维护",
	}
	v, err := s.CreateAlarmSilence(ctx, &v1.CreateAlarmSilenceRequest{AlarmSilence: q, RequestId: reqID()})
	require.NoError(t, err)
	require.Equal(t, q.GetStartTime().AsTime(), v.GetStartTime().AsTime())
	v, err = s.GetAlarmSilence(ctx, &v1.GetAlarmSilenceRequest{Name: v.GetName()})
	require.NoError(t, err)
	v.Reason = "更换滤芯"
	v, err = s.UpdateAlarmSilence(ctx, &v1.UpdateAlarmSilenceRequest{AlarmSilence: v, UpdateMask: mask("reason")})
	require.NoError(t, err)
	require.Equal(t, "更换滤芯", v.GetReason())
	items, err := s.ListAlarmSilences(ctx, &v1.ListAlarmSilencesRequest{})
	require.NoError(t, err)
	require.Equal(t, int32(1), items.GetTotalSize())
	_, err = s.DeleteAlarmSilence(ctx, &v1.DeleteAlarmSilenceRequest{Name: v.GetName(), Etag: v.GetEtag()})
	require.NoError(t, err)
}

func TestRoster(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	now := f.Clock.Now()
	q := &v1.OnCallGroup{
		DisplayName: "当班", AnchorDate: "2026-12-07", Weeks: 1, TimeZone: "UTC",
		Shifts: []*v1.OnCallShift{{Week: 1, Weekday: 6, EndMinute: 1440, UserIds: []string{f.User.ID}}},
		Exceptions: []*v1.OnCallInterval{{
			StartTime: contract.Stamp(now.Add(time.Hour)), EndTime: contract.Stamp(now.Add(2 * time.Hour)),
			UserIds: []string{idgen.NewString()},
		}},
	}
	r, err := s.CreateOnCallGroup(ctx, &v1.CreateOnCallGroupRequest{OnCallGroup: q, RequestId: reqID()})
	require.NoError(t, err)
	r, err = s.GetOnCallGroup(ctx, &v1.GetOnCallGroupRequest{Name: r.GetName()})
	require.NoError(t, err)
	r.DisplayName = "冷柜值守"
	r, err = s.UpdateOnCallGroup(ctx, &v1.UpdateOnCallGroupRequest{OnCallGroup: r, UpdateMask: mask("display_name")})
	require.NoError(t, err)
	items, err := s.ListOnCallGroups(ctx, &v1.ListOnCallGroupsRequest{})
	require.NoError(t, err)
	require.Equal(t, int32(1), items.GetTotalSize())
	result, err := s.PreviewOnCallGroup(ctx, &v1.PreviewOnCallGroupRequest{
		Name: r.GetName(), StartTime: contract.Stamp(now), EndTime: contract.Stamp(now.Add(3 * time.Hour)),
	})
	require.NoError(t, err)
	require.Len(t, result.GetIntervals(), 3)
	r, err = s.PublishOnCallGroup(ctx, &v1.PublishOnCallGroupRequest{Name: r.GetName(), Etag: r.GetEtag(), RequestId: reqID()})
	require.NoError(t, err)
	get := &v1.ResolveOnCallRequest{
		TenantId: f.User.TenantID, OnCallGroupId: strings.TrimPrefix(r.GetName(), "onCallGroups/"), At: contract.Stamp(now),
	}
	_, err = s.ResolveOnCall(ctx, get)
	require.ErrorIs(t, err, biz.ErrDenied)
	onCall, err := s.ResolveOnCall(as(t, "notify"), get)
	require.NoError(t, err)
	require.Equal(t, []string{f.User.ID}, onCall.GetUserIds())
	_, err = s.DeleteOnCallGroup(ctx, &v1.DeleteOnCallGroupRequest{Name: r.GetName(), Etag: r.GetEtag()})
	require.NoError(t, err)
}

func TestResourceValidation(t *testing.T) {
	f, s := fixture(t)
	ctx := f.Context(t)
	_, err := s.GetAlarmPolicy(ctx, &v1.GetAlarmPolicyRequest{Name: "alarmPolicies/" + reqID()})
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = s.CreateAlarmTemplate(ctx, &v1.CreateAlarmTemplateRequest{RequestId: idgen.NewString()})
	require.Error(t, err)
	_, err = s.ListAlarmPolicies(ctx, &v1.ListAlarmPoliciesRequest{Filter: "unlisted = true"})
	require.Error(t, err)
	_, err = s.ListAlarmPolicies(ctx, &v1.ListAlarmPoliciesRequest{OrderBy: "unlisted"})
	require.Error(t, err)
	d := f.Definition()
	d.Inhibition = &biz.Inhibition{ParentPolicyID: idgen.NewString(), ParentDeviceID: idgen.NewString(), ChildDeviceIDs: []string{f.Device}}
	require.Equal(t, d.Inhibition, parseAlarmPolicy(alarmPolicy(biz.Resource{Definition: d})).Inhibition)
	v, err := s.CreateAlarmPolicy(ctx, &v1.CreateAlarmPolicyRequest{AlarmPolicy: alarmPolicy(biz.Resource{Definition: d})})
	require.NoError(t, err)
	v.Escalations = []*v1.AlarmEscalation{{Offset: durationpb.New(45 * time.Second), Route: v.GetRoute()}}
	for _, m := range []*fieldmaskpb.FieldMask{nil, mask("name"), mask("etag"), mask("unknown")} {
		_, err = s.UpdateAlarmPolicy(ctx, &v1.UpdateAlarmPolicyRequest{AlarmPolicy: v, UpdateMask: m})
		require.Error(t, err)
	}
}
