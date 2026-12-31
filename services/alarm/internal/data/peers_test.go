package data

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/contract"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

type fakeRPC func(any) proto.Message

func (f fakeRPC) Invoke(ctx context.Context, _ string, req, out any, _ ...grpc.CallOption) error {
	if _, present := principal.Token(ctx); present {
		return biz.ErrDenied
	}
	if _, ok := ctx.Deadline(); !ok {
		return biz.ErrInvalid
	}
	answer := f(req)
	dst, ok := out.(proto.Message)
	if answer == nil || !ok {
		return biz.ErrUnavailable
	}
	proto.Merge(dst, answer)
	return nil
}

func (fakeRPC) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, biz.ErrInvalid
}

func caller(t *testing.T) context.Context {
	t.Helper()
	return principal.WithToken(t.Context(), "should-never-be-forwarded")
}

func TestManagedRule(t *testing.T) {
	f := testutil.New()
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	v := f.Releases[p.Active]
	ctx := caller(t)
	s := f.Signal(p, 2, biz.Raise)
	enrolled := &rulev1.ManagedRule{PolicyId: p.ID, Revision: p.Active, State: "ACTIVE", ActiveRevision: p.Active}
	fence := &rulev1.ManagedSignalFence{Object: contract.Object(s.Object), FinalSignalSeq: s.Sequence, Compatible: true}
	fake := fakeRPC(func(req any) proto.Message {
		switch q := req.(type) {
		case *rulev1.UpsertManagedRuleRequest:
			require.Equal(t, v.RequestID, q.GetRequestId())
			require.Equal(t, v.Grant.ID, q.GetGrantRef().GetGrantId())
			require.True(t, proto.Equal(contract.Spec(v.Definition.Spec), q.GetSpec()))
			return enrolled
		case *rulev1.GetManagedRuleRequest:
			require.Equal(t, p.ID, q.GetPolicyId())
			return enrolled
		case *rulev1.DisableManagedRuleRequest:
			require.Equal(t, v.RequestID, q.GetRequestId())
			return enrolled
		case *rulev1.ListManagedSignalFencesRequest:
			require.Equal(t, int32(500), q.GetPageSize())
			return &rulev1.ListManagedSignalFencesResponse{Items: []*rulev1.ManagedSignalFence{fence}, NextPageToken: "next"}
		case *rulev1.GetAlarmSignalRequest:
			require.Equal(t, s.Sequence, q.GetSignalSeq())
			return &rulev1.GetAlarmSignalResponse{Signal: contract.Signal(s), RequestId: v.RequestID}
		}
		return nil
	})
	c := Clients{Rule: rulev1.NewInternalServiceClient(fake)}
	for _, call := range []struct{ disable, lookup bool }{{false, false}, {false, true}, {true, false}} {
		v.Disable = call.disable
		binding, err := c.Manage(ctx, v, call.lookup)
		require.NoError(t, err)
		require.Equal(t, p.ID, binding.PolicyID)
		require.Equal(t, p.Active, binding.Active)
	}
	page, err := c.Fences(ctx, v)
	require.NoError(t, err)
	require.Equal(t, "next", page.Token)
	require.Equal(t, s.Object, page.Fences[0].Object)
	recovery, err := c.Recover(ctx, p.TenantID, s)
	require.NoError(t, err)
	require.Equal(t, s.ActionID, recovery.Signal.ActionID)
	require.Equal(t, s.Sequence, recovery.Signal.Sequence)
}

func TestMembership(t *testing.T) {
	f := testutil.New()
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	v := f.Releases[p.Active]
	s := f.Signal(p, 1, biz.Raise)
	ctx := caller(t)
	m := biz.Member{DeviceID: f.Device, SegmentID: f.Segment, Revision: 2, ActionID: s.ActionID}
	item := &rulev1.ManagedObjectCheck{DeviceId: f.Device, MembershipSegmentId: f.Segment, InScope: true, Authorized: true, ScopeRevision: 2}
	out := &rulev1.CheckManagedObjectsResponse{Items: []*rulev1.ManagedObjectCheck{item}}
	conn := fakeRPC(func(req any) proto.Message {
		switch q := req.(type) {
		case *rulev1.CheckManagedObjectsRequest:
			require.Equal(t, []string{s.ActionID}, q.GetActionIds())
			require.Equal(t, []string{f.Device}, q.GetDeviceIds())
			return out
		case *rulev1.PreviewManagedRuleRequest:
			require.Equal(t, s.ReceiveTime, contract.Time(q.GetSimulationInputs().GetStartTime()))
			require.Equal(t, s.ReceiveTime.Add(time.Minute), contract.Time(q.GetSimulationInputs().GetEndTime()))
			return &alarmv1.AlarmSimulation{Signals: []*alarmv1.AlarmSignal{contract.Signal(s)}}
		}
		return nil
	})
	c := Clients{Rule: rulev1.NewInternalServiceClient(conn)}
	check := func() ([]bool, error) { return c.Members(ctx, p.TenantID, p.ID, p.Active, []biz.Member{m}) }
	allowed, err := check()
	require.NoError(t, err)
	require.Equal(t, []bool{true}, allowed)
	item.MembershipSegmentId = idgen.NewString()
	allowed, err = check()
	require.NoError(t, err)
	require.Equal(t, []bool{false}, allowed)
	item.ScopeRevision = 1
	_, err = check()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	out.Items = nil
	_, err = check()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	sample := biz.Sample{DeviceID: f.Device, Identifier: s.Evidence.Identifier, ReceiveTime: s.ReceiveTime, EventTime: s.EventTime, Value: 8.1}
	run, err := c.Simulate(ctx, v, []biz.Sample{sample}, s.ReceiveTime.Add(time.Minute))
	require.NoError(t, err)
	require.Equal(t, s.ActionID, run.Signals[0].ActionID)
}

func TestQuotaPreviewWindow(t *testing.T) {
	f := testutil.New()
	source := biz.Security{Source: "data", Kind: "QUOTA_NEAR_LIMIT", Scope: "QUOTA_RULES"}
	d := f.Definition()
	d.Spec = biz.Spec{Kind: biz.Platform, Platform: &source}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	observed := source
	observed.SubjectID = p.TenantID
	bucket := func(end time.Time, value float64) biz.Sample {
		return biz.Sample{Platform: &observed, Value: value, Limit: 100, EventTime: end, ReceiveTime: end.Add(30 * time.Second)}
	}
	at := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	samples := []biz.Sample{bucket(at, 90), bucket(at.Add(10*time.Minute), 80)}
	conn := fakeRPC(func(req any) proto.Message {
		q, ok := req.(*rulev1.PreviewManagedRuleRequest)
		require.True(t, ok)
		require.Empty(t, q.GetSimulationInputs().GetObjects())
		require.Equal(t, samples[0].ReceiveTime, q.GetSimulationInputs().GetStartTime().AsTime())
		require.Equal(t, samples[1].ReceiveTime, q.GetSimulationInputs().GetEndTime().AsTime())
		require.Equal(t, samples, contract.Map(q.GetSamples(), contract.ParseSample))
		return &alarmv1.AlarmSimulation{}
	})
	c := Clients{Rule: rulev1.NewInternalServiceClient(conn)}
	_, err := c.Simulate(caller(t), f.Releases[p.Active], samples, samples[1].ReceiveTime)
	require.NoError(t, err)
}

func TestRoute(t *testing.T) {
	f := testutil.New()
	route := f.Definition().Route
	variable := func(k string, n int64) *notifyv1.Variable {
		return &notifyv1.Variable{Key: k, Type: notifyv1.VariableType_VARIABLE_TYPE_INTEGER, Minimum: 1, Maximum: n}
	}
	src := eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM
	body := &notifyv1.GetRouteResponse{
		Category: notifyv1.Category_CATEGORY_ALARM, RouteId: route.ID, RouteRevision: route.Revision, Enabled: true, Sources: []eventv1.NotificationSource{src},
		Variables: []*notifyv1.Variable{variable("severity", 5), variable("count", 1000)},
		MaxAge:    durationpb.New(2 * time.Hour), Digest: make([]byte, sha256.Size),
	}
	ctx := caller(t)
	c := Clients{Notify: notifyv1.NewInternalServiceClient(fakeRPC(func(any) proto.Message { return body }))}
	get := func() (biz.Route, error) { return c.Route(ctx, f.User.TenantID, route) }
	got, err := get()
	require.NoError(t, err)
	require.Equal(t, 2*time.Hour, got.TTL)
	route.Security = true
	_, err = get()
	require.ErrorIs(t, err, biz.ErrRoute)
	body.Category = notifyv1.Category_CATEGORY_SECURITY
	_, err = get()
	require.NoError(t, err)
	route.Security = false
	_, err = get()
	require.ErrorIs(t, err, biz.ErrRoute)
	body.Category = notifyv1.Category_CATEGORY_ALARM
	for _, edit := range []func(){
		func() {
			body.Variables[1].Sources = []eventv1.NotificationSource{eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE}
		},
		func() { body.Variables[1].Minimum = 2 },
		func() { body.MaxAge = durationpb.New(time.Second) },
		func() { body.Enabled = false },
		func() { body.Variables = body.Variables[1:] },
		func() { body.Variables = append(body.Variables, &notifyv1.Variable{Key: "name", Required: true}) },
	} {
		valid := proto.CloneOf(body)
		edit()
		_, err = get()
		require.ErrorIs(t, err, biz.ErrRoute)
		body = valid
	}
}

func TestReceipt(t *testing.T) {
	f := testutil.New()
	n := biz.Notification{ID: idgen.NewString(), TenantID: f.User.TenantID, ActionID: idgen.NewString(), Route: f.Definition().Route}
	n.Delivery.Revision = 8
	output := &notifyv1.DeliveryChanged{
		Source:         eventv1.NotificationSource_NOTIFICATION_SOURCE_ALARM,
		NotificationId: n.ID, ActionId: n.ActionID, BusinessKey: "alarm:integer",
		RouteId: n.Route.ID, RouteRevision: n.Route.Revision, UpdatedAt: contract.Stamp(f.Clock.Now()), Revision: 9,
		Counts: &notifyv1.DeliveryCounts{Total: 1, Delivered: 1, EverAccepted: 1},
		State:  notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED,
	}
	retry := idgen.NewString()
	conn := fakeRPC(func(req any) proto.Message {
		switch q := req.(type) {
		case *notifyv1.RetryNotificationRequest:
			require.Equal(t, retry, q.GetRequestId())
			require.Equal(t, int64(8), q.GetExpectedRevision())
		case *notifyv1.GetNotificationResultRequest:
			require.Equal(t, n.ID, q.GetNotificationId())
		default:
			return nil
		}
		return output
	})
	c := Clients{Notify: notifyv1.NewInternalServiceClient(conn)}
	for _, request := range []string{"", retry} {
		r, err := c.Receipt(caller(t), n, request)
		require.NoError(t, err)
		require.Equal(t, "DELIVERED", r.State)
		require.Equal(t, int64(9), r.Revision)
	}
	output.Counts.Total = 2
	_, err := c.Receipt(caller(t), n, "")
	require.ErrorIs(t, err, biz.ErrSignal)
}

func TestSchedule(t *testing.T) {
	f := testutil.New()
	ctx := caller(t)
	timer := biz.Timer{Key: idgen.NewString(), Kind: "escalation", Version: 7, TenantID: f.User.TenantID, FireAt: f.Clock.Now()}
	row := &schedv1.ScheduleResult{FireId: idgen.NewString(), CurrentVersion: 7, Outcome: schedv1.ScheduleResult_OUTCOME_CREATED}
	proof := &schedv1.GetTimerResponse{
		TenantId: timer.TenantID, Owner: "alarm", Key: timer.Key, Kind: timer.Kind,
		CurrentVersion: timer.Version, FireId: row.GetFireId(), FireTime: contract.Stamp(timer.FireAt),
		State: schedv1.TimerState_TIMER_STATE_FIRED, PayloadDigest: make([]byte, sha256.Size),
	}
	conn := fakeRPC(func(req any) proto.Message {
		switch q := req.(type) {
		case *schedv1.ScheduleTimersRequest:
			require.Equal(t, timer.Key, q.GetTimers()[0].GetKey())
			return &schedv1.ScheduleTimersResponse{Results: []*schedv1.ScheduleResult{row}}
		case *schedv1.CancelTimersRequest:
			require.Equal(t, timer.Version, q.GetTimers()[0].GetMaxVersion())
			return &schedv1.CancelTimersResponse{Results: []*schedv1.CancelResult{{Outcome: schedv1.CancelResult_OUTCOME_KEPT_NEWER}}}
		case *schedv1.GetTimerRequest:
			require.Equal(t, timer.Kind, q.GetKind())
			return proof
		}
		return nil
	})
	c := Clients{Scheduler: schedv1.NewInternalServiceClient(conn)}
	issued, err := c.RegisterTimers(ctx, []biz.Timer{timer}, false)
	require.NoError(t, err)
	require.Equal(t, row.GetFireId(), issued[0].FireID)
	require.Equal(t, biz.Registered, issued[0].State)
	canceled, err := c.RegisterTimers(ctx, []biz.Timer{timer}, true)
	require.NoError(t, err)
	require.Equal(t, biz.Canceled, canceled[0].State)
	verified, err := c.CheckTimer(ctx, timer)
	require.NoError(t, err)
	require.True(t, verified.Authoritative)
	require.Equal(t, "FIRED", verified.State)
	proof.Owner = "rule"
	_, err = c.CheckTimer(ctx, timer)
	require.ErrorIs(t, err, biz.ErrSignal)
	row.CurrentVersion = 9
	_, err = c.RegisterTimers(ctx, []biz.Timer{timer}, false)
	require.ErrorIs(t, err, biz.ErrSignal)
	row.Outcome = schedv1.ScheduleResult_OUTCOME_SUPERSEDED
	result, err := c.RegisterTimers(ctx, []biz.Timer{timer}, false)
	require.NoError(t, err)
	require.Equal(t, biz.Verify, result[0].State)
	row.Outcome = schedv1.ScheduleResult_OUTCOME_QUOTA_EXCEEDED
	_, err = c.RegisterTimers(ctx, []biz.Timer{timer}, false)
	require.ErrorIs(t, err, biz.ErrQuota)
}

func TestLeases(t *testing.T) {
	f := testutil.New()
	denied := false
	expire := f.Clock.Now().Add(500 * time.Millisecond)
	conn := fakeRPC(func(req any) proto.Message {
		q, ok := req.(*iamv1.BatchCheckGrantsRequest)
		require.True(t, ok)
		require.LessOrEqual(t, len(q.GetChecks()), 100)
		out := &iamv1.BatchCheckGrantsResponse{
			TenantId: q.GetTenantId(), TenantEpoch: 1, TenantRevision: 1, GrantEpoch: 1, Pv: 1, OrgTreeVersion: 1,
			CheckTime: contract.Stamp(clock.Real().Now()), Enabled: true,
		}
		for _, item := range q.GetChecks() {
			r := &iamv1.GrantResult{CheckId: item.GetCheckId(), Purpose: item.GetPurpose(), Allowed: !denied}
			if !denied {
				r.Scope, r.PrincipalEpoch, r.Uv = iamv1.DataScope_DATA_SCOPE_ALL, 1, 1
				if item.GetExpectedEpochs() != nil {
					require.Equal(t, int64(1), item.GetExpectedEpochs().GetGrantEpoch())
				}
			}
			out.Results = append(out.Results, r)
		}
		return out
	})
	c := Clients{MaxAge: 500 * time.Millisecond, Clock: f.Clock, Grants: iamclient.NewGrantLeases(iamclient.New(conn), f.Clock)}
	q := biz.GrantCheck{
		TenantID: f.User.TenantID, AuthorizerID: f.User.ID, Type: principal.TypeUser,
		Permissions: []string{"alarm:alarm:read", "alarm:alarm:read"},
	}
	scope, err := c.Grant(caller(t), q)
	require.NoError(t, err)
	require.True(t, scope.Current())
	require.Equal(t, []string{"alarm:alarm:read"}, scope.Grant.Permissions)
	scope.Grant.ID = idgen.NewString()
	q.Expected = &scope.Grant
	next, err := c.Grant(caller(t), q)
	require.NoError(t, err)
	require.Equal(t, expire, next.DispatchUntil)
	require.Equal(t, scope.Grant.ID, next.Grant.ID)
	f.Clock.Advance(time.Second)
	require.False(t, next.CanDispatch())
	require.False(t, next.Current())
	ids := make([]string, 102)
	for i := range ids {
		ids[i] = idgen.NewString()
	}
	require.NoError(t, c.VerifyUsers(caller(t), q.TenantID, ids))
	denied = true
	require.ErrorIs(t, c.VerifyUsers(caller(t), q.TenantID, ids), biz.ErrDenied)
	_, err = c.Grant(caller(t), q)
	require.ErrorIs(t, err, biz.ErrDenied)
}
