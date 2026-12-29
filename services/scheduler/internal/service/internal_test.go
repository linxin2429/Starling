package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

type recorder struct {
	caller  string
	specs   []biz.Spec
	intents []biz.Intent
	refs    []biz.Ref
	results []biz.Result
	err     error
}

func (r *recorder) Schedule(_ context.Context, caller string, items []biz.Spec) ([]biz.Result, error) {
	r.caller, r.specs = caller, items
	return r.results, r.err
}

func (r *recorder) ScheduleIntents(_ context.Context, caller string, items []biz.Intent) ([]biz.Result, error) {
	r.caller, r.intents = caller, items
	return r.results, r.err
}

func (r *recorder) Cancel(_ context.Context, caller string, items []biz.Ref) ([]biz.Result, error) {
	r.caller, r.refs = caller, items
	return r.results, r.err
}

func TestScheduleAndCancel(t *testing.T) {
	const traceID = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	ctx := propagation.TraceContext{}.Extract(t.Context(), propagation.MapCarrier{"traceparent": traceID})
	ctx = principal.WithPrincipal(ctx, &principal.Principal{ID: "svc", IssuedBy: "svc", Type: principal.TypeService})
	id := idgen.New()
	tenant := idgen.New()
	r := &recorder{}
	s := NewInternalService(r, nil, nil, nil)
	item := &schedulerv1.TimerSpec{
		Kind: "k", Key: "n", TenantId: tenant.String(), FireTime: timestamppb.New(time.Unix(1700000000, 0)), Payload: []byte("body"),
	}
	ref := &schedulerv1.TimerRef{TenantId: tenant.String(), Kind: item.GetKind(), Key: item.GetKey(), MaxVersion: new(int64)}
	req := &schedulerv1.ScheduleTimersRequest{}
	for _, o := range []biz.Outcome{biz.Created, biz.Replaced, biz.Unchanged, biz.Superseded, biz.QuotaExceeded} {
		req.Timers = append(req.Timers, item)
		fire := id
		if o == biz.Superseded || o == biz.QuotaExceeded {
			fire = uuid.Nil
		}
		r.results = append(r.results, biz.Result{Outcome: o, FireID: fire, CurrentVersion: 1})
	}
	resp, err := s.ScheduleTimers(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "svc", r.caller)
	require.Equal(t, traceID, r.specs[0].TraceParent)
	require.Equal(t, tenant, r.specs[0].TenantID)
	require.Equal(t, item.GetPayload(), r.specs[0].Payload)
	for i, result := range resp.GetResults() {
		require.Equal(t, i+1, int(result.GetOutcome()))
		if i < 3 {
			require.Equal(t, id.String(), result.GetFireId())
		} else {
			require.Empty(t, result.GetFireId())
		}
	}
	cancel := &schedulerv1.CancelTimersRequest{Timers: []*schedulerv1.TimerRef{ref, ref, ref}}
	r.results = []biz.Result{{Outcome: biz.CancelSucceeded}, {Outcome: biz.NotFound}, {Outcome: biz.KeptNewer}}
	canceled, err := s.CancelTimers(ctx, cancel)
	require.NoError(t, err)
	require.NotNil(t, r.refs[0].MaxVersion)
	require.Equal(t, "svc", r.caller)
	for i, result := range canceled.GetResults() {
		require.Equal(t, i+1, int(result.GetOutcome()))
	}
	r.err = biz.ErrUnavailable
	for range 2 {
		_, err = s.ScheduleTimers(ctx, req)
		require.ErrorIs(t, err, biz.ErrUnavailable)
		_, err = s.CancelTimers(ctx, cancel)
		require.ErrorIs(t, err, biz.ErrUnavailable)
		r.err, r.results = nil, []biz.Result{{}}
	}
}

func TestInvalidInput(t *testing.T) {
	s := NewInternalService(nil, nil, nil, nil)
	for _, p := range []*principal.Principal{
		{Type: principal.TypeUser, ID: "user", IssuedBy: "svc"},
		{Type: principal.TypeService, ID: "svc", IssuedBy: "other"},
		{Type: principal.TypeService, ID: "svc"},
	} {
		ctx := principal.WithPrincipal(t.Context(), p)
		_, err := s.ScheduleTimers(ctx, nil)
		require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		_, err = s.ScheduleTimerIntents(ctx, nil)
		require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		_, err = s.CancelTimers(ctx, nil)
		require.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	}
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{ID: "svc", IssuedBy: "svc", Type: principal.TypeService})
	_, err := s.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{nil}})
	require.Contains(t, errorx.From(err).Metadata(), "field.timers[0].tenant_id")
	_, err = s.CancelTimers(ctx, &schedulerv1.CancelTimersRequest{Timers: []*schedulerv1.TimerRef{nil}})
	require.Contains(t, errorx.From(err).Metadata(), "field.timers[0].tenant_id")
	item := &schedulerv1.TimerSpec{TenantId: idgen.NewString()}
	_, err = s.ScheduleTimers(ctx, &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{item}})
	require.Contains(t, errorx.From(err).Metadata(), "field.timers[0].fire_time")
}

func TestScheduleTimerIntents(t *testing.T) {
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeService, ID: "command", IssuedBy: "command",
	})
	tenant, id, fire := idgen.New(), idgen.New(), idgen.New()
	at := time.Unix(1700000000, 123456789).UTC()
	timer := &schedulerv1.TimerSpec{
		TenantId: tenant.String(), Kind: "rrpc", Key: "k", FireTime: timestamppb.New(at), Payload: []byte{1, 2}, Version: 4,
	}
	intent := &schedulerv1.TimerIntent{IntentId: id.String(), Timer: timer}
	req := &schedulerv1.ScheduleTimerIntentsRequest{Intents: []*schedulerv1.TimerIntent{intent}}
	r := &recorder{results: []biz.Result{{Outcome: biz.Unchanged, FireID: fire, CurrentVersion: 4}}}
	s := NewInternalService(r, nil, nil, nil)
	resp, err := s.ScheduleTimerIntents(ctx, req)
	require.NoError(t, err)
	require.Equal(t, "command", r.caller)
	require.Empty(t, r.specs)
	require.Equal(t, []biz.Intent{{
		IntentID: id, TenantID: tenant, Key: biz.Key{Kind: "rrpc", Name: "k"}, Version: 4, FireAt: at, Payload: []byte{1, 2},
	}}, r.intents)
	require.Equal(t, schedulerv1.ScheduleResult_OUTCOME_UNCHANGED, resp.GetResults()[0].GetOutcome())
	require.Equal(t, fire.String(), resp.GetResults()[0].GetFireId())
	require.EqualValues(t, 4, resp.GetResults()[0].GetCurrentVersion())

	r.err = biz.ErrUnavailable
	_, err = s.ScheduleTimerIntents(ctx, req)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	r.err, r.results = nil, []biz.Result{{}}
	_, err = s.ScheduleTimerIntents(ctx, req)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestIntentFieldPaths(t *testing.T) {
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeService, ID: "command", IssuedBy: "command",
	})
	s := NewInternalService(nil, nil, nil, nil)
	valid := &schedulerv1.TimerIntent{IntentId: idgen.NewString(), Timer: &schedulerv1.TimerSpec{
		TenantId: idgen.NewString(), Kind: "rrpc", Key: "k", FireTime: timestamppb.Now(),
	}}
	for _, tc := range []struct {
		item *schedulerv1.TimerIntent
		path string
	}{
		{nil, "intent_id"},
		{&schedulerv1.TimerIntent{IntentId: uuid.Nil.String()}, "intent_id"},
		{&schedulerv1.TimerIntent{IntentId: idgen.NewString()}, "timer.tenant_id"},
		{&schedulerv1.TimerIntent{
			IntentId: idgen.NewString(), Timer: &schedulerv1.TimerSpec{TenantId: idgen.NewString()},
		}, "timer.fire_time"},
	} {
		req := &schedulerv1.ScheduleTimerIntentsRequest{Intents: []*schedulerv1.TimerIntent{valid, tc.item}}
		_, err := s.ScheduleTimerIntents(ctx, req)
		require.Contains(t, errorx.From(err).Metadata(), "field.intents[1]."+tc.path)
	}
}
