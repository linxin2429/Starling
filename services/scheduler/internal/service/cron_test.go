package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

type calendarRPC struct {
	clock          *clock.Fake
	change         biz.CronChange
	next           biz.CronResult
	timer          *biz.TimerProof
	plan           *biz.CronSchedule
	page           biz.CronPage
	err            error
	method, result string
}

func (c *calendarRPC) Change(_ context.Context, req biz.CronChange) (biz.CronResult, error) {
	c.change = req
	return c.next, c.err
}

func (c *calendarRPC) GetCron(context.Context, biz.CronKey) (*biz.CronSchedule, error) {
	return c.plan, c.err
}

func (c *calendarRPC) GetTimer(context.Context, biz.TimerKey) (*biz.TimerProof, error) {
	return c.timer, c.err
}

func (c *calendarRPC) History(context.Context, biz.CronQuery) (biz.CronPage, error) {
	return c.page, c.err
}
func (c *calendarRPC) CronQuery(method, result string) { c.method, c.result = method, result }
func (c *calendarRPC) InternalCall(_, method, result string) {
	c.method, c.result = method, result
}

func newCalendarRPC(t *testing.T) (*InternalService, *calendarRPC, context.Context) {
	t.Helper()
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeService, ID: "rule", IssuedBy: "rule",
	})
	c := &calendarRPC{clock: clock.NewFake(time.Unix(1770000000, 0).UTC())}
	k := biz.CronKey{Owner: "rule", TenantID: idgen.New(), Name: idgen.NewString()}
	c.plan = &biz.CronSchedule{
		CronKey: k, State: biz.Active,
		Definition: biz.Definition{
			TimeZone: "UTC", TZDBVersion: "UTC", Policy: biz.Latest, Revision: 3, StartAt: new(c.clock.Now()),
		},
	}
	c.timer = &biz.TimerProof{TimerKey: biz.TimerKey{TenantID: k.TenantID, Owner: k.Owner, Key: biz.Key{
		Kind: "delay", Name: k.Name,
	}}, FireID: idgen.New(), FireAt: new(c.clock.Now()), ScheduledAt: new(c.clock.Now()), Version: 2, State: biz.Pending}
	return NewInternalService(nil, c, c.clock, c), c, ctx
}

func TestGetCronAndTimer(t *testing.T) {
	s, c, ctx := newCalendarRPC(t)
	k := &schedulerv1.GetCronRequest{TenantId: c.plan.TenantID.String(), Key: c.plan.Name}
	_, err := s.GetCron(t.Context(), k)
	require.Error(t, err)
	p, err := s.GetCron(ctx, k)
	require.NoError(t, err)
	require.True(t, p.GetActive())
	require.Equal(t, schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST, p.GetMisfirePolicy())
	c.plan.Pending = &biz.Snapshot{ID: idgen.New(), Revision: 2, FireAt: c.clock.Now()}
	c.plan.Policy, c.plan.State = biz.Skip, biz.Blocked
	c.plan.Fault = "CALENDAR_INVALID"
	p, err = s.GetCron(ctx, k)
	require.NoError(t, err)
	require.False(t, p.GetActive())
	require.Equal(t, schedulerv1.CronState_CRON_STATE_BLOCKED, p.GetState())
	require.Equal(t, c.plan.Pending.ID.String(), p.GetPendingId())
	require.Equal(t, c.plan.Fault, p.GetFault())
	require.Equal(t, schedulerv1.MisfirePolicy_MISFIRE_POLICY_SKIP, p.GetMisfirePolicy())
	c.plan.State = biz.Disabled
	p, err = s.GetCron(ctx, k)
	require.NoError(t, err)
	require.Equal(t, schedulerv1.CronState_CRON_STATE_DISABLED, p.GetState())
	ref := &schedulerv1.GetTimerRequest{TenantId: k.GetTenantId(), Key: k.GetKey(), Kind: c.timer.Kind}
	for _, state := range []biz.State{biz.Pending, biz.Fired, biz.Canceled} {
		c.timer.State = state
		proof, err := s.GetTimer(ctx, ref)
		require.NoError(t, err)
		require.Equal(t, c.timer.Name, proof.GetKey())
		require.Equal(t, c.timer.Kind, proof.GetKind())
		require.Equal(t, c.timer.Owner, proof.GetOwner())
		require.Equal(t, state == biz.Canceled, proof.GetFireId() == "")
		require.Equal(t, state == biz.Canceled, proof.GetScheduleTime() == nil)
	}
	c.err = biz.ErrUnavailable
	_, err = s.GetTimer(ctx, ref)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	_, err = s.GetCron(ctx, k)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Equal(t, "error", c.result)
	ref.TenantId = "invalid"
	_, err = s.GetTimer(ctx, ref)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
}

func TestMutations(t *testing.T) {
	s, c, ctx := newCalendarRPC(t)
	req := &schedulerv1.UpsertCronRequest{
		TenantId: c.plan.TenantID.String(), Key: c.plan.Name, TimeZone: "UTC", Expression: "* * * * *",
		StartTime: timestamppb.New(c.clock.Now()), RequestId: uuid.NewString(),
		Revision: 3, MisfirePolicy: schedulerv1.MisfirePolicy_MISFIRE_POLICY_SKIP,
	}
	for idx, result := range []biz.Outcome{biz.Created, biz.Replaced, biz.Unchanged, biz.Superseded} {
		c.next = biz.CronResult{Outcome: result, Revision: 3, Active: true, NextAt: new(c.clock.Now())}
		out, err := s.UpsertCron(ctx, req)
		require.NoError(t, err)
		require.EqualValues(t, idx+1, out.GetOutcome())
		require.Equal(t, "rule", c.change.Owner)
		require.Equal(t, req.GetRequestId(), c.change.RequestID.String())
		require.Equal(t, biz.Skip, c.change.Policy)
		require.Equal(t, c.clock.Now(), out.GetNextFireTime().AsTime())
	}
	cancel := &schedulerv1.DisableCronRequest{TenantId: req.GetTenantId(), Key: req.GetKey(), MaxRevision: 3}
	for i, result := range []biz.Outcome{biz.KeptNewer, biz.DisableSucceeded} {
		c.next.Outcome = result
		out, err := s.DisableCron(ctx, cancel)
		require.NoError(t, err)
		require.EqualValues(t, 5+i, out.GetOutcome())
		require.True(t, c.change.Disable)
		require.Equal(t, uuid.Nil, c.change.RequestID)
	}
	req.MisfirePolicy = schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST
	req.RequestId = uuid.Nil.String()
	_, err := s.UpsertCron(ctx, req)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	c.clock.Advance(time.Second)
	req.StartTime = nil
	_, err = s.UpsertCron(ctx, req)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	req.StartTime = timestamppb.New(c.clock.Now())
	req.MisfirePolicy = 0
	_, err = s.UpsertCron(ctx, req)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	cancel.RequestId = "invalid"
	_, err = s.DisableCron(ctx, cancel)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
}

func TestOccurrenceResponse(t *testing.T) {
	s, c, ctx := newCalendarRPC(t)
	req := &schedulerv1.ListCronOccurrencesRequest{TenantId: c.plan.TenantID.String(), Key: c.plan.Name}
	at := c.clock.Now()
	id := idgen.New()
	c.page = biz.CronPage{
		ThroughSeq: 12, NextToken: "more", Missing: []biz.Missing{{Start: 7, End: 9}},
		Rows: []biz.Occurrence{{Seq: 1, ID: id, DecidedAt: at, FireAt: at, ScheduledAt: at, PublishedAt: at, Offset: 20700}},
	}
	for i, reason := range []biz.GapReason{biz.Skipped, biz.Coalesced, biz.Expired, biz.GapReplaced, biz.GapDisabled} {
		c.page.Rows = append(c.page.Rows, biz.Occurrence{
			Seq: int64(i + 2), Reason: reason, DecidedAt: at, From: at.Add(-time.Hour), To: at,
		})
	}
	res, err := s.ListCronOccurrences(ctx, req)
	require.NoError(t, err)
	require.Len(t, res.GetOccurrences(), 6)
	pub := res.GetOccurrences()[0].GetPublished()
	require.Equal(t, id.String(), pub.GetOccurrenceId())
	require.EqualValues(t, 20700, pub.GetUtcOffsetSeconds())
	for i, gap := range res.GetOccurrences()[1:] {
		require.Equal(t, schedulerv1.CronOccurrence_KIND_GAP, gap.GetKind())
		require.EqualValues(t, i+1, gap.GetGap().GetReason())
		require.Nil(t, gap.GetPublished())
	}
	require.Equal(t, "truncated", c.result)
	require.EqualValues(t, 7, res.GetMissingRanges()[0].GetStartSeq())
	require.True(t, res.GetTruncated())
	require.Equal(t, "more", res.GetNextPageToken())
	c.err = biz.ErrUnavailable
	_, err = s.ListCronOccurrences(ctx, req)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Equal(t, "error", c.result)
}

func TestTenantBudgets(t *testing.T) {
	s, c, ctx := newCalendarRPC(t)
	tenant := c.plan.TenantID.String()
	for _, tc := range []struct {
		method string
		n      int
	}{
		{"upsert", 5}, {"disable", 10}, {"query", 100}, {"history", 20},
	} {
		for range tc.n {
			_, err := s.scope(ctx, tenant, c.plan.Name, tc.method)
			require.NoError(t, err)
		}
		_, err := s.scope(ctx, tenant, c.plan.Name, tc.method)
		require.True(t, errorx.IsReason(err, errorx.ReasonRateLimited))
		_, err = s.scope(ctx, idgen.NewString(), c.plan.Name, tc.method)
		require.NoError(t, err)
	}
	c.clock.Advance(time.Second)
	_, err := s.scope(ctx, tenant, c.plan.Name, "upsert")
	require.NoError(t, err)
	for range cap(s.queries) {
		require.NoError(t, s.acquire(ctx))
	}
	expired, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, s.acquire(expired), context.Canceled)
	for range cap(s.queries) {
		s.release()
	}
}
