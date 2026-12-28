package client

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

type cronRPC struct {
	schedulerv1.InternalServiceClient
	schedule               rollup.Schedule
	remote                 *schedulerv1.GetCronResponse
	page                   *schedulerv1.ListCronOccurrencesResponse
	upsert                 *schedulerv1.UpsertCronRequest
	disable                *schedulerv1.DisableCronRequest
	list                   *schedulerv1.ListCronOccurrencesRequest
	reads, writes          int
	loseResponse, conflict bool
	readErr, listErr       error
}

func newCronRPC() *cronRPC {
	tenant := idgen.New()
	s := rollup.Schedule{
		TenantID: tenant, ID: idgen.New(), RequestID: uuid.New(), Revision: 3, DesiredEnabled: true,
		Minute: rollup.Minute(tenant), StartTime: time.Date(2026, 9, 30, 1, 0, 0, 0, time.UTC),
	}
	return &cronRPC{
		schedule: s,
		remote: &schedulerv1.GetCronResponse{
			Owner: "data", TenantId: tenant.String(), Key: s.ID.String(), CurrentRevision: s.Revision,
			State: schedulerv1.CronState_CRON_STATE_ACTIVE, Active: true, Expression: s.Expression(),
			TimeZone: "UTC", TzdbVersion: "UTC", MisfirePolicy: schedulerv1.MisfirePolicy_MISFIRE_POLICY_LATEST,
			StartTime: timestamppb.New(s.StartTime),
		},
	}
}

func (f *cronRPC) GetCron(_ context.Context, in *schedulerv1.GetCronRequest, _ ...grpc.CallOption) (
	*schedulerv1.GetCronResponse, error,
) {
	f.reads++
	if err := protovalidate.Validate(in); err != nil {
		return nil, err
	}
	if f.remote == nil {
		return nil, status.Error(codes.NotFound, "missing")
	}
	return f.remote, f.readErr
}

func (f *cronRPC) UpsertCron(_ context.Context, in *schedulerv1.UpsertCronRequest, _ ...grpc.CallOption) (
	*schedulerv1.UpsertCronResponse, error,
) {
	f.upsert = in
	f.writes++
	if err := protovalidate.Validate(in); err != nil {
		return nil, err
	}
	f.remote = &schedulerv1.GetCronResponse{
		TenantId: in.TenantId, Owner: "data", Key: in.Key, CurrentRevision: in.Revision,
		Active: true, State: schedulerv1.CronState_CRON_STATE_ACTIVE, Expression: in.Expression,
		TimeZone: in.TimeZone, TzdbVersion: "UTC", MisfirePolicy: in.MisfirePolicy, StartTime: in.StartTime,
	}
	if f.loseResponse {
		return nil, status.Error(codes.DeadlineExceeded, "unknown")
	}
	return &schedulerv1.UpsertCronResponse{Active: !f.conflict, CurrentRevision: in.Revision}, nil
}

func (f *cronRPC) DisableCron(_ context.Context, in *schedulerv1.DisableCronRequest, _ ...grpc.CallOption) (
	*schedulerv1.DisableCronResponse, error,
) {
	f.disable = in
	f.writes++
	if err := protovalidate.Validate(in); err != nil {
		return nil, err
	}
	f.remote.Active, f.remote.State = false, schedulerv1.CronState_CRON_STATE_DISABLED
	if f.loseResponse {
		return nil, status.Error(codes.DeadlineExceeded, "unknown")
	}
	return &schedulerv1.DisableCronResponse{CurrentRevision: in.MaxRevision, Active: f.conflict}, nil
}

func (f *cronRPC) ListCronOccurrences(_ context.Context, in *schedulerv1.ListCronOccurrencesRequest,
	_ ...grpc.CallOption,
) (*schedulerv1.ListCronOccurrencesResponse, error) {
	f.list = in
	if err := protovalidate.Validate(in); err != nil {
		return nil, err
	}
	return f.page, f.listErr
}

func TestCronRegistration(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newCronRPC()
	client := Cron{RPC: f}
	f.remote = nil
	_, err := client.Sync(ctx, f.schedule)
	require.NoError(t, err)
	require.Equal(t, 2, f.reads)
	require.Equal(t, 1, f.writes)
	require.Equal(t, f.schedule.RequestID.String(), f.upsert.RequestId)
	require.Equal(t, f.schedule.TenantID.String(), f.upsert.TenantId)
	require.Equal(t, f.schedule.Expression(), f.upsert.Expression)
	require.Equal(t, "UTC", f.upsert.TzdbVersion)
	require.Empty(t, f.upsert.Payload)
	f.schedule.WakeSeq = 1
	result, err := client.Sync(ctx, f.schedule)
	require.NoError(t, err)
	require.True(t, result.More)
	require.Equal(t, 1, f.writes)
	f.schedule.WakeSeq, f.schedule.DesiredEnabled, f.schedule.RequestID = 0, false, uuid.New()
	result, err = client.Sync(ctx, f.schedule)
	require.NoError(t, err)
	require.False(t, result.More)
	require.Equal(t, 2, f.writes)
	require.Equal(t, f.schedule.RequestID.String(), f.disable.RequestId)
	require.Equal(t, f.schedule.Revision, f.disable.MaxRevision)
	require.Equal(t, f.schedule.ID.String(), f.disable.Key)
	_, err = client.Sync(ctx, f.schedule)
	require.NoError(t, err)
	require.Equal(t, 2, f.writes)
}

func TestCronUnknownReconcilesBeforeReissue(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{true, false} {
		for _, fail := range []bool{false, true} {
			f := newCronRPC()
			if enabled {
				f.remote = nil
			}
			f.schedule.DesiredEnabled = enabled
			f.loseResponse, f.conflict = fail, !fail
			client := Cron{RPC: f}
			_, err := client.Sync(t.Context(), f.schedule)
			if !fail {
				require.ErrorIs(t, err, rollup.ErrConflict)
				continue
			}
			require.ErrorIs(t, err, biz.ErrUnavailable)
			_, err = client.Sync(t.Context(), f.schedule)
			require.NoError(t, err)
			require.Equal(t, 1, f.writes)
		}
	}
}

func TestCronRemoteEvidence(t *testing.T) {
	t.Parallel()
	for _, mutate := range []func(*schedulerv1.GetCronResponse){
		func(r *schedulerv1.GetCronResponse) { r.Owner = "rule" },
		func(r *schedulerv1.GetCronResponse) { r.Key = idgen.NewString() },
		func(r *schedulerv1.GetCronResponse) { r.TenantId = idgen.NewString() },
		func(r *schedulerv1.GetCronResponse) { r.CurrentRevision++ },
		func(r *schedulerv1.GetCronResponse) { r.SettledSeq++ },
		func(r *schedulerv1.GetCronResponse) { r.TzdbVersion = "" },
		func(r *schedulerv1.GetCronResponse) { r.TimeZone = "Local" },
		func(r *schedulerv1.GetCronResponse) { r.Expression += " " },
		func(r *schedulerv1.GetCronResponse) { r.Active = false },
		func(r *schedulerv1.GetCronResponse) { r.StartTime = nil },
		func(r *schedulerv1.GetCronResponse) { r.MisfirePolicy = schedulerv1.MisfirePolicy_MISFIRE_POLICY_SKIP },
	} {
		f := newCronRPC()
		mutate(f.remote)
		_, err := (Cron{RPC: f}).Sync(t.Context(), f.schedule)
		require.ErrorIs(t, err, rollup.ErrConflict)
		require.Zero(t, f.writes)
	}
	f := newCronRPC()
	f.readErr = status.Error(codes.Unavailable, "read")
	_, err := (Cron{RPC: f}).Sync(t.Context(), f.schedule)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Zero(t, f.writes)
}

func pageFixture() *cronRPC {
	f := newCronRPC()
	s := &f.schedule
	s.SettledSeq = 2
	f.remote.SettledSeq, f.remote.LastSeq = 6, 6
	at := s.StartTime.Add(time.Duration(s.Minute) * time.Minute)
	t0, t1 := timestamppb.New(at), timestamppb.New(at.Add(time.Hour))
	published := &schedulerv1.CronPublished{
		OccurrenceId: idgen.NewString(), FireTime: t0, ScheduleTime: timestamppb.New(s.StartTime), PublishedTime: t0,
	}
	gap := &schedulerv1.CronGap{
		FromTime: t1, ToTime: timestamppb.New(at.Add(2 * time.Hour)), Reason: schedulerv1.CronGap_REASON_COALESCED,
	}
	f.page = &schedulerv1.ListCronOccurrencesResponse{
		Owner: "data", Key: s.ID.String(), TenantId: s.TenantID.String(), ThroughSeq: 6,
		Truncated: true, MissingRanges: []*schedulerv1.MissingRange{{StartSeq: 3, EndSeq: 4}},
		Occurrences: []*schedulerv1.CronOccurrence{
			{
				Seq: 5, CronRevision: s.Revision, Kind: schedulerv1.CronOccurrence_KIND_PUBLISHED, TzdbVersion: "UTC",
				DecidedTime: t0, Detail: &schedulerv1.CronOccurrence_Published{Published: published},
			},
			{
				Seq: 6, CronRevision: s.Revision, Kind: schedulerv1.CronOccurrence_KIND_GAP, TzdbVersion: "UTC",
				DecidedTime: t1, Detail: &schedulerv1.CronOccurrence_Gap{Gap: gap},
			},
		},
	}
	return f
}

func TestCronSettlesThroughDisable(t *testing.T) {
	t.Parallel()
	f := pageFixture()
	c := Cron{RPC: f}
	ctx := t.Context()
	f.schedule.DesiredEnabled = false
	f.remote.LastSeq++
	sync, err := c.Sync(ctx, f.schedule)
	require.NoError(t, err)
	require.True(t, sync.More)
	require.Equal(t, 1, f.writes)
	require.NotNil(t, f.disable)
	require.Equal(t, f.schedule.TenantID.String(), f.list.TenantId)
	require.Equal(t, f.schedule.ID.String(), f.list.Key)
	require.EqualValues(t, 2, f.list.AfterSeq)
	require.EqualValues(t, 100, f.list.PageSize)
	require.Empty(t, f.list.PageToken)
	require.Len(t, sync.Occurrences, 3)
	require.EqualValues(t, 4, sync.Occurrences[0].MissingEnd)
	require.Equal(t, f.page.Occurrences[0].GetPublished().OccurrenceId, sync.Occurrences[1].FireID.String())
	require.True(t, sync.Occurrences[2].GapEnd.After(sync.Occurrences[2].FireTime))
	seq, err := f.schedule.Verify(sync, f.schedule.StartTime.Add(3*time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 6, seq)
	f.schedule.SettledSeq = seq
	sync, err = c.Sync(ctx, f.schedule)
	require.NoError(t, err)
	require.Empty(t, sync.Occurrences)
	require.True(t, sync.More)
	f.remote.SettledSeq++
	f.page.Truncated, f.page.MissingRanges = false, nil
	f.page.ThroughSeq = f.remote.SettledSeq
	f.page.Occurrences = f.page.Occurrences[:1]
	f.page.Occurrences[0].Seq = f.remote.SettledSeq
	sync, err = c.Sync(ctx, f.schedule)
	require.NoError(t, err)
	require.False(t, sync.More)
	require.EqualValues(t, 6, f.list.AfterSeq)
	require.Len(t, sync.Occurrences, 1)
	require.EqualValues(t, 7, sync.Occurrences[0].Seq)
	require.Equal(t, 1, f.writes)
}

func TestCronIncompletePage(t *testing.T) {
	t.Parallel()
	f := pageFixture()
	f.page.NextPageToken = "cursor"
	f.page.ThroughSeq++
	c := Cron{RPC: f}
	sync, err := c.Sync(t.Context(), f.schedule)
	require.NoError(t, err)
	require.True(t, sync.More)
	f.listErr = status.Error(codes.Unavailable, "read")
	_, err = c.Sync(t.Context(), f.schedule)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestCronRejectsInconsistentPage(t *testing.T) {
	t.Parallel()
	type page = schedulerv1.ListCronOccurrencesResponse
	for label, mutate := range map[string]func(*page){
		"tenant":              func(p *page) { p.TenantId = idgen.NewString() },
		"owner":               func(p *page) { p.Owner = "rule" },
		"key":                 func(p *page) { p.Key = idgen.NewString() },
		"through":             func(p *page) { p.ThroughSeq-- },
		"truncation":          func(p *page) { p.Truncated = false },
		"out of order":        func(p *page) { p.Occurrences[0].Seq++ },
		"negative range":      func(p *page) { p.MissingRanges[0].EndSeq = 2 },
		"missing range":       func(p *page) { p.MissingRanges[0].StartSeq++ },
		"cursor":              func(p *page) { p.NextPageToken = "cursor" },
		"unknown occurrence":  func(p *page) { p.Occurrences[0].Kind = 0 },
		"revision":            func(p *page) { p.Occurrences[0].CronRevision = 0 },
		"wrong zone":          func(p *page) { p.Occurrences[0].TzdbVersion = "" },
		"missing decision":    func(p *page) { p.Occurrences[0].DecidedTime = nil },
		"offset":              func(p *page) { p.Occurrences[0].GetPublished().UtcOffsetSeconds = 1 },
		"missing publication": func(p *page) { p.Occurrences[0].Detail = nil },
		"bad publication":     func(p *page) { p.Occurrences[0].GetPublished().OccurrenceId = uuid.NewString() },
		"missing gap":         func(p *page) { p.Occurrences[1].Detail = nil },
		"unknown reason":      func(p *page) { p.Occurrences[1].GetGap().Reason = 5000 },
	} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			f := pageFixture()
			mutate(f.page)
			_, err := (Cron{RPC: f}).Sync(t.Context(), f.schedule)
			require.ErrorIs(t, err, rollup.ErrConflict)
		})
	}
}
