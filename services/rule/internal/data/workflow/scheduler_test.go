package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"uuid"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"

	sv "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type timingClient struct {
	sv.InternalServiceClient
	timer *sv.GetTimerResponse
	cron  *sv.GetCronResponse
	pages map[string]*sv.ListCronOccurrencesResponse
}

func (c *timingClient) ScheduleTimers(
	_ context.Context, r *sv.ScheduleTimersRequest, _ ...grpc.CallOption,
) (*sv.ScheduleTimersResponse, error) {
	return &sv.ScheduleTimersResponse{Results: []*sv.ScheduleResult{{
		Outcome: sv.ScheduleResult_OUTCOME_CREATED, FireId: c.timer.FireId, CurrentVersion: c.timer.CurrentVersion,
	}}}, protovalidate.Validate(r)
}

func (c *timingClient) CancelTimers(
	_ context.Context, r *sv.CancelTimersRequest, _ ...grpc.CallOption,
) (*sv.CancelTimersResponse, error) {
	return &sv.CancelTimersResponse{Results: []*sv.CancelResult{{
		Outcome: sv.CancelResult_OUTCOME_CANCELED, CurrentVersion: c.timer.CurrentVersion,
	}}}, protovalidate.Validate(r)
}

func (c *timingClient) GetTimer(
	_ context.Context, r *sv.GetTimerRequest, _ ...grpc.CallOption,
) (*sv.GetTimerResponse, error) {
	return c.timer, protovalidate.Validate(r)
}

func (c *timingClient) GetCron(
	_ context.Context, r *sv.GetCronRequest, _ ...grpc.CallOption,
) (*sv.GetCronResponse, error) {
	return c.cron, protovalidate.Validate(r)
}

func (c *timingClient) UpsertCron(
	_ context.Context, r *sv.UpsertCronRequest, _ ...grpc.CallOption,
) (*sv.UpsertCronResponse, error) {
	return &sv.UpsertCronResponse{
		Active: true, CurrentRevision: r.Revision,
		NextFireTime: c.cron.NextFireTime,
	}, protovalidate.Validate(r)
}

func (c *timingClient) DisableCron(
	_ context.Context, r *sv.DisableCronRequest, _ ...grpc.CallOption,
) (*sv.DisableCronResponse, error) {
	return &sv.DisableCronResponse{CurrentRevision: r.MaxRevision}, protovalidate.Validate(r)
}

func (c *timingClient) ListCronOccurrences(
	_ context.Context, r *sv.ListCronOccurrencesRequest, _ ...grpc.CallOption,
) (*sv.ListCronOccurrencesResponse, error) {
	return c.pages[r.PageToken], protovalidate.Validate(r)
}

func TestTimerProtocol(t *testing.T) {
	ctx := t.Context()
	w := wf.Wake{TenantID: testID(), WaitView: wf.WaitView{
		ID: testID(), Kind: "wait", Generation: 2,
		FireAt: baseTime(),
	}}
	hash := sha256.Sum256(w.Payload)
	c := &timingClient{timer: &sv.GetTimerResponse{
		Owner: "rule", TenantId: w.TenantID, Key: w.ID, Kind: w.Kind, CurrentVersion: w.Generation,
		FireId: testID(), FireTime: timestamppb.New(w.FireAt), PayloadDigest: hash[:],
		State: sv.TimerState_TIMER_STATE_FIRED,
	}}
	s := Scheduler{Client: c}
	added, err := s.Timers(ctx, []wf.Wake{w}, false)
	require.NoError(t, err)
	require.Equal(t, "CREATED", added[0].Status)
	got, err := s.Timer(ctx, w)
	require.NoError(t, err)
	require.Equal(t, "FIRED", got.Status)
	require.Equal(t, hash, got.PayloadDigest)
	canceled, err := s.Timers(ctx, []wf.Wake{w}, true)
	require.NoError(t, err)
	require.Equal(t, wf.Canceled, canceled[0].Status)
	c.timer.State = sv.TimerState_TIMER_STATE_CANCELED
	_, err = s.Timer(ctx, w)
	require.Error(t, err)
	c.timer.PayloadDigest, c.timer.FireTime, c.timer.FireId = nil, nil, ""
	got, err = s.Timer(ctx, w)
	require.NoError(t, err)
	require.Equal(t, wf.Canceled, got.Status)
	c.timer.TenantId = testID()
	_, err = s.Timer(ctx, w)
	require.Error(t, err)
	_, err = s.Timers(ctx, nil, false)
	require.Error(t, err)
	_, err = s.Timers(ctx, []wf.Wake{w, w}, true)
	require.Error(t, err)
}

func TestCronProtocol(t *testing.T) {
	ctx := t.Context()
	v := wf.Cron{
		TenantID: testID(), ID: testID(), RequestID: uuid.NewV4().String(), Revision: 3, Enabled: true,
		Start: baseTime(),
	}
	v.Trigger.Cron = re.CronSpec{Expression: "*/5 * * * *", TimeZone: "UTC", MisfirePolicy: "SKIP"}
	at := timestamppb.New(v.Start)
	c := &timingClient{cron: &sv.GetCronResponse{
		Owner: "rule", TenantId: v.TenantID, Key: v.ID, CurrentRevision: 3, Active: true, SettledSeq: 2,
		NextFireTime: at,
	}}
	s := Scheduler{Client: c}
	next, err := s.Install(ctx, v)
	require.NoError(t, err)
	require.Equal(t, v.Start, next)
	p := &sv.CronPublished{OccurrenceId: testID(), FireTime: at, ScheduleTime: at, PublishedTime: at}
	g := &sv.CronGap{Reason: sv.CronGap_REASON_SKIPPED, FromTime: at, ToTime: at}
	c.pages = map[string]*sv.ListCronOccurrencesResponse{
		"": {
			TenantId: v.TenantID, Owner: "rule", Key: v.ID, ThroughSeq: 2, NextPageToken: "next",
			Occurrences: []*sv.CronOccurrence{{
				Seq: 1, CronRevision: 3, Kind: sv.CronOccurrence_KIND_PUBLISHED,
				Detail: &sv.CronOccurrence_Published{Published: p}, DecidedTime: at,
			}},
		},
		"next": {
			TenantId: v.TenantID, Owner: "rule", Key: v.ID, ThroughSeq: 2,
			Occurrences: []*sv.CronOccurrence{{
				Seq: 2, CronRevision: 3, Kind: sv.CronOccurrence_KIND_GAP,
				Detail: &sv.CronOccurrence_Gap{Gap: g}, DecidedTime: at,
			}},
		},
	}
	page, err := s.Occurrences(ctx, v)
	require.NoError(t, err)
	require.Len(t, page.Events, 2)
	require.Equal(t, p.OccurrenceId, page.Events[0].ID)
	require.Equal(t, "SKIPPED", page.Events[1].Reason)
	c.pages["next"].ThroughSeq = 3
	_, err = s.Occurrences(ctx, v)
	require.Error(t, err)
	c.pages[""].Truncated = true
	page, err = s.Occurrences(ctx, v)
	require.NoError(t, err)
	require.True(t, page.Missing)
	v.Enabled = false
	_, err = s.Install(ctx, v)
	require.NoError(t, err)
}
