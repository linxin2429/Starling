package workflow

import (
	"context"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

type schedule struct {
	*testStore
	Scheduler
	c        Cron
	cronPage CronPage
	o        Occurrence
	page     ReadPage
	status   string
	blocked  bool
	values   []AggregateValue
	readErr  error
}

func (s *schedule) ClaimCron(context.Context, string) (Cron, bool, error) { return s.c, true, nil }
func (s *schedule) Install(context.Context, Cron) (time.Time, error)      { return s.c.Start, nil }
func (s *schedule) Installed(context.Context, Cron, time.Time) error {
	s.c.Installed = true
	return nil
}
func (s *schedule) Occurrences(context.Context, Cron) (CronPage, error) { return s.cronPage, nil }
func (s *schedule) RecordOccurrences(_ context.Context, _ Cron, p CronPage) error {
	s.blocked = p.Missing
	return nil
}

func (s *schedule) ClaimOccurrence(context.Context, string) (Occurrence, bool, error) {
	return s.o, true, nil
}

func (s *schedule) Read(context.Context, Occurrence) ([]AggregateValue, error) {
	return s.values, s.readErr
}

func (s *schedule) SavePage(_ context.Context, _ Occurrence, p ReadPage) error {
	s.page = p
	return nil
}

func (s *schedule) CompleteOccurrence(_ context.Context, _ Occurrence, status, _ string) error {
	s.status = status
	return nil
}

func (s *schedule) RecomputeTarget(context.Context, RecomputeRequest) (Occurrence, error) {
	return s.o, nil
}

func (s *schedule) StartCorrection(_ context.Context, o Occurrence, _ RecomputeRequest) (string, error) {
	s.o = o
	return o.ID, nil
}

func TestCronClaimsAndGaps(t *testing.T) {
	h := fresh(t)
	ctx := t.Context()
	tenant := h.b.TenantID
	s := &schedule{testStore: h.s, c: Cron{
		Enabled: true, Revision: 2, Sequence: 3, TenantID: tenant,
		Start: h.clk.Now(),
	}}
	h.e.Store = s
	h.e.Scheduler = s
	h.e.Internal = nil
	claimed, err := h.e.TickCron(ctx, tenant)
	require.NoError(t, err)
	require.False(t, claimed)
	h.e.Internal = allow
	claimed, err = h.e.TickCron(ctx, tenant)
	require.NoError(t, err)
	require.True(t, claimed)
	require.True(t, s.c.Installed)
	s.cronPage = CronPage{Through: 2}
	_, err = h.e.TickCron(ctx, tenant)
	require.NoError(t, err)
	require.True(t, s.blocked)
	s.cronPage = CronPage{Through: 5}
	_, err = h.e.TickCron(ctx, tenant)
	require.Error(t, err)
	s.cronPage.Events = []CronEvent{
		{Sequence: 4, Revision: 1, ID: id(), FireAt: s.c.Start},
		{
			Sequence: 5, Revision: 2, Reason: "MISFIRE", GapStart: s.c.Start.Add(time.Minute),
			GapEnd: s.c.Start.Add(time.Hour),
		},
	}
	_, err = h.e.TickCron(ctx, tenant)
	require.NoError(t, err)
	require.False(t, s.blocked)
	s.cronPage.Events[1].Sequence = 6
	_, err = h.e.TickCron(ctx, tenant)
	require.Error(t, err)
}

func aggregateSetup(t *testing.T) (*harness, *schedule) {
	t.Helper()
	h := fresh(t)
	now := h.clk.Now()
	s := &schedule{testStore: h.s, o: Occurrence{
		ScheduleSpec: ScheduleSpec{
			RuleID: h.b.RuleID, BindingID: h.b.BindingID, VersionID: h.b.VersionID,
			Trigger: re.Trigger{Kind: re.Aggregate, Aggregate: re.AggregateSpec{
				PropertyID: "temp",
				MinSamples: 2,
			}},
			ModelVersion: 3,
		},
		TenantID: h.b.TenantID, ID: id(), FireAt: now, Start: now.Add(-time.Hour), End: now,
		Deadline: now.Add(time.Hour),
		Devices:  []string{id()}, Position: 1, PageID: id(),
	}}
	s.values = []AggregateValue{{
		DeviceID: s.o.Devices[0], Quality: "OK", SampleCount: 2,
		Value: re.Value{Type: re.Int, Int: 3}, QueryTime: now,
	}}
	h.e.Store = s
	h.e.Aggregates = s
	h.count = 0
	return h, s
}

func TestControlledAggregateRead(t *testing.T) {
	h, s := aggregateSetup(t)
	ctx := t.Context()
	tick := func() {
		t.Helper()
		claimed, err := h.e.TickOccurrence(ctx, h.b.TenantID)
		require.NoError(t, err)
		require.True(t, claimed)
	}
	s.readErr = errorx.Unavailable("DATA_INGEST_PENDING", "写入确认仍未到达")
	tick()
	require.Equal(t, h.clk.Now().Add(5*time.Second), s.page.DeferUntil)
	require.Empty(t, s.status)
	s.readErr = errorx.FailedPrecondition("DATA_COVERAGE_INCOMPLETE", "覆盖存在缺口")
	tick()
	require.Equal(t, Unknown, s.status)
	s.readErr = nil
	s.values[0].Quality = "EMPTY"
	_, err := h.e.PrepareRead(ctx, s.o)
	require.Error(t, err)
	s.values[0].Quality = "OK"
	tick()
	require.Len(t, s.page.Values, 1)
	s.o.PageID = ""
	s.o.Values = s.page.Values
	tick()
	require.Equal(t, Succeeded, s.status)
	require.True(t, h.s.last.Input.Envelope.Complete)
	require.Equal(t, int64(3), h.s.last.Input.Envelope.Fields["temp"].Value.Int)
	require.Equal(t, 1, h.s.commits)
	h.denied = forbidden()
	tick()
	require.Equal(t, Canceled, s.status)
	h.clk.Advance(time.Hour)
	tick()
	require.Equal(t, Expired, s.status)
	require.Equal(t, 1, h.s.commits)
}

func TestCorrectionNeverTriggers(t *testing.T) {
	h, s := aggregateSetup(t)
	r := RecomputeRequest{
		TenantID: h.b.TenantID, RuleID: h.b.RuleID, BindingID: h.b.BindingID,
		OccurrenceID: s.o.ID, ActorID: id(), Reason: "更正晚到值", RequestID: uuid.NewV4().String(), ExpectedRevision: 1,
		Grant: h.b.Grant,
	}
	_, err := h.e.Recompute(t.Context(), r)
	require.NoError(t, err)
	require.True(t, s.o.Correction)
	require.Equal(t, r.Grant, s.o.Initiator)
	s.values[0].Position = 1
	_, err = observation(s.o, s.values[0])
	require.Error(t, err)
	h.clk.Advance(30 * 24 * time.Hour)
	_, err = h.e.Recompute(t.Context(), r)
	require.Error(t, err)
	require.Zero(t, h.s.commits)
}
