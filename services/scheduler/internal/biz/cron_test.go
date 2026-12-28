package biz

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func testCron(t *testing.T) (*cronexpr.Catalog, *CronSchedule) {
	t.Helper()
	c, err := cronexpr.DefaultCatalog()
	require.NoError(t, err)
	at := time.Date(2026, 11, 1, 2, 0, 0, 0, time.UTC)
	return c, &CronSchedule{
		CronKey: CronKey{TenantID: idgen.New(), Owner: "rule", Name: idgen.NewString()},
		Definition: Definition{
			Revision: 1, Expression: "0 2 1 * *", TimeZone: "UTC", TZDBVersion: "UTC", Policy: Skip,
			StartAt: &at, Payload: []byte{0, 1, 2, 0xff}, TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		},
		ID: idgen.New(), State: Active, ScheduledAt: at.Add(-time.Hour), CursorID: idgen.New(), NextAt: &at,
	}
}

func TestDecisionBounds(t *testing.T) {
	for _, tc := range []struct {
		name    string
		policy  Policy
		delay   time.Duration
		publish bool
		gap     GapReason
	}{
		{"on point", Skip, 0, true, ""},
		{"before minute", Skip, time.Minute - time.Microsecond, true, ""},
		{"whole minute", Skip, time.Minute, false, Skipped},
		{"before day", Latest, 24*time.Hour - time.Microsecond, true, ""},
		{"whole day", Latest, 24 * time.Hour, true, ""},
		{"expired", Latest, 24*time.Hour + time.Microsecond, false, Expired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, p := testCron(t)
			p.Policy = tc.policy
			due := *p.NextAt
			now := due.Add(tc.delay)
			preview := p.preview(c, due)
			require.True(t, preview.covers(p, now))
			w := p.decide(c, preview, now, idgen.V7{})
			require.NotNil(t, w)
			require.EqualValues(t, 1, w.Plan.LastSeq)
			require.Equal(t, due.AddDate(0, 1, 0), *w.Plan.NextAt)
			require.Zero(t, p.LastSeq)
			if tc.publish {
				require.Nil(t, w.Record)
				require.Equal(t, due, w.Plan.Pending.FireAt)
				require.Equal(t, p.ScheduledAt, w.Plan.Pending.ScheduledAt)
				require.Equal(t, p.Payload, w.Plan.Pending.Payload)
				require.Zero(t, w.Plan.SettledSeq)
			} else {
				require.Nil(t, w.Plan.Pending)
				require.Equal(t, tc.gap, w.Record.Reason)
				require.Equal(t, due, w.Record.From)
				require.Equal(t, due.Add(time.Microsecond), w.Record.To)
				require.EqualValues(t, 1, w.Plan.SettledSeq)
			}
		})
	}
}

func TestPreviewFenceAndBlocking(t *testing.T) {
	c, p := testCron(t)
	due := *p.NextAt
	ids := idgen.V7{}
	require.Nil(t, p.decide(c, pointPreview{}, due.Add(-time.Microsecond), ids))
	prev := p.preview(c, due)
	p.Policy = Latest
	newTime := due.AddDate(3, 0, 0)
	w := p.decide(c, prev, newTime, ids)
	require.Equal(t, Coalesced, w.Record.Reason)
	require.Equal(t, newTime, w.Record.To)
	require.Equal(t, newTime, w.Plan.Pending.FireAt)
	require.EqualValues(t, 2, w.Plan.Pending.Seq)
	require.EqualValues(t, 1, w.Plan.SettledSeq)
	require.Nil(t, w.Plan.decide(c, prev, newTime.AddDate(1, 0, 0), ids))
	for _, tc := range []struct {
		reason string
		change func(*CronSchedule) time.Time
	}{
		{"CALENDAR_INVALID", func(x *CronSchedule) time.Time { x.TimeZone = "Local"; return due }},
		{"CALENDAR_INCONSISTENT", func(x *CronSchedule) time.Time { x.NextAt = new(due.Add(time.Hour)); return *x.NextAt }},
		{"CALENDAR_EXHAUSTED", func(_ *CronSchedule) time.Time { return time.Date(9999, 12, 31, 20, 0, 0, 0, time.UTC) }},
		{"SEQUENCE_EXHAUSTED", func(x *CronSchedule) time.Time { x.LastSeq = math.MaxInt64; return due }},
		{"SEQUENCE_EXHAUSTED", func(x *CronSchedule) time.Time { x.LastSeq = math.MaxInt64 - 1; return newTime }},
	} {
		x := *p
		x.Revision++
		got := x.decide(c, prev, tc.change(&x), ids)
		require.Equal(t, Blocked, got.Plan.State)
		require.Equal(t, tc.reason, got.Plan.Fault)
		require.Nil(t, got.Plan.NextAt)
		require.True(t, got.Plan.Held())
		require.True(t, got.UpdateDefinition)
	}
}

func TestRevisionWatermark(t *testing.T) {
	_, base := testCron(t)
	now := *base.NextAt
	request := CronChange{CronKey: base.CronKey, Definition: base.Definition}
	disable := CronChange{CronKey: base.CronKey, Disable: true, Definition: Definition{Revision: 7}}
	ids := idgen.V7{}
	var empty *CronSchedule
	w, outcome, err := empty.change(&disable, time.Time{}, now, ids)
	require.NoError(t, err)
	require.Equal(t, DisableSucceeded, outcome)
	require.False(t, w.Plan.Held())
	require.True(t, w.Create)
	require.Nil(t, w.Plan.StartAt)
	outcome, err = w.Plan.classify(&disable)
	require.NoError(t, err)
	require.Equal(t, Unchanged, outcome)
	request.Revision = 7
	outcome, err = w.Plan.classify(&request)
	require.NoError(t, err)
	require.Equal(t, Superseded, outcome)
	request.Revision++
	w, outcome, err = w.Plan.change(&request, now, now, ids)
	require.NoError(t, err)
	require.Equal(t, Replaced, outcome)
	require.Equal(t, 1, w.CapacityDelta)
	p := w.Plan
	require.Equal(t, base.Payload, p.Payload)
	outcome, err = p.classify(&disable)
	require.NoError(t, err)
	require.Equal(t, KeptNewer, outcome)
	request.TraceParent = ""
	outcome, err = p.classify(&request)
	require.NoError(t, err)
	require.Equal(t, Unchanged, outcome)
	request.Payload = []byte("changed")
	_, err = p.classify(&request)
	require.True(t, errorx.IsReason(err, "CRON_REVISION_CONFLICT"))
	request.Revision++
	_, err = p.classify(&request)
	require.True(t, errorx.IsReason(err, "CRON_REVISION_CONFLICT"))
	disable.Revision = 8
	p.LastSeq = math.MaxInt64
	_, _, err = p.change(&disable, time.Time{}, now, ids)
	require.True(t, errorx.IsReason(err, errorx.ReasonPreconditionFailed))
	p.LastSeq = 0
	w, outcome, err = p.change(&disable, time.Time{}, now, ids)
	require.NoError(t, err)
	require.Equal(t, DisableSucceeded, outcome)
	require.Equal(t, -1, w.CapacityDelta)
	require.Equal(t, GapDisabled, w.Record.Reason)
	require.Equal(t, now.Add(time.Microsecond), w.Record.To)
	require.Equal(t, p.StartAt, w.Plan.StartAt)
	require.Nil(t, w.Plan.Payload)
	_, err = w.Plan.classify(&request)
	require.True(t, errorx.IsReason(err, "CRON_REVISION_CONFLICT"))
}

func TestFrozenPendingAndStaleAck(t *testing.T) {
	c, p := testCron(t)
	ids := idgen.V7{}
	due := *p.NextAt
	p = p.decide(c, pointPreview{}, due, ids).Plan
	snap := p.Pending
	before := p.delivery()
	require.Equal(t, snap.ID, before.FireID)
	require.Equal(t, snap.Seq, before.Version)
	require.Equal(t, snap.Revision, before.CronRevision)
	for _, ack := range []CronAck{
		{ScheduleID: idgen.New(), PendingID: snap.ID, Seq: snap.Seq},
		{ScheduleID: p.ID, PendingID: idgen.New(), Seq: snap.Seq},
		{ScheduleID: p.ID, PendingID: snap.ID, Seq: snap.Seq + 1},
	} {
		require.Nil(t, p.confirm(ack, due))
	}
	later := due.AddDate(0, 1, 0)
	ack := CronAck{ScheduleID: p.ID, PendingID: snap.ID, Seq: snap.Seq}
	for i := range 12 {
		retry := p.confirm(ack, later)
		require.Nil(t, retry.Record)
		require.Equal(t, i+1, retry.Plan.Pending.Attempts)
		require.True(t, retry.Plan.Pending.RetryAt.After(later))
		require.LessOrEqual(t, retry.Plan.Pending.RetryAt.Sub(later), 5*time.Second)
		require.Equal(t, before, retry.Plan.delivery())
		p = retry.Plan
	}
	cancel := CronChange{CronKey: p.CronKey, Disable: true, Definition: Definition{Revision: 2}}
	w, _, err := p.change(&cancel, time.Time{}, later, ids)
	require.NoError(t, err)
	require.EqualValues(t, 2, w.Plan.LastSeq)
	require.Zero(t, w.Plan.SettledSeq)
	require.Zero(t, w.CapacityDelta)
	require.Equal(t, before, w.Plan.delivery())
	ack.Published, ack.At = true, later
	committed := w.Plan.confirm(ack, later)
	require.Equal(t, -1, committed.CapacityDelta)
	require.Equal(t, snap.ID, committed.Record.ID)
	require.Equal(t, snap.Seq, committed.Record.Seq)
	require.EqualValues(t, 2, committed.Plan.SettledSeq)
	require.Nil(t, committed.Plan.Pending)
	require.Nil(t, committed.Plan.confirm(ack, later))
}

func TestSystemCalendarDelivery(t *testing.T) {
	c, p := testCron(t)
	now := *p.NextAt
	for i, owner := range []string{"rule", "alarm", "data", "notify"} {
		req := fixedCalendar(owner, i*5, p.TenantID, now)
		fire := now.Add(time.Duration(i*5) * time.Minute)
		var blank *CronSchedule
		w, _, err := blank.change(&req, fire, now, idgen.V7{})
		require.NoError(t, err)
		require.True(t, w.Plan.System)
		require.False(t, w.Plan.Held())
		late := fire.AddDate(0, 0, 2)
		next := w.Plan.decide(c, pointPreview{}, late, idgen.V7{})
		require.Equal(t, Coalesced, next.Record.Reason)
		event := next.Plan.delivery()
		require.Equal(t, late, event.FireAt)
		require.EqualValues(t, 20261103, event.Version)
		require.EqualValues(t, 0, event.CronRevision)
		require.Equal(t, InspectionKind, event.Key.Kind)
		require.Empty(t, event.Payload)
		require.Error(t, validateChange(&req))
	}
}

// 通过固定种子交错两个持有者的回执、回拨和跨月换版。已定案前缀内不能有未提交或重复流水。
func TestInterleavedCalendarModel(t *testing.T) {
	c, p := testCron(t)
	rnd := rand.New(rand.NewPCG(11, 29))
	ids := idgen.V7{}
	now := *p.NextAt
	p.Expression = "* * * * *"
	final := map[int64]uuid.UUID{}
	var delayed CronAck
	for range 1600 {
		now = now.Add(time.Duration(rnd.IntN(300)-50) * time.Minute)
		var w *CronWrite
		switch rnd.IntN(7) {
		case 0, 1:
			change := CronChange{CronKey: p.CronKey, Definition: Definition{
				Revision: p.Revision + 1, StartAt: new(now), Policy: Latest, TimeZone: "UTC", TZDBVersion: "UTC", Expression: p.Expression,
			}}
			change.Expression = "* * * * *"
			change.Disable = rnd.IntN(4) == 0
			next := now.Truncate(time.Minute)
			if next.Before(now) {
				next = next.Add(time.Minute)
			}
			w, _, _ = p.change(&change, next, now, ids)
		case 2, 3:
			if snap := p.Pending; snap != nil {
				ack := CronAck{ScheduleID: p.ID, PendingID: snap.ID, Seq: snap.Seq, Published: rnd.IntN(2) == 1, At: now}
				w = p.confirm(ack, now)
				delayed = ack
			}
		case 4:
			w = p.confirm(delayed, now)
		default:
			w = p.decide(c, pointPreview{}, now, ids)
		}
		if w == nil {
			continue
		}
		if o := w.Record; o != nil {
			require.NotContains(t, final, o.Seq)
			final[o.Seq] = o.ID
		}
		p = w.Plan
		require.LessOrEqual(t, p.SettledSeq, p.LastSeq)
		unknown := p.LastSeq - int64(len(final))
		if p.Pending == nil {
			require.Zero(t, unknown)
			require.Equal(t, p.LastSeq, p.SettledSeq)
		} else {
			require.EqualValues(t, 1, unknown)
			require.Equal(t, p.Pending.Seq-1, p.SettledSeq)
			require.NotContains(t, final, p.Pending.Seq)
		}
	}
	require.Greater(t, len(final), 200)
}
