package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

type timerFixture struct {
	h           DataTimer
	event       *eventv1.TimerFired
	tenant, key uuid.UUID
	at          time.Time
	saved       rollup.Occurrence
	inspected   time.Time
	cause       error
}

func newTimerFixture(inspect bool) *timerFixture {
	f := &timerFixture{tenant: idgen.New(), key: idgen.New()}
	if inspect {
		f.tenant = uuid.MustParse(audit.PlatformTenantID)
	}
	f.at = time.Date(2026, 10, 15, 2, rollup.Minute(f.tenant), 0, 0, time.UTC)
	f.event = &eventv1.TimerFired{
		FireId: idgen.NewString(), TenantId: f.tenant.String(), Kind: "cron", Key: f.key.String(), Owner: "data",
		Version: 7, CronRevision: 3, OccurrenceSeq: 7,
	}
	f.event.OccurrenceId = f.event.FireId
	if inspect {
		f.at = time.Date(2026, 10, 15, 2, 10, 0, 0, time.UTC)
		f.event.Kind, f.event.Key, f.event.Version = "orphan_check", "orphan_check", 20261015
		f.event.CronRevision, f.event.OccurrenceId, f.event.OccurrenceSeq = 0, "", 0
	}
	f.event.FireTime = timestamppb.New(f.at)
	f.event.ScheduleTime = timestamppb.New(f.at.Add(-time.Hour))
	f.h = DataTimer{
		Clock: clock.NewFake(f.at.Add(time.Minute)),
		Hint: func(_ context.Context, tenant, key uuid.UUID, o rollup.Occurrence) error {
			if tenant != f.tenant || key != f.key {
				return rollup.ErrConflict
			}
			f.saved = o
			return f.cause
		},
		Inspect: func(_ context.Context, at time.Time) error {
			f.inspected = at
			return f.cause
		},
	}
	return f
}

func (f *timerFixture) delivery(t *testing.T) *mq.Delivery {
	t.Helper()
	m, err := mq.NewBuilder("scheduler", f.h.Clock, idgen.V7{}).Build(t.Context(), &mq.Event{
		Subject: mq.TimerSubject("data", f.event.Kind), Type: mq.CETypeTimerFired,
		ID: uuid.MustParse(f.event.FireId), Tenant: f.tenant, Time: f.at, Payload: f.event,
	})
	require.NoError(t, err)
	return &mq.Delivery{Message: mq.Message{Header: m.Header, Subject: m.Subject, Data: m.Data}}
}

func replayTimer(d *mq.Delivery) {
	d.Header.Set(mq.HeaderReplay, "1")
	d.Header.Set(mq.HeaderMsgID, d.ID()+"-r1")
}

func TestDataTimerHintAndReplay(t *testing.T) {
	t.Parallel()
	f := newTimerFixture(false)
	ctx := t.Context()
	d := f.delivery(t)
	require.NoError(t, f.h.Handle(ctx, d))
	require.Equal(t, rollup.Occurrence{
		Seq: 7, Revision: 3, FireID: uuid.MustParse(f.event.FireId), FireTime: f.at,
	}, f.saved)
	replayTimer(d)
	require.NoError(t, f.h.Handle(ctx, d))
	f.cause = biz.ErrUnavailable
	err := f.h.Handle(ctx, d)
	require.ErrorIs(t, err, f.cause)
	require.False(t, mq.IsPermanent(err))
	f.cause = rollup.ErrConflict
	require.True(t, mq.IsPermanent(f.h.Handle(ctx, d)))
	require.Zero(t, f.inspected)
}

func TestDataTimerRejectsInvalidEnvelope(t *testing.T) {
	t.Parallel()
	for label, change := range map[string]func(*mq.Delivery){
		"decode":         func(d *mq.Delivery) { d.Data = []byte{0xff} },
		"subject":        func(d *mq.Delivery) { d.Subject = mq.TimerSubject("rule", "cron") },
		"type":           func(d *mq.Delivery) { d.Header.Set(mq.HeaderType, mq.CETypePropertyReported) },
		"source":         func(d *mq.Delivery) { d.Header.Set(mq.HeaderSource, "/iot/other") },
		"tenant":         func(d *mq.Delivery) { d.Header.Set(mq.HeaderTenant, idgen.NewString()) },
		"id":             func(d *mq.Delivery) { d.Header.Set(mq.HeaderID, idgen.NewString()) },
		"mid":            func(d *mq.Delivery) { d.Header.Set(mq.HeaderMsgID, idgen.NewString()) },
		"duplicate":      func(d *mq.Delivery) { d.Header.Add(mq.HeaderSource, "/iot/scheduler") },
		"case":           func(d *mq.Delivery) { d.Header.Set("Ce-Tenant", idgen.NewString()) },
		"invalid replay": func(d *mq.Delivery) { d.Header.Set(mq.HeaderReplay, "0") },
		"time":           func(d *mq.Delivery) { d.Header.Set(mq.HeaderTime, "invalid") },
	} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			f := newTimerFixture(false)
			d := f.delivery(t)
			change(d)
			err := f.h.Handle(t.Context(), d)
			require.True(t, mq.IsPermanent(err))
			require.ErrorIs(t, err, rollup.ErrConflict)
			require.Zero(t, f.saved)
		})
	}
}

func TestDataTimerRejectsInvalidOccurrence(t *testing.T) {
	t.Parallel()
	for label, change := range map[string]func(*eventv1.TimerFired){
		"owner":         func(e *eventv1.TimerFired) { e.Owner = "rule" },
		"kind":          func(e *eventv1.TimerFired) { e.Kind = "unsupported" },
		"payload":       func(e *eventv1.TimerFired) { e.Payload = []byte{1} },
		"fire ID":       func(e *eventv1.TimerFired) { e.FireId = uuid.NewString() },
		"sequence":      func(e *eventv1.TimerFired) { e.OccurrenceSeq++ },
		"occurrence ID": func(e *eventv1.TimerFired) { e.OccurrenceId = idgen.NewString() },
		"key":           func(e *eventv1.TimerFired) { e.Key = "not-uuid" },
		"revision":      func(e *eventv1.TimerFired) { e.CronRevision = 0 },
		"schedule time": func(e *eventv1.TimerFired) { e.ScheduleTime = nil },
	} {
		t.Run(label, func(t *testing.T) {
			t.Parallel()
			f := newTimerFixture(false)
			change(f.event)
			d := f.delivery(t)
			require.True(t, mq.IsPermanent(f.h.Handle(t.Context(), d)))
			require.Zero(t, f.saved)
		})
	}
	f := newTimerFixture(false)
	f.at = f.at.Add(-time.Minute)
	f.event.FireTime = timestamppb.New(f.at)
	require.True(t, mq.IsPermanent(f.h.Handle(t.Context(), f.delivery(t))))
	f.at = f.at.Add(2*time.Hour + time.Minute)
	f.event.FireTime = timestamppb.New(f.at)
	require.True(t, mq.IsPermanent(f.h.Handle(t.Context(), f.delivery(t))))
}

func TestDataTimerInspection(t *testing.T) {
	t.Parallel()
	f := newTimerFixture(true)
	d := f.delivery(t)
	require.NoError(t, f.h.Handle(t.Context(), d))
	require.Equal(t, f.at, f.inspected)
	require.Zero(t, f.saved)
	f.inspected = time.Time{}
	replayTimer(d)
	require.True(t, mq.IsPermanent(f.h.Handle(t.Context(), d)))
	for _, change := range []func(*eventv1.TimerFired){
		func(e *eventv1.TimerFired) { e.CronRevision = 2 },
		func(e *eventv1.TimerFired) { e.Version++ },
		func(e *eventv1.TimerFired) { e.Key = "cron" },
	} {
		invalid := proto.CloneOf(f.event)
		change(invalid)
		d = f.delivery(t)
		var err error
		d.Data, err = proto.Marshal(invalid)
		require.NoError(t, err)
		require.True(t, mq.IsPermanent(f.h.Handle(t.Context(), d)))
	}
	require.Zero(t, f.inspected)
}
