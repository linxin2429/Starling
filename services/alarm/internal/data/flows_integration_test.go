//go:build integration

package data_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func testConcurrency(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	s := f.Signal(p, 1, biz.Raise)
	cmd := f.Command(s.ActionID, "signal", "apply")
	e.Push = nil
	// 同一原动作不同传输请求并发到达，断言提交唯一性，不设吞吐或延迟目标。
	var group errgroup.Group
	results := make([]biz.Result, 100)
	for i := range results {
		c := cmd
		if i%2 == 1 {
			c = f.Command(s.ActionID, "signal", "apply")
		}
		group.Go(func() error {
			row, err := e.Apply(ctx, c, s)
			results[i] = row
			return err
		})
	}
	testutil.OK(t, group.Wait())
	for i := range results {
		require.Equal(t, results[0].AlarmID, results[i].AlarmID)
		require.Equal(t, biz.Applied, results[i].Outcome)
	}
	f.Drain(t)
	alarm, err := e.Alarm(ctx, f.Command(results[0].AlarmID, "alarm", "read"))
	testutil.OK(t, err)
	require.Equal(t, int64(1), alarm.HitCount)
	require.Len(t, notices(t, f, r), 1)
	s.Kind = biz.Clear
	_, err = e.Apply(ctx, f.Command(s.ActionID, "signal", "apply"), s)
	require.ErrorIs(t, err, biz.ErrSignal)
	other := f.Signal(p, 1, biz.Clear)
	_, err = e.Apply(ctx, f.Command(other.ActionID, "signal", "apply"), other)
	require.ErrorIs(t, err, biz.ErrSignal)
}

func testGap(t *testing.T, pg *pkgtest.Postgres) {
	f, _ := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	first, second, third := f.Signal(p, 1, biz.Raise), f.Signal(p, 2, biz.Raise), f.Signal(p, 3, biz.Clear)
	f.Signals[1] = biz.Recovery{Signal: first, RequestID: uuid.NewV4().String()}
	f.Signals[2] = biz.Recovery{Signal: second, RequestID: uuid.NewV4().String(), Skipped: true}
	require.Equal(t, biz.Buffered, f.Apply(t, third).Outcome)
	f.Clock.Advance(e.Config.GapTimeout)
	f.Drain(t)
	query := f.Command("", "alarm", "read")
	for _, id := range []string{first.ActionID, second.ActionID, third.ActionID} {
		rec, err := e.SignalResult(ctx, p.TenantID, id)
		testutil.OK(t, err)
		require.NotEqual(t, biz.Buffered, rec.Outcome)
		if id == first.ActionID {
			query.ID = rec.AlarmID
		}
	}
	got, err := e.Alarm(ctx, query)
	testutil.OK(t, err)
	require.Equal(t, biz.Cleared, got.State)
	require.Equal(t, int64(1), got.HitCount)
	f.Limited = true
	list := listing.Query{Page: listing.Page{Limit: 10}}
	_, err = e.Alarms(ctx, query, list, nil, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	view, err := e.Alarms(ctx, query, list, []string{f.Device}, false)
	testutil.OK(t, err)
	require.Len(t, view.Rows, 1)
	f.Denied = true
	_, err = e.Alarm(ctx, query)
	require.ErrorIs(t, err, biz.ErrNotFound)
}

func testHandoff(t *testing.T, pg *pkgtest.Postgres) {
	f, _ := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	alarm := f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	prev := f.Signal(p, 2, biz.Raise)
	f.Signals[2] = biz.Recovery{Signal: prev, RequestID: uuid.NewV4().String()}
	f.FencesList = []biz.Fence{{Final: 2, Compatible: true, Object: prev.Object}}
	p = f.Publish(t, p)
	f.Clock.Advance(2 * time.Second)
	f.Drain(t)
	p, err := e.GetConfig(ctx, f.Command(p.ID, "policy", "read"), biz.Policy)
	testutil.OK(t, err)
	require.Equal(t, int64(2), p.Active)
	cleared := f.Apply(t, f.Signal(p, 1, biz.Clear))
	require.Equal(t, alarm.AlarmID, cleared.AlarmID)
	current, err := e.Alarm(ctx, f.Command(alarm.AlarmID, "alarm", "read"))
	testutil.OK(t, err)
	require.Equal(t, int64(2), current.HitCount)
	require.Equal(t, int64(1), current.OpeningRevision)
	require.Equal(t, int64(2), current.LastSignalRevision)
	require.Equal(t, biz.Cleared, current.State)
	next := f.Apply(t, f.Signal(p, 2, biz.Raise))
	require.NotEqual(t, current.ID, next.AlarmID)
	_, err = e.Publish(ctx, f.Command(p.ID, "policy", "disable"), biz.Publication{Kind: biz.Policy, Disable: true, Expected: p.Revision})
	testutil.OK(t, err)
	f.Drain(t)
	current, err = e.Alarm(ctx, f.Command(next.AlarmID, "alarm", "read"))
	testutil.OK(t, err)
	require.True(t, current.ReviewRequired)
	require.Equal(t, biz.Firing, current.State)
}

func notices(t *testing.T, f *testutil.Fixture, r *data.Repository) []biz.Notification {
	t.Helper()
	var out []biz.Notification
	err := r.InTx(t.Context(), f.User.TenantID, func(ctx context.Context) error {
		var ids []string
		if err := r.App.Conn(ctx).Raw("SELECT id FROM alarm_notification WHERE tenant_id=? ORDER BY created_at,id", f.User.TenantID).Scan(&ids).Error; err != nil {
			return err
		}
		for _, id := range ids {
			n, err := r.Notification(ctx, id, biz.Unlocked)
			if err != nil {
				return err
			}
			out = append(out, n)
		}
		return nil
	})
	testutil.OK(t, err)
	return out
}

func proof(timer biz.Timer) biz.Proof {
	return biz.Proof{
		TenantID: timer.TenantID, Key: timer.Key, Kind: timer.Kind, Version: timer.Version, FireID: timer.FireID,
		FireAt: timer.FireAt, State: biz.Fired, PayloadDigest: sha256.Sum256(nil),
	}
}

func testStorm(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	d := f.Definition()
	d.Spec.DeviceIDs = nil
	d.Storm = &biz.Storm{Window: 10 * time.Second, Threshold: 2}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	ids := make([]string, 0, 3)
	for range 3 {
		signal := f.Signal(p, 1, biz.Raise)
		signal.Object.DeviceID = idgen.NewString()
		ids = append(ids, f.Apply(t, signal).AlarmID)
	}
	f.Drain(t)
	require.Empty(t, notices(t, f, r))
	require.Len(t, f.Schedules, 1)
	f.Clock.Advance(10 * time.Second)
	for idx := range f.Schedules {
		timer := f.Schedules[idx]
		for range 2 {
			err := r.Consume(ctx, p.TenantID, "alarm-timer", timer.FireID, func(ctx context.Context) error { return e.Fire(ctx, proof(timer)) })
			testutil.OK(t, err)
		}
	}
	f.Drain(t)
	group := notices(t, f, r)
	require.Len(t, group, 1)
	n := group[0]
	require.Equal(t, int64(3), n.Count)
	auth := biz.Authorization{TenantID: p.TenantID, ID: n.ID, ActionID: n.ActionID, RouteID: n.Route.ID, Revision: n.Route.Revision, Digest: n.Digest}
	valid, _, err := e.CheckAuthorization(ctx, auth)
	testutil.OK(t, err)
	require.True(t, valid)
	receipt, err := f.Receipt(ctx, n, "")
	testutil.OK(t, err)
	receipt.Digest = []byte{1}
	receipt.State, receipt.Retryable = "FAILED", 1
	for range 2 {
		testutil.OK(t, e.Delivery(ctx, p.TenantID, receipt))
	}
	retried, err := e.Retry(ctx, f.Command(n.ID, "notification", "retry"), 1)
	testutil.OK(t, err)
	require.Equal(t, int64(2), retried.Revision)
	require.Equal(t, "DELIVERED", notices(t, f, r)[0].Delivery.State)
	f.Clock.Advance(time.Minute)
	f.Denied = true
	valid, _, err = e.CheckAuthorization(ctx, auth)
	testutil.OK(t, err)
	require.False(t, valid)
	f.Drain(t)
	for _, id := range ids {
		cmd := f.Command(id, "alarm", "read")
		i, err := e.Alarm(ctx, cmd)
		testutil.OK(t, err)
		require.True(t, i.ReviewRequired)
		q := biz.Query{Start: f.Clock.Now().Add(-time.Hour), End: f.Clock.Now(), AlarmID: id}
		rows, err := e.History(ctx, cmd, q, biz.RecordCursor{}, 10)
		testutil.OK(t, err)
		var deliveries int
		for idx := range rows {
			if rows[idx].Change == "DELIVERY" {
				deliveries++
			}
		}
		require.Equal(t, 2, deliveries)
	}
}

func testEscalation(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	d := f.Definition()
	d.Escalations = []biz.Escalation{{Offset: 30 * time.Second, Route: d.Route}, {Offset: time.Minute, Route: d.Route}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	result := f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	first := f.Schedules[result.AlarmID]
	require.Equal(t, biz.Registered, first.State)
	f.Clock.Advance(30 * time.Second)
	for range 2 {
		testutil.OK(t, e.Fire(ctx, proof(first)))
	}
	f.Drain(t)
	next := f.Schedules[result.AlarmID]
	require.Equal(t, int64(2), next.Version)
	require.Len(t, notices(t, f, r), 2)
	cmd := f.Command(result.AlarmID, "alarm", "ack")
	i, err := e.Alarm(ctx, cmd)
	testutil.OK(t, err)
	require.Equal(t, int32(1), i.Stage)
	_, err = e.Handle(ctx, cmd, biz.Operation{Kind: biz.Accepted, Expected: i.Revision}, "")
	testutil.OK(t, err)
	f.Drain(t)
	f.Clock.Advance(30 * time.Second)
	testutil.OK(t, e.Fire(ctx, proof(next)))
	f.Drain(t)
	require.Equal(t, biz.Canceled, f.Schedules[result.AlarmID].State)
	require.Len(t, notices(t, f, r), 2)
}

// 逾期缺口只允许按原始审计引用重新核实。即使原动作到达也不能自行解除隔离。
func testManualGap(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	ctx, e := f.Context(t), f.Engine
	e.Config.ManualAfter = 2 * time.Second
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	other := f.Create(t, biz.Policy, f.Definition())
	s := f.Signal(p, 2, biz.Clear)
	require.Equal(t, biz.Buffered, f.Apply(t, s).Outcome)
	_, err := e.Reconcile(ctx, f.Command(p.ID, "policy", "reconcile"), s.ActionID)
	require.ErrorIs(t, err, biz.ErrNotFound)
	f.Clock.Advance(4 * time.Second)
	work, err := e.Claim(ctx)
	testutil.OK(t, err)
	for idx := range work {
		w := work[idx]
		err := e.Process(ctx, w)
		if w.Kind == biz.Gap {
			require.ErrorIs(t, err, biz.ErrHistory)
		} else {
			testutil.OK(t, err)
		}
	}
	result, err := e.SignalResult(ctx, p.TenantID, s.ActionID)
	testutil.OK(t, err)
	require.True(t, result.Review)
	first := f.Signal(p, 1, biz.Raise)
	late := f.Apply(t, first)
	require.Equal(t, biz.Buffered, late.Outcome)
	require.True(t, late.Review)
	f.Clock.Advance(10 * time.Second)
	f.Drain(t)
	require.Empty(t, notices(t, f, r))
	_, err = e.Reconcile(ctx, f.Command(other.ID, "policy", "reconcile"), s.ActionID)
	require.ErrorIs(t, err, biz.ErrNotFound)
	c := f.Command(p.ID, "policy", "reconcile")
	for range 2 {
		ok, err := e.Reconcile(ctx, c, s.ActionID)
		testutil.OK(t, err)
		require.True(t, ok)
	}
	f.Drain(t)
	applied, err := e.SignalResult(ctx, p.TenantID, s.ActionID)
	testutil.OK(t, err)
	require.False(t, applied.Review)
	require.Equal(t, biz.Applied, applied.Outcome)
	_, err = e.Reconcile(ctx, f.Command(p.ID, "policy", "reconcile"), s.ActionID)
	require.ErrorIs(t, err, biz.ErrNotFound)
}
