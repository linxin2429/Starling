package biz_test

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func fixture(t *testing.T) (*testutil.Fixture, biz.Resource) {
	t.Helper()
	f := testutil.New()
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	require.Equal(t, biz.Active, p.Status)
	return f, p
}

func one[T any](t *testing.T, m map[string]T) T {
	t.Helper()
	require.Len(t, m, 1)
	return slices.Collect(maps.Values(m))[0]
}

func TestRollout(t *testing.T) {
	f, p := fixture(t)
	ctx, e := f.Context(t), f.Engine
	s := f.Signal(p, 1, biz.Raise)
	result := f.Apply(t, s)
	f.Drain(t)
	n := one(t, f.Memory.Notices)
	auth := authorization(n)
	ok, valid, err := e.CheckAuthorization(ctx, auth)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, f.Clock.Now().Add(time.Second), valid)
	e.Gate = rollout.Gate{}
	ok, _, err = e.CheckAuthorization(ctx, auth)
	require.NoError(t, err)
	require.False(t, ok)
	replay := f.Apply(t, s)
	require.True(t, replay.Duplicate)
	replay.Duplicate = false
	require.Equal(t, result, replay)
	s.Kind = biz.Clear
	_, err = e.Apply(ctx, f.Command(s.ActionID, "signal", "apply"), s)
	require.ErrorIs(t, err, biz.ErrSignal)
	s = f.Signal(p, 2, biz.Clear)
	_, err = e.Apply(ctx, f.Command(s.ActionID, "signal", "apply"), s)
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = e.CreateTask(ctx, f.Command("", "export", "create"), biz.ExportSpec{})
	require.ErrorIs(t, err, biz.ErrState)
	c := f.Command(p.ID, "policy", "publish")
	req := biz.Publication{Kind: p.Kind, Expected: p.Revision}
	_, err = e.Publish(ctx, c, req)
	require.ErrorIs(t, err, biz.ErrState)
	r, err := f.Receipt(ctx, n, "")
	require.NoError(t, err)
	require.NoError(t, e.Delivery(ctx, n.TenantID, r))
	require.Equal(t, r, one(t, f.Memory.Notices).Delivery)
	req.Disable = true
	stopped, err := e.Publish(ctx, c, req)
	require.NoError(t, err)
	require.Equal(t, biz.Disabled, stopped.Status)
	f.Drain(t)
	require.Equal(t, biz.Disabled, f.Managed[stopped.Desired].State)
	i, err := e.Alarm(ctx, f.Command(result.AlarmID, "alarm", "read"))
	require.NoError(t, err)
	require.True(t, i.ReviewRequired)
}

func authorization(n biz.Notification) biz.Authorization {
	return biz.Authorization{TenantID: n.TenantID, ID: n.ID, ActionID: n.ActionID, RouteID: n.Route.ID, Revision: n.Route.Revision, Digest: n.Digest}
}

func TestOperations(t *testing.T) {
	f, p := fixture(t)
	ctx, e := f.Context(t), f.Engine
	signal := f.Signal(p, 1, biz.Raise)
	c := f.Command(signal.ActionID, "signal", "apply")
	f.Memory.AuditError = errors.New("审计存储故障")
	_, err := e.Apply(ctx, c, signal)
	require.ErrorIs(t, err, f.Memory.AuditError)
	require.Empty(t, f.Memory.Instances)
	require.Empty(t, f.Changes)
	f.Memory.AuditError = nil
	result, err := e.Apply(ctx, c, signal)
	require.NoError(t, err)
	same, err := e.Apply(ctx, c, signal)
	require.NoError(t, err)
	require.True(t, same.Duplicate)
	same.Duplicate = false
	require.Equal(t, result, same)
	c.Digest = []byte("bad")
	_, err = e.Apply(ctx, c, signal)
	require.ErrorIs(t, err, biz.ErrSignal)
	require.Len(t, f.Changes, 1)
	f.Drain(t)
	require.Equal(t, result.AlarmID, f.Apply(t, f.Signal(p, 2, biz.Raise)).AlarmID)
	cmd := f.Command(result.AlarmID, "alarm", "acknowledge")
	op := biz.Operation{Expected: 1, Kind: biz.Accepted}
	_, err = e.Handle(t.Context(), cmd, op, "")
	require.ErrorIs(t, err, biz.ErrDenied)
	ack, err := e.Handle(ctx, cmd, op, "")
	require.NoError(t, err)
	require.Equal(t, biz.Acknowledged, ack.State)
	again, err := e.Handle(ctx, cmd, op, "")
	require.NoError(t, err)
	require.Equal(t, ack.ID, again.ID)
	require.Equal(t, ack.Revision, again.Revision)
	require.Equal(t, ack.AcknowledgedAt, again.AcknowledgedAt)
	cmd = f.Command(result.AlarmID, "alarm", "note")
	op.Kind = biz.Noted
	_, err = e.Handle(ctx, cmd, op, "")
	require.ErrorIs(t, err, biz.ErrInvalid)
	_, err = e.Handle(ctx, cmd, op, "说明")
	require.ErrorIs(t, err, biz.ErrConflict)
	op.Expected = ack.Revision
	noted, err := e.Handle(ctx, cmd, op, "检查压缩机")
	require.NoError(t, err)
	require.Equal(t, biz.Handling, noted.State)
	checkNote(t, f, noted)
	cmd = f.Command(result.AlarmID, "alarm", "clear")
	cleared, err := e.Handle(ctx, cmd, biz.Operation{Expected: noted.Revision, Kind: biz.Resolved, Reason: "现场解除"}, "")
	require.NoError(t, err)
	f.Drain(t)
	require.Equal(t, "MANUAL", cleared.ClearMode)
	require.Equal(t, "AWAIT_EXIT", f.Apply(t, f.Signal(p, 3, biz.Raise)).Reason)
	require.Equal(t, "NO_ACTIVE", f.Apply(t, f.Signal(p, 4, biz.Clear)).Reason)
	next := f.Apply(t, f.Signal(p, 5, biz.Raise))
	require.NotEqual(t, result.AlarmID, next.AlarmID)
	checkChanges(t, f, cleared)
}

func checkNote(t *testing.T, f *testutil.Fixture, i biz.Incident) {
	t.Helper()
	ctx, e := f.Context(t), f.Engine
	f.Clock.Advance(time.Minute)
	now := f.Clock.Now()
	q := biz.Query{Start: now.Add(-time.Hour), End: now.Add(time.Minute), AlarmID: i.ID}
	rows, err := e.History(ctx, f.Command(i.ID, "alarm", "read"), q, biz.RecordCursor{}, 501)
	require.NoError(t, err)
	notes := 0
	for idx := range rows {
		r := rows[idx]
		require.Empty(t, r.NoteCipher)
		if r.Change != biz.Noted {
			continue
		}
		notes++
		cmd := f.Command(r.ID, "note", "read")
		_, body, err := e.Note(ctx, cmd, r.CreatedAt)
		require.NoError(t, err)
		require.Equal(t, "检查压缩机", body)
		_, _, err = e.Note(ctx, cmd, now.Add(time.Hour))
		require.ErrorIs(t, err, biz.ErrHistory)
	}
	require.Equal(t, 1, notes)
}

func checkChanges(t *testing.T, f *testutil.Fixture, closed biz.Incident) {
	t.Helper()
	ctx, e := f.Context(t), f.Engine
	w := biz.ChangeWindow{Limit: 2}
	rows, err := e.InstanceChanges(ctx, f.User.TenantID, w)
	require.NoError(t, err)
	require.Len(t, rows.Events, 2)
	require.Equal(t, int64(2), rows.Next)
	cmd := f.Command(closed.ID, "alarm", "conclude")
	i, err := e.Handle(ctx, cmd, biz.Operation{Kind: biz.Concluded, Expected: closed.Revision, Reason: "完结"}, "")
	require.NoError(t, err)
	require.Equal(t, biz.Closed, i.State)
	w.Through, w.Position, w.Limit = rows.Through, rows.Next, 0
	rest, err := e.InstanceChanges(ctx, f.User.TenantID, w)
	require.NoError(t, err)
	require.Equal(t, w.Through, rest.Next)
	require.Greater(t, rest.Last, rest.Next)
	w.Position = rest.Last
	_, err = e.InstanceChanges(ctx, f.User.TenantID, w)
	require.ErrorIs(t, err, biz.ErrRange)
	w.Limit = 257
	_, err = e.InstanceChanges(ctx, f.User.TenantID, w)
	require.ErrorIs(t, err, biz.ErrInvalid)
}

func TestGapRecovery(t *testing.T) {
	f, p := fixture(t)
	ctx, e := f.Context(t), f.Engine
	nonLive := f.Signal(p, 1, biz.Raise)
	nonLive.Backfill = true
	require.Equal(t, biz.Skipped, f.Apply(t, nonLive).Outcome)
	first := f.Signal(p, 1, biz.Raise)
	f.Signals[1] = biz.Recovery{Signal: first, RequestID: uuid.NewV4().String()}
	third := f.Signal(p, 3, biz.Clear)
	require.Equal(t, biz.Buffered, f.Apply(t, third).Outcome)
	require.Empty(t, f.Memory.Instances)
	second := f.Signal(p, 2, biz.Raise)
	f.Signals[2] = biz.Recovery{Signal: second, RequestID: uuid.NewV4().String(), Skipped: true}
	f.Clock.Advance(e.Config.GapTimeout)
	f.Drain(t)
	for _, id := range []string{first.ActionID, second.ActionID, third.ActionID} {
		r, err := e.SignalResult(ctx, p.TenantID, id)
		require.NoError(t, err)
		require.NotEqual(t, biz.Buffered, r.Outcome)
	}
	require.Zero(t, f.Memory.Usage["waiting"])
	i := one(t, f.Memory.Instances)
	require.Equal(t, biz.Cleared, i.State)
	require.Equal(t, int64(1), i.HitCount)
	f.MemberError = biz.ErrUnavailable
	fourth := f.Signal(p, 4, biz.Raise)
	require.Equal(t, biz.Buffered, f.Apply(t, fourth).Outcome)
	f.MemberError = nil
	f.Clock.Advance(e.Config.GapTimeout)
	f.Drain(t)
	require.Equal(t, biz.Applied, f.Memory.Signals[fourth.ActionID].Result.Outcome)
	_, err := e.Apply(ctx, f.Command(first.ActionID, "signal", "apply"), fourth)
	require.ErrorIs(t, err, biz.ErrSignal)
}

func TestManualRecovery(t *testing.T) {
	f, p := fixture(t)
	ctx, e := f.Context(t), f.Engine
	e.Config.GapLimit = 1
	e.Config.ManualAfter = 2 * time.Second
	f.Apply(t, f.Signal(p, 2, biz.Clear))
	extra := f.Signal(p, 3, biz.Clear)
	_, err := e.Apply(ctx, f.Command(extra.ActionID, "signal", "apply"), extra)
	require.ErrorIs(t, err, biz.ErrQuota)
	f.Clock.Advance(5 * time.Second)
	work, err := e.Claim(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, work)
	for idx := range work {
		w := work[idx]
		err := e.Process(ctx, w)
		if w.Kind == biz.Gap {
			require.ErrorIs(t, err, biz.ErrHistory)
		} else {
			require.NoError(t, err)
		}
	}
	key := one(t, f.Memory.Cursors)
	require.True(t, f.Memory.Review[key.ID])
	f.Signals[1] = biz.Recovery{Signal: f.Signal(p, 1, biz.Raise), RequestID: uuid.NewV4().String()}
	ok, err := e.Reconcile(ctx, f.Command(p.ID, "policy", "reconcile"), key.ID)
	require.NoError(t, err)
	require.True(t, ok)
	f.Drain(t)
	require.Equal(t, biz.Cleared, one(t, f.Memory.Instances).State)
	require.Zero(t, f.Memory.Usage["waiting"])
}

func TestScope(t *testing.T) {
	f, p := fixture(t)
	ctx, e := f.Context(t), f.Engine
	i := f.Apply(t, f.Signal(p, 1, biz.Raise))
	c := f.Command(i.AlarmID, "alarm", "list")
	f.Limited = true
	_, err := e.Alarms(ctx, c, listing.Query{}, nil, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = e.Alarms(ctx, c, listing.Query{}, nil, true)
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = e.Alarms(ctx, c, listing.Query{}, []string{f.Device}, true)
	require.ErrorIs(t, err, biz.ErrInvalid)
	allowed, err := e.Alarms(ctx, c, listing.Query{}, []string{f.Device}, false)
	require.NoError(t, err)
	require.Len(t, allowed.Rows, 1)
	f.Denied = true
	_, err = e.Alarm(ctx, c)
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = e.GetConfig(ctx, f.Command(p.ID, "policy", "read"), p.Kind)
	require.ErrorIs(t, err, biz.ErrDenied)
	f.Limited = false
	copyUser := *f.User
	copyUser.Type = principal.TypeApp
	_, err = e.Handle(principal.WithPrincipal(context.Background(), &copyUser), c, biz.Operation{}, "")
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = e.GetConfig(ctx, f.Command(idgen.NewString(), "policy", "read"), p.Kind)
	require.ErrorIs(t, err, biz.ErrNotFound)
}
