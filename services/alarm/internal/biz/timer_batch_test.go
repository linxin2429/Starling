package biz_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func TestTimerBatch(t *testing.T) {
	f := testutil.New()
	ctx, e := f.Context(t), f.Engine
	d := f.Definition()
	d.Spec.DeviceIDs = nil
	d.Escalations = []biz.Escalation{{Offset: time.Minute, Route: d.Route}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	ids := make([]string, 0, 3)
	for range 3 {
		s := f.Signal(p, 1, biz.Raise)
		s.Object.DeviceID = idgen.NewString()
		ids = append(ids, f.Apply(t, s).AlarmID)
	}
	work, err := e.Claim(ctx)
	require.NoError(t, err)
	var timers []biz.Work
	for idx := range work {
		w := work[idx]
		if w.Kind == biz.TimerWork {
			timers = append(timers, w)
			continue
		}
		require.NoError(t, e.Process(ctx, w))
	}
	require.Len(t, timers, 3)
	timers[0].TenantID = idgen.NewString()
	require.ErrorIs(t, e.ProcessTimers(ctx, timers), biz.ErrInvalid)
	timers[0].TenantID = f.User.TenantID
	require.ErrorIs(t, e.ProcessTimers(ctx, nil), biz.ErrInvalid)
	f.TimerError = biz.ErrUnavailable
	require.ErrorIs(t, e.ProcessTimers(ctx, timers), biz.ErrUnavailable)
	require.Equal(t, []int{3}, f.TimerBatches)
	f.TimerError = nil
	f.Clock.Advance(2 * time.Second)
	f.Drain(t)
	// 首次登记结果不明时逐个向调度器核实，确认无记录才允许原代重登。
	require.Equal(t, []int{3, 1, 1, 1}, f.TimerBatches)
	for _, id := range ids {
		require.Equal(t, biz.Registered, f.Schedules[id].State)
		_, err := e.Handle(ctx, f.Command(id, "alarm", "ack"), biz.Operation{Kind: biz.Accepted, Expected: 1}, "")
		require.NoError(t, err)
	}
	f.Drain(t)
	require.Equal(t, []int{3, 1, 1, 1, 3}, f.TimerBatches)
	for _, id := range ids {
		require.Equal(t, biz.Canceled, f.Schedules[id].State)
	}
}

type schedulerReply struct {
	biz.Peers
	behavior string
}

func (r schedulerReply) RegisterTimers(ctx context.Context, in []biz.Timer, cancel bool) ([]biz.Timer, error) {
	out, err := r.Peers.RegisterTimers(ctx, in, cancel)
	if err != nil {
		return nil, err
	}
	v := &out[0]
	switch r.behavior {
	case "missing":
		return nil, nil
	case "wrong tenant":
		v.TenantID = idgen.NewString()
	case "wrong time":
		v.FireAt = v.FireAt.Add(time.Second)
	case "canceled":
		v.State = biz.Canceled
	case "missing fire id":
		v.FireID = ""
	case "unknown":
		v.State = "unexpected"
	case "superseded":
		v.State = biz.Verify
		v.FireID = ""
	case "unavailable":
		return nil, biz.ErrUnavailable
	}
	return out, nil
}

func (r schedulerReply) CheckTimer(ctx context.Context, v biz.Timer) (biz.Proof, error) {
	if r.behavior == "check unavailable" {
		return biz.Proof{}, biz.ErrUnavailable
	}
	return r.Peers.CheckTimer(ctx, v)
}

func timerWork(t *testing.T) (*testutil.Fixture, biz.Work) {
	t.Helper()
	f := testutil.New()
	d := f.Definition()
	d.Escalations = []biz.Escalation{{Offset: time.Minute, Route: d.Route}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	return f, workOf(t, f, biz.TimerWork)
}

func TestInvalidRegistration(t *testing.T) {
	for _, mode := range []string{"wrong tenant", "wrong time", "missing", "canceled", "missing fire id", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			f, w := timerWork(t)
			f.Engine.Peers = schedulerReply{Peers: f, behavior: mode}
			err := f.Engine.Process(t.Context(), w)
			require.ErrorIs(t, err, biz.ErrSignal)
			require.Equal(t, biz.Register, one(t, f.Memory.Timers).State)
			f.Clock.Advance(2 * time.Second)
			f.Engine.Peers = schedulerReply{Peers: f, behavior: "check unavailable"}
			err = f.Engine.Process(t.Context(), workOf(t, f, biz.TimerWork))
			require.ErrorIs(t, err, biz.ErrUnavailable)
			f.Engine.Peers = f
			f.Clock.Advance(4 * time.Second)
			f.Drain(t)
			require.Equal(t, biz.Registered, one(t, f.Memory.Timers).State)
		})
	}
}

func TestRegistrationEvidence(t *testing.T) {
	for _, mode := range []string{"same", "different", "lost", "superseded", "canceled before receipt"} {
		t.Run(mode, func(t *testing.T) {
			f, w := timerWork(t)
			ctx, e := f.Context(t), f.Engine
			expected := "AUTHORITATIVE_FIRED"
			switch mode {
			case "superseded":
				e.Peers = schedulerReply{Peers: f, behavior: mode}
				require.NoError(t, e.Process(ctx, w))
				require.Equal(t, biz.Verify, one(t, f.Memory.Timers).State)
				f.Drain(t)
				require.Equal(t, biz.Review, one(t, f.Memory.Timers).State)
				return
			case "lost":
				e.Peers = schedulerReply{Peers: f, behavior: "unavailable"}
				require.ErrorIs(t, e.Process(ctx, w), biz.ErrUnavailable)
				expected = "RECOVERED_FIRE_ID"
			case "different":
				require.NoError(t, e.Process(ctx, w))
				expected = "REPLACED_FIRE_ID"
			case "canceled before receipt":
				i := one(t, f.Memory.Instances)
				_, err := e.Handle(ctx, f.Command(i.ID, "alarm", "ack"), biz.Operation{Kind: biz.Accepted, Expected: 1}, "")
				require.NoError(t, err)
				require.NoError(t, e.Process(ctx, w))
				f.Drain(t)
				require.Equal(t, biz.Canceled, one(t, f.Memory.Timers).State)
				return
			default:
				require.NoError(t, e.Process(ctx, w))
			}
			e.Peers = f
			timer := one(t, f.Schedules)
			hint := proof(timer)
			if mode == "different" {
				hint.FireID = idgen.NewString()
			}
			f.Proofs[timer.Key] = hint
			f.Clock.Advance(70 * time.Second)
			f.Drain(t)
			current := one(t, f.Memory.Timers)
			require.Equal(t, biz.Fired, current.State)
			require.Equal(t, hint.FireID, current.FireID)
			require.True(t, hasTimerAudit(f, expected))
			require.Len(t, f.Memory.Notices, 2)
			require.NoError(t, e.Fire(ctx, hint))
			hint.Version++
			require.NoError(t, e.Fire(ctx, hint))
			f.Drain(t)
			require.Len(t, f.Memory.Notices, 2)
		})
	}
}

func hasTimerAudit(f *testutil.Fixture, reason string) bool {
	for i := range f.Memory.Audits {
		a := &f.Memory.Audits[i]
		if a.Entity == "timer" && a.Reason == reason && len(a.Digest) == 32 {
			return true
		}
	}
	return false
}
