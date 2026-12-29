package workflow

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

type timers struct {
	*testStore
	Scheduler
	wake            Wake
	proof           TimerProof
	err             error
	status, reason  string
	scheduled, done bool
}

func (s *timers) Schedule(_ context.Context, _ Binding, _ time.Time, enabled bool) error {
	s.scheduled = enabled
	return nil
}
func (s *timers) ObserveTimer(context.Context, TimerProof) error { s.observed = true; return nil }
func (s *timers) ClaimTimers(_ context.Context, _, op string, _ int) ([]Wake, error) {
	w := s.wake
	w.Operation = op
	return []Wake{w}, nil
}

func (s *timers) ApplyTimer(_ context.Context, _ Wake, _ TimerProof, status, reason string, _ time.Time) error {
	s.status, s.reason = status, reason
	return nil
}
func (s *timers) FinishDelay(context.Context, Wake) error { s.done = true; return nil }
func (s *timers) Timers(context.Context, []Wake, bool) ([]TimerProof, error) {
	return []TimerProof{s.proof}, s.err
}
func (s *timers) Timer(context.Context, Wake) (TimerProof, error) { return s.proof, s.err }

func newTimers(t *testing.T) (*harness, *timers) {
	t.Helper()
	h := fresh(t)
	w := Wake{
		TenantID: h.b.TenantID, RuleID: h.b.RuleID, Source: re.Property, DeviceID: id(), ProductID: id(),
		WaitView: WaitView{
			BindingID: h.b.BindingID, ID: id(), Generation: 3, Kind: "wait", NodeID: "monitor",
			FireID: id(), FireAt: h.clk.Now(), StateEpoch: id(), ObjectType: "DEVICE",
		},
	}
	w.ObjectID = w.DeviceID
	payload, err := w.PayloadBytes()
	require.NoError(t, err)
	w.Payload = payload
	s := &timers{testStore: h.s, wake: w, proof: TimerProof{
		TenantID: w.TenantID, Kind: w.Kind, ID: w.ID,
		Generation: w.Generation, MID: w.FireID, FireID: w.FireID, FireAt: w.FireAt,
		PayloadDigest: sha256.Sum256(payload),
	}}
	h.e.Store = s
	h.e.Scheduler = s
	return h, s
}

func TestActivationCannotCrossCutover(t *testing.T) {
	in := Input{Activate: true, Wake: &Wake{WaitView: WaitView{StateEpoch: id()}}}
	before := Checkpoint{}
	before.Snapshot.Key.Epoch = id()
	require.False(t, applicable(in, before))
	before.Snapshot.Key.Epoch = in.Wake.StateEpoch
	require.True(t, applicable(in, before))
	before.Found = true
	require.False(t, applicable(in, before))
}

func TestTimerProof(t *testing.T) {
	ctx := t.Context()
	h, s := newTimers(t)
	require.NoError(t, h.e.Schedule(ctx, h.b, h.clk.Now(), true))
	require.True(t, s.scheduled)
	h.e.Internal = nil
	require.Error(t, h.e.Schedule(ctx, h.b, h.clk.Now(), true))
	require.NoError(t, h.e.Schedule(ctx, h.b, h.clk.Now(), false))
	require.False(t, s.scheduled)
	require.NoError(t, h.e.ObserveTimer(ctx, s.proof))
	require.True(t, s.observed)
	for name, change := range map[string]func(*TimerProof){
		"future":          func(p *TimerProof) { p.FireAt = p.FireAt.Add(time.Second) },
		"wrong_mid":       func(p *TimerProof) { p.MID = id() },
		"non_id":          func(p *TimerProof) { p.ID = "wrong" },
		"malformed_check": func(p *TimerProof) { p.Kind = "orphan_check" },
		"wrong_type":      func(p *TimerProof) { p.Kind = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			p := s.proof
			change(&p)
			s.observed = false
			require.Error(t, h.e.ObserveTimer(t.Context(), p))
			require.False(t, s.observed)
		})
	}
}

func TestTimerOperations(t *testing.T) {
	ctx := t.Context()
	h, s := newTimers(t)
	tick := func(op string) {
		t.Helper()
		count, err := h.e.TickTimers(ctx, h.b.TenantID, op, 20)
		require.NoError(t, err)
		require.Equal(t, 1, count)
	}
	for _, tc := range []struct{ op, status, want string }{
		{Register, "CREATED", Registered},
		{Register, "QUOTA_EXCEEDED", Register},
		{Register, "STALE", Lookup},
		{Cancel, "NOT_FOUND", Canceled},
		{Cancel, "ERROR", Cancel},
		{Lookup, "FIRED", Settle},
		{Lookup, Canceled, Blocked},
		{Lookup, "FIRING", Lookup},
		{Lookup, "OTHER", Blocked},
	} {
		s.proof.Status = tc.status
		tick(tc.op)
		require.Equal(t, tc.want, s.status)
	}
	s.proof.PayloadDigest = sha256.Sum256(nil)
	tick(Lookup)
	require.Equal(t, "TIMER_CONFLICT", s.reason)
	s.err = errorx.NotFound("TIMER_NOT_FOUND", "计时器不存在")
	tick(Lookup)
	require.Equal(t, Lookup, s.status)
	h.clk.Advance(24 * time.Hour)
	tick(Lookup)
	require.Equal(t, Blocked, s.status)
	h.count = 0
	tick(Settle)
	require.Equal(t, 1, h.s.commits)
	s.wake.Kind = "delay"
	tick(Settle)
	require.True(t, s.done)
}
