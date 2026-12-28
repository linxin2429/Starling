package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

type testWindowGuard struct {
	Coverage
	check     SourceCheck
	requested SourceWindow
	err       error
	calls     int
}

func (g *testWindowGuard) VerifyWindow(_ context.Context, q SourceWindow) (SourceCheck, error) {
	g.requested = q
	g.calls++
	return g.check, g.err
}

func TestWindowProofRequired(t *testing.T) {
	require.ErrorIs(t, budgetExceeded(), ruleengine.ErrBudget)
	ctx := t.Context()
	guard := &testWindowGuard{}
	e := New(Dependencies{Coverage: guard})
	before := Checkpoint{Snapshot: ruleengine.Snapshot{ValidFrom: time.Unix(1000, 0), Key: ruleengine.StateKey{NodeID: "window"}}}
	in := Input{Position: SourcePosition{Stream: "EVENTS_1", First: 11, Sequence: 12}}
	st := ruleengine.Stimulus{Kind: ruleengine.Observe, Envelope: ruleengine.Envelope{DeviceID: "device", Source: ruleengine.Property}}
	test := func(ok bool, err error) {
		t.Helper()
		actual, got := e.ready(ctx, in, st, before)
		require.Equal(t, ok, actual)
		require.ErrorIs(t, got, err)
	}
	test(true, nil)
	require.Equal(t, "device", guard.requested.DeviceID)
	require.Equal(t, before.Snapshot.ValidFrom, guard.requested.ValidFrom)
	require.Equal(t, in.Position, guard.requested.Input)
	guard.check.Pending = true
	test(false, ErrSourceBacklog)
	guard.check.Lost = true
	test(false, nil)
	in.Wake = &Wake{}
	ok, err := e.ready(ctx, in, st, before)
	require.False(t, ok)
	var blocked *windowPending
	require.ErrorAs(t, err, &blocked)
	require.Equal(t, guard.check, blocked.SourceCheck)
	require.NotEmpty(t, blocked.Error())
	guard.err = context.DeadlineExceeded
	test(false, context.DeadlineExceeded)
	in.Wake = nil
	test(false, context.DeadlineExceeded)
	calls := guard.calls
	st.Kind = ruleengine.Activate
	test(true, nil)
	st.Kind, st.Envelope.Source = ruleengine.Observe, ruleengine.Aggregate
	test(true, nil)
	st.Envelope.Source = ruleengine.Property
	before = Checkpoint{}
	test(true, nil)
	require.Equal(t, calls, guard.calls)
}
