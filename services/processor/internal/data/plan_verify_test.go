package data

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func TestGuardVerificationBatchBoundaries(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	v := &h.parts[0].verify
	g := h.baseline.Guards[0]
	first, leader := v.enqueue(g, ingest.Plan{Data: []byte{1}})
	require.True(t, leader)
	for n := 1; n < verifyLimit; n++ {
		next, lead := v.enqueue(g, ingest.Plan{Data: []byte{1}})
		require.False(t, lead)
		require.Same(t, first, next)
	}
	require.Nil(t, v.current)
	<-first.full
	big, _ := v.enqueue(g, ingest.Plan{Data: make([]byte, planBatchBytes+1)})
	require.Nil(t, v.current)
	<-big.full
	prev, _ := v.enqueue(g, ingest.Plan{Data: make([]byte, planBatchBytes-1)})
	next, lead := v.enqueue(g, ingest.Plan{Data: []byte{1, 2}})
	require.True(t, lead)
	require.NotSame(t, prev, next)
	<-prev.full
	g.GuardSeq++
	changed, lead := v.enqueue(g, ingest.Plan{Data: []byte{1}})
	require.True(t, lead)
	require.NotSame(t, next, changed)
	<-next.full
}

func TestConcurrentVerificationUsesSameGuard(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		v := &h.parts[0].verify
		g := h.baseline.Guards[0]
		done := make(chan error, 5)
		for n := range 5 {
			go func() { done <- v.verify(t.Context(), g, ingest.Plan{Sequence: int64(n + 1), Data: []byte{1}}) }()
			synctest.Wait()
		}
		for range 5 {
			require.NoError(t, <-done)
		}
		require.Len(t, h.mem.checks, 1)
		require.Len(t, h.mem.checks[0], 5)
		for n, p := range h.mem.checks[0] {
			require.Equal(t, int64(n+1), p.Sequence)
		}
		require.Empty(t, v.token)
	})
}

type panicGuard struct{}

func (panicGuard) Verify(context.Context, ingest.Guard, int, []ingest.Plan) error {
	panic("verify")
}

func TestVerificationNeverUsesStaleConfirmation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		v := &h.parts[0].verify
		g := h.baseline.Guards[0]
		p := ingest.Plan{Sequence: 5, Data: []byte{1}}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, v.verify(ctx, g, p), context.Canceled)
		v.token <- struct{}{}
		require.ErrorIs(t, v.verify(t.Context(), g, p), context.DeadlineExceeded)
		<-v.token
		h.mem.verificationErr = errors.Join(ingest.ErrConflict, &jetstream.APIError{ErrorCode: 10164})
		start := time.Now()
		require.ErrorIs(t, v.verify(t.Context(), g, p), ingest.ErrConflict)
		require.Greater(t, time.Since(start), verifyWait)
		require.LessOrEqual(t, time.Since(start), verifyWait+8*time.Millisecond)
		h.mem.verificationErr = &jetstream.APIError{ErrorCode: 10071}
		start = time.Now()
		require.ErrorIs(t, v.verify(t.Context(), g, p), h.mem.verificationErr)
		require.Equal(t, verifyWait, time.Since(start))
		require.Len(t, h.mem.checks, 2)
		v.store = panicGuard{}
		require.ErrorIs(t, v.verify(t.Context(), g, p), biz.ErrHandlerPanic)
		require.Empty(t, v.token)
	})
}
