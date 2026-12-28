package data

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func TestIngestMemoryBackpressure(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	gate := h.budget.gates[0]
	a, b := h.budget.buffer(), h.budget.buffer()
	for range ordinaryBudget / planBatchBytes {
		require.NoError(t, a.reserve(planBatchBytes))
	}
	require.ErrorIs(t, b.reserve(1), biz.ErrProcessing)
	require.True(t, gate.Paused())
	require.NoError(t, b.reserve(planBatchBytes+1))
	require.True(t, gate.Paused())
	require.ErrorIs(t, a.reserve(planBatchBytes+1), biz.ErrProcessing)
	callback := a.retain()
	a.release()
	require.True(t, gate.Paused())
	require.Equal(t, ordinaryBudget, h.budget.ordinary)
	callback()
	require.True(t, gate.Paused())
	require.Zero(t, h.budget.ordinary)
	require.Positive(t, h.budget.exclusive)
	b.release()
	require.False(t, gate.Paused())
	require.Zero(t, h.budget.exclusive)
	c := h.budget.buffer()
	defer c.release()
	require.ErrorIs(t, c.reserve(-1), biz.ErrEventInvalid)
	require.ErrorIs(t, c.reserve(exclusiveBudget+1), biz.ErrEventInvalid)
	require.NoError(t, c.reserve(exclusiveBudget))
}

func TestPlanSpaceProtectsOldWork(t *testing.T) {
	t.Parallel()
	p := new(planSpace)
	_, err := p.reserve(1, false)
	require.ErrorIs(t, err, biz.ErrProcessing)
	const unit = 1 << 20
	u := mq.StreamUsage{MaxBytes: 100 * unit, Bytes: 70 * unit, HasLeader: true}
	p.sample(u)
	first, err := p.reserve(128, false)
	require.NoError(t, err)
	_, err = p.reserve(128, false)
	require.ErrorIs(t, err, biz.ErrProcessing)
	second, err := p.reserve(128, true)
	require.NoError(t, err)
	first()
	second()
	require.Positive(t, p.charged)
	require.Zero(t, p.reserved)
	_, err = p.reserve(10*unit, false)
	require.ErrorIs(t, err, biz.ErrProcessing)
	u.Bytes = 80 * unit
	p.sample(u)
	require.Zero(t, p.charged)
	_, err = p.reserve(128, false)
	require.ErrorIs(t, err, biz.ErrProcessing)
	done, err := p.reserve(unit, true)
	require.NoError(t, err)
	done()
	_, err = p.reserve(20*unit, true)
	require.ErrorIs(t, err, biz.ErrProcessing)
	u.HasLeader = false
	p.sample(u)
	_, err = p.reserve(1, true)
	require.ErrorIs(t, err, biz.ErrProcessing)
}

func TestPressureProbeAndRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		require.Equal(t, "processor-ingest", h.Name())
		gate := h.budget.gates[0]
		h.mem.usage.Bytes = h.mem.usage.MaxBytes
		require.NoError(t, h.sample(t.Context(), 0))
		s, _ := h.open(t, h.e)
		_, err := s.Select(t.Context(), h.d, false)
		require.ErrorIs(t, err, biz.ErrProcessing)
		require.True(t, gate.Paused())
		s.Release()
		clk := clock.NewFake(time.Unix(0, 0))
		h.clock = clk
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- h.Run(ctx) }()
		synctest.Wait()
		clk.Advance(time.Second)
		synctest.Wait()
		require.False(t, gate.Paused())
		cancel()
		require.NoError(t, <-done)
		require.Empty(t, h.mem.selected)
	})
}

func TestCapacityAndSlotValidation(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	opts := IngestOptions{Sources: h.cfg, BlockSize: 4096, Slot: 64, Gates: h.budget.gates, Baseline: h.baseline}
	_, err := newIngest(h.mem, h.pub, opts)
	require.ErrorIs(t, err, ingest.ErrInvalid)
	opts.Slot, opts.Gates = 0, nil
	_, err = newIngest(h.mem, h.pub, opts)
	require.ErrorIs(t, err, ingest.ErrInvalid)
}

func TestPrioritizeEarliestUnclosed(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		h.mem.usage.Bytes = h.mem.usage.MaxBytes * 9 / 10
		h.mem.guards[0].RetiredThrough = h.e.Delivery.Sequence - 1
		h.mem.guards[0].GuardSeq = 12
		require.NoError(t, h.check(t.Context()))
		h.e.NumDelivered = 2
		s, _ := h.open(t, h.e)
		d, err := s.Select(t.Context(), h.d, false)
		require.NoError(t, err)
		require.Equal(t, biz.Decided, d.Kind)
		s.Release()
		h.mem.guards[0] = h.baseline.Guards[0]
		_, err = h.guard(t.Context(), 0)
		require.ErrorIs(t, err, mq.ErrStreamMismatch)
	})
}

func TestRevalidationStopsNewOutput(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	ctx := t.Context()
	gate := h.budget.gates[0]
	require.NoError(t, h.Check(ctx))
	cause := mq.ErrStreamMismatch
	h.checkSources = func(context.Context) error { return cause }
	s, _ := h.open(t, h.e)
	defer s.Release()
	h.revalidate(ctx)
	require.ErrorIs(t, h.Check(ctx), mq.ErrStreamMismatch)
	require.True(t, gate.Paused())
	_, _, err := h.Open(ctx, h.e)
	require.ErrorIs(t, err, biz.ErrProcessing)
	_, err = s.Select(ctx, h.d, false)
	require.ErrorIs(t, err, biz.ErrProcessing)
	_, err = s.selectBytes(ctx, phaseIngress, []byte{1})
	require.ErrorIs(t, err, biz.ErrProcessing)
	_, err = s.Transfer(ctx)
	require.ErrorIs(t, err, biz.ErrProcessing)
	require.Empty(t, h.mem.selected)
	require.ErrorIs(t, s.verify(ctx, ingest.Plan{}, new(biz.Decision)), biz.ErrProcessing)
	errs := h.Confirm(ctx, []biz.Completion{h.complete(8, 0, "")})
	require.ErrorIs(t, errs[0], biz.ErrProcessing)
	cause = nil
	h.revalidate(ctx)
	require.False(t, gate.Paused())
	require.NoError(t, h.Check(ctx))
}

func TestSignalChecksPositionBeforeEffects(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	e := h.e
	e.Kind = biz.Delivered
	s, d, err := h.Open(t.Context(), e)
	require.NoError(t, err)
	require.Nil(t, s)
	require.Nil(t, d)
	e.Simulated = true
	_, _, err = h.Open(t.Context(), e)
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	e.Simulated = false
	h.baseline.Uplink[0].LastSeq = e.Delivery.Sequence
	_, _, err = h.Open(t.Context(), e)
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
}

func TestIngestRejectsInvalidSignalIdentity(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	for _, kind := range []biz.Kind{biz.Connect, biz.Disconnect, biz.SubLogin, biz.SubLogout} {
		e := h.e
		e.Kind = kind
		for _, epoch := range []int64{0, -1} {
			e.Epoch = epoch
			_, _, err := h.Open(t.Context(), e)
			require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		}
		e.Epoch = 1
		session, d, err := h.Open(t.Context(), e)
		require.NoError(t, err)
		require.Nil(t, session)
		require.Nil(t, d)
		e.ProductID[6] = 0x40
		_, _, err = h.Open(t.Context(), e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
	require.Empty(t, h.mem.selected)
	require.Empty(t, h.mem.checks)
}

func TestPressureRestoresHeldMissingPositions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		clk := clock.NewFake(time.Unix(0, 0))
		h.clock = clk
		h.mem.guards[0].RetiredThrough, h.mem.guards[0].GuardSeq = 100, 12
		h.mem.usage.Bytes = h.mem.usage.MaxBytes * 9 / 10
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		require.NoError(t, h.check(ctx))
		done := make(chan error, 1)
		go func() { done <- h.Run(ctx) }()
		synctest.Wait()
		frontier, calls := int64(104), 0
		h.delivered = func(context.Context, int) (int64, error) {
			calls++
			return frontier, nil
		}
		selectAt := func(n int64, deliveries uint64) error {
			h.e.Delivery.Sequence, h.e.Delivery.PhysicalSequence, h.e.NumDelivered = n, n, deliveries
			h.d.Events[0].Source.Sequence = n
			s, current, err := h.Open(ctx, h.e)
			require.NoError(t, err)
			defer s.Release()
			require.Nil(t, current)
			_, err = s.Select(ctx, h.d, false)
			return err
		}
		resume := func() {
			t.Helper()
			require.True(t, h.budget.gates[0].Paused())
			for _, other := range h.budget.gates[1:] {
				require.False(t, other.Paused())
			}
			clk.Advance(time.Second)
			synctest.Wait()
			require.False(t, h.budget.gates[0].Paused())
		}
		// 101 已有凭证，guard 未随单项推进。首次处理、两次本地保留的计数均为 1。
		require.ErrorIs(t, selectAt(102, 1), errPartitionPaused)
		require.ErrorIs(t, selectAt(103, 1), errPartitionPaused)
		h.mem.usage.Bytes = h.mem.usage.MaxBytes
		resume()
		require.ErrorIs(t, selectAt(102, 1), errPartitionPaused)
		h.mem.usage.Bytes = h.mem.usage.MaxBytes * 9 / 10
		resume()
		require.NoError(t, selectAt(102, 1))
		require.NoError(t, selectAt(103, 1))
		require.NoError(t, selectAt(104, 2))
		frontier = 106
		for _, count := range []uint64{1, 1, 2} {
			require.ErrorIs(t, selectAt(105, count), errPartitionPaused)
			resume()
		}
		require.Len(t, h.mem.selected, 3)
		require.Equal(t, 1, calls)
		h.mem.usage.Bytes = 0
		require.NoError(t, h.sample(ctx, 0))
		require.NoError(t, selectAt(105, 1))
		require.Zero(t, h.parts[0].repair.through)
		cancel()
		require.NoError(t, <-done)
	})
}
