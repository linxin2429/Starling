package data

import (
	"context"
	"math"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type receiptSpy struct {
	mu   sync.Mutex
	seen []*nats.Msg
	fail string
}

func (s *receiptSpy) send(_ context.Context, msg *nats.Msg, done func(mq.PubAck, error)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seen = append(s.seen, msg)
	ack := mq.PubAck{Stream: mq.StreamIngestReceipts, Sequence: uint64(len(s.seen))}
	if msg.Subject == s.fail {
		ack.Stream = mq.StreamScriptRetry
	}
	done(ack, nil)
	return nil
}

func (s *receiptSpy) messages(t *testing.T, h *ingestFixture) map[string][]*eventv1.IngestReceiptBatch {
	t.Helper()
	batches := make(map[string][]*eventv1.IngestReceiptBatch)
	for _, msg := range s.seen {
		batch, err := h.cfg.Decode(&mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
		require.NoError(t, err)
		require.NotContains(t, msg.Header, mq.HeaderTenant)
		key := msg.Subject + batch.GetScriptPool()
		batches[key] = append(batches[key], batch)
	}
	return batches
}

func (h *ingestFixture) complete(n int64, p int, pool string) biz.Completion {
	pos := *h.e.Delivery
	pos.Partition, pos.Sequence, pos.PhysicalSequence, pos.Pool = p, n, n, pool
	if pool != "" {
		pos.Digest = [32]byte{9}
		pos.Phase = phaseDecode
		pos.Sequence += 1000
	}
	return biz.Completion{Position: pos}
}

func TestPhysicalCompletionReceipts(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	spy := new(receiptSpy)
	h.receipts.send = spy.send
	inputs := []biz.Completion{
		h.complete(6, 0, ""), h.complete(9, 1, ""), h.complete(2, 0, ""), h.complete(6, 0, ""),
		h.complete(21, 0, "p1"), h.complete(24, 0, "p0"), h.complete(12, 1, "p0"),
	}
	inputs[0].MaxRetrySeq = 22
	inputs[2].MaxEventSeq = []int64{9}
	inputs[3].MaxEventSeq = []int64{1, 7}
	inputs[3].MaxRetrySeq = 19
	inputs[4].MaxEventSeq = []int64{10}
	inputs[5].MaxEventSeq = []int64{4, 8}
	inputs[6].MaxEventSeq = []int64{1, 20}
	for _, err := range h.Confirm(t.Context(), inputs) {
		require.NoError(t, err)
	}
	batches := spy.messages(t, h)
	require.Len(t, batches, 4)
	u := batches[mq.IngestReceiptSubject(0)][0]
	require.Equal(t, []int64{2, 6}, u.SourceSequences)
	require.Equal(t, []int64{9, 7}, u.MaxEventSeq)
	require.EqualValues(t, 22, u.MaxRetrySeq)
	r := batches[mq.IngestScriptReceiptSubject+"p0"][0]
	require.Equal(t, []int64{12, 24}, r.SourceSequences)
	require.Equal(t, []int64{4, 20}, r.MaxEventSeq)
	require.Zero(t, r.MaxRetrySeq)
	require.Empty(t, h.receipts.slots)
	require.NoError(t, h.Drain(t.Context()))
}

func TestReceiptBatchLimits(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	spy := new(receiptSpy)
	h.receipts.send = spy.send
	var inputs []biz.Completion
	for n := int64(131); n > 0; n-- {
		inputs = append(inputs, h.complete(n, 0, ""))
	}
	for _, err := range h.Confirm(t.Context(), inputs) {
		require.NoError(t, err)
	}
	batches := spy.messages(t, h)[mq.IngestReceiptSubject(0)]
	require.Len(t, batches, 3)
	var got []int64
	for _, b := range batches {
		require.LessOrEqual(t, len(b.SourceSequences), 64)
		require.True(t, slices.IsSorted(b.SourceSequences))
		got = append(got, b.SourceSequences...)
	}
	slices.Sort(got)
	require.Len(t, got, len(inputs))
	for index, n := range got {
		require.Equal(t, int64(index+1), n)
	}
}

func TestReceiptFailuresAreIsolated(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	spy := &receiptSpy{fail: mq.IngestReceiptSubject(0)}
	h.receipts.send = spy.send
	inputs := []biz.Completion{
		h.complete(5, 0, ""), h.complete(4, 1, ""), h.complete(3, 0, "p0"), h.complete(6, 0, "p1"),
		h.complete(7, 0, ""), h.complete(8, 0, ""), h.complete(9, 0, ""), h.complete(10, 0, ""),
	}
	inputs[3].MaxRetrySeq = 5
	inputs[4].MaxEventSeq = []int64{-1}
	inputs[5].MaxEventSeq = []int64{2, 3, 4}
	inputs[6].Position.Partition = 2
	inputs[7].MaxRetrySeq = -1
	errs := h.Confirm(t.Context(), inputs)
	require.ErrorIs(t, errs[0], biz.ErrProcessing)
	require.NoError(t, errs[1])
	require.NoError(t, errs[2])
	for _, err := range errs[3:] {
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
	require.Len(t, spy.seen, 3)
	require.True(t, h.budget.gates[0].Paused())
	require.Empty(t, h.receipts.slots)
}

func TestUncertainPubAck(t *testing.T) {
	t.Parallel()
	for _, ack := range []mq.PubAck{
		{},
		{Stream: mq.StreamIngestReceipts, Sequence: math.MaxUint64},
		{Stream: mq.StreamIngestReceipts, Sequence: 1, Duplicate: true},
		{Stream: mq.StreamIngestReceipts, Sequence: 0},
	} {
		p := newReceiptPublisher(nil)
		p.send = func(_ context.Context, _ *nats.Msg, done func(mq.PubAck, error)) error {
			done(ack, nil)
			return nil
		}
		require.ErrorIs(t, p.publish(t.Context(), new(nats.Msg)), biz.ErrProcessing)
		require.Empty(t, p.slots)
	}
	p := newReceiptPublisher(nil)
	p.send = func(context.Context, *nats.Msg, func(mq.PubAck, error)) error {
		return mq.ErrPendingLimit
	}
	require.ErrorIs(t, p.publish(t.Context(), new(nats.Msg)), mq.ErrPendingLimit)
	require.Empty(t, p.slots)
}

func TestReceiptSubmitPanicReleasesSlot(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	h.receipts.send = func(context.Context, *nats.Msg, func(mq.PubAck, error)) error {
		panic("submit")
	}
	errs := h.Confirm(t.Context(), []biz.Completion{h.complete(1, 0, "")})
	require.ErrorIs(t, errs[0], biz.ErrHandlerPanic)
	require.Empty(t, h.receipts.slots)
	require.NoError(t, h.Drain(t.Context()))
}

func TestReceiptDrainTracksActualCallback(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		p := newReceiptPublisher(nil)
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		var finish func(mq.PubAck, error)
		p.send = func(_ context.Context, _ *nats.Msg, done func(mq.PubAck, error)) error {
			finish = done
			return nil
		}
		require.ErrorIs(t, p.publish(ctx, new(nats.Msg)), context.DeadlineExceeded)
		require.Len(t, p.slots, 1)
		require.ErrorIs(t, p.drain(ctx), context.DeadlineExceeded)
		require.ErrorIs(t, p.publish(t.Context(), new(nats.Msg)), biz.ErrProcessing)
		done := make(chan error, 1)
		go func() { done <- p.drain(t.Context()) }()
		synctest.Wait()
		require.Empty(t, done)
		finish(mq.PubAck{Stream: mq.StreamIngestReceipts, Sequence: 3}, nil)
		require.NoError(t, <-done)
		require.Empty(t, p.slots)
	})
}

func TestOutstandingReceiptCap(t *testing.T) {
	t.Parallel()
	p := newReceiptPublisher(nil)
	for range receiptPending {
		p.slots <- struct{}{}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, p.publish(ctx, nil), context.Canceled)
	require.Len(t, p.slots, receiptPending)
}
