package data

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func TestSelectionSurvivesReaderMissAndChangedCandidate(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		ctx := t.Context()
		s, d := h.open(t, h.e)
		require.Nil(t, d)
		_, err := s.Transfer(ctx)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		first, err := s.Select(ctx, h.d, false)
		require.NoError(t, err)
		require.Len(t, h.mem.checks, 1)
		require.Len(t, first.Events, 1)
		frozen := first.Events[0].Frozen
		require.NotNil(t, frozen)
		require.Equal(t, h.e.MID.String(), frozen.Headers[mq.HeaderMsgID][0])
		release := frozen.Retain()
		_, err = s.Select(ctx, h.d, false)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		s.Release()
		require.Positive(t, h.budget.ordinary)
		release()
		require.Zero(t, h.budget.ordinary)
		// 另一副本读空后再争同一个头，不能将新的迟到阈值和真值带出。
		h.mem.denyLookup = true
		loser, d := h.open(t, h.e)
		require.Nil(t, d)
		h.d.Config.LateThreshold = time.Hour
		h.d.Events[0].Points[1].RuleEligible = true
		winner, err := loser.Select(ctx, h.d, false)
		require.NoError(t, err)
		require.Equal(t, time.Minute, winner.Config.LateThreshold)
		require.False(t, winner.Events[0].Points[1].RuleEligible)
		require.Equal(t, frozen.Body, winner.Events[0].Frozen.Body)
		require.Equal(t, frozen.Headers, winner.Events[0].Frozen.Headers)
		loser.Release()
		h.mem.denyLookup = false
		reader, d := h.open(t, h.e)
		require.Equal(t, frozen.Body, d.Events[0].Frozen.Body)
		require.Len(t, h.mem.checks, 3)
		result := h.pub.PublishEvents(ctx, d.Events)
		require.ErrorIs(t, result[0].Err, mq.ErrInvalidEvent)
		require.Equal(t, frozen.Body, result[0].Bytes)
		reader.Release()
		require.Zero(t, h.budget.ordinary)
	})
}

func TestReplayRequiresOriginalEvidence(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		ctx := t.Context()
		e := h.e
		pos := *e.Delivery
		pos.Replay = true
		pos.PhysicalSequence = 77
		e.Delivery = &pos
		_, _, err := h.Open(ctx, e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		s, _ := h.open(t, h.e)
		first, err := s.Select(ctx, h.d, false)
		require.NoError(t, err)
		s.Release()
		reader, d := h.open(t, e)
		require.Equal(t, first.Events[0].Frozen.Body, d.Events[0].Frozen.Body)
		reader.Release()
		bad := e
		bad.Bytes = []byte("different envelope")
		_, _, err = h.Open(ctx, bad)
		require.ErrorIs(t, err, biz.ErrEventInvalid)
		h.mem.guards[0].RetiredThrough = pos.Sequence
		h.mem.guards[0].GuardSeq = 15
		_, _, err = h.Open(ctx, e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		closed, d := h.open(t, h.e)
		require.Equal(t, biz.Finished, d.Kind)
		closed.Release()
		require.Zero(t, h.budget.ordinary)
	})
}

// 隔离后重放的上报以新位置选定计划，再次投递时按同一规则核对资格。
func TestDetachedReplayRestoresOwnPlan(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		ctx := t.Context()
		detached := h.e
		detached.Delivery = new(*h.e.Delivery)
		detached.Delivery.Detached = true
		h.d.Events[0].Points[0].RuleEligible = false
		s, d := h.open(t, detached)
		require.Nil(t, d, "没有原来的计划也能处理")
		first, err := s.Select(ctx, h.d, false)
		require.NoError(t, err)
		s.Release()
		reader, d := h.open(t, detached)
		require.Equal(t, first.Events[0].Frozen.Body, d.Events[0].Frozen.Body)
		reader.Release()
		// 同一位置的来源头不会改变。资格与它不符时，计划不可信。
		_, _, err = h.Open(ctx, h.e)
		require.ErrorIs(t, err, biz.ErrEventInvalid)
		require.Zero(t, h.budget.ordinary)
	})
}

func TestGuardAndLookupFailure(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		ctx := t.Context()
		for _, change := range []func(e *biz.Envelope){
			func(e *biz.Envelope) { e.Delivery = nil },
			func(e *biz.Envelope) { e.Delivery.Partition = -1 },
			func(e *biz.Envelope) { e.Delivery.Sequence = 0 },
			func(e *biz.Envelope) { e.Delivery.Epoch = idgen.NewString() },
			func(e *biz.Envelope) { e.Delivery.PhysicalSequence++ },
			func(e *biz.Envelope) { e.Delivery.Phase = "reply" },
			func(e *biz.Envelope) { e.Retry = true },
			func(e *biz.Envelope) { e.Bytes = nil },
		} {
			e := h.e
			e.Delivery = new(*h.e.Delivery)
			change(&e)
			_, _, err := h.Open(ctx, e)
			require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		}
		h.mem.guardErr = context.DeadlineExceeded
		require.ErrorIs(t, h.check(ctx), context.DeadlineExceeded)
		_, _, err := h.Open(ctx, h.e)
		require.ErrorIs(t, err, biz.ErrProcessing)
		require.True(t, h.budget.gates[0].Paused())
		h.mem.guardErr = nil
		h.mem.guards[0].BlockSize++
		require.ErrorIs(t, h.check(ctx), mq.ErrStreamMismatch)
		h.mem.guards[0] = h.baseline.Guards[0]
		h.mem.guards[0].GuardSeq++
		require.ErrorIs(t, h.check(ctx), mq.ErrStreamMismatch)
		h.mem.guards[0] = h.baseline.Guards[0]
		h.mem.usageErr = context.DeadlineExceeded
		require.ErrorIs(t, h.check(ctx), biz.ErrProcessing)
		h.mem.usageErr = nil
		h.mem.lookupErr = ingest.ErrConflict
		_, _, err = h.Open(ctx, h.e)
		require.ErrorIs(t, err, ingest.ErrConflict)
		h.baseline.BlockSize++
		require.ErrorIs(t, h.check(ctx), mq.ErrStreamMismatch)
	})
}

func TestSelectionCannotUseUnverifiedPlan(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		ctx := t.Context()
		s, _ := h.open(t, h.e)
		h.mem.selectionErr = ingest.ErrConflict
		d, err := s.Select(ctx, h.d, false)
		require.Nil(t, d)
		require.ErrorIs(t, err, biz.ErrProcessing)
		require.False(t, h.budget.gates[0].Paused())
		s.Release()
		h.mem.selectionErr = nil
		h.mem.verificationErr = context.DeadlineExceeded
		s, _ = h.open(t, h.e)
		d, err = s.Select(ctx, h.d, false)
		require.Nil(t, d)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Len(t, h.mem.selected, 1)
		s.Release()
		_, _, err = h.Open(ctx, h.e)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		h.mem.verificationErr = nil
		s, d = h.open(t, h.e)
		require.Equal(t, biz.Decided, d.Kind)
		s.Release()
		require.Zero(t, h.budget.ordinary)
	})
}

func TestTransferDigestAndPool(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		h.e.Headers = nats.Header{mq.HeaderID: {h.e.MID.String()}, mq.HeaderReplay: {"2"}, "baggage": {"secret=x"}}
		ctx := t.Context()
		s, _ := h.open(t, h.e)
		transfer := biz.Decision{Kind: biz.Transfer, Config: h.d.Config, Pool: "p0", Reason: "platform"}
		_, err := s.Select(ctx, transfer, false)
		require.NoError(t, err)
		ref := s.digest
		_, err = s.Transfer(ctx)
		require.ErrorIs(t, err, mq.ErrInvalidEvent)
		_, err = s.Transfer(ctx)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		s.Release()
		require.Len(t, h.probe.headers, 1)
		headers := h.probe.headers[0]
		got, err := ingest.ParseRetrySource(headers)
		require.NoError(t, err)
		require.Equal(t, ref, got.Digest)
		require.Equal(t, phaseDecode, got.Phase)
		require.Equal(t, h.e.MID.String(), headers.Get(mq.HeaderMsgID))
		require.NotContains(t, headers, mq.HeaderReplay)
		require.NotContains(t, headers, "baggage")
		e := h.retry(phaseDecode, [32]byte{1})
		_, _, err = h.Open(ctx, e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		e.Delivery.Digest = ref
		e.Delivery.Pool = "p1"
		_, _, err = h.Open(ctx, e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		e.Delivery.Pool = "p0"
		s, d := h.open(t, e)
		require.Nil(t, d)
		_, err = s.Select(ctx, transfer, false)
		require.ErrorIs(t, err, biz.ErrEventInvalid)
		_, err = s.Select(ctx, h.d, false)
		require.NoError(t, err)
		s.Release()
		reader, d := h.open(t, e)
		require.Equal(t, biz.Decided, d.Kind)
		require.Equal(t, e.Delivery.SourcePosition, d.Events[0].Source)
		reader.Release()
		require.Zero(t, h.budget.ordinary)
	})
}

func TestReplyContinuation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for _, kind := range []biz.Disposition{biz.Replied, biz.Transfer} {
			h := newPlanFixture(t)
			h.toEncode()
			s, _ := h.open(t, h.e)
			ctx := t.Context()
			reply := h.reply(kind)
			_, err := s.Select(ctx, reply, true)
			require.ErrorIs(t, err, biz.ErrEventInvalid)
			_, err = s.Select(ctx, h.d, false)
			require.NoError(t, err)
			invalid := reply
			invalid.MaxEventSeq = nil
			_, err = s.Select(ctx, invalid, true)
			require.ErrorIs(t, err, biz.ErrEventInvalid)
			invalid = reply
			invalid.Config.Revision++
			_, err = s.Select(ctx, invalid, true)
			require.ErrorIs(t, err, biz.ErrEventInvalid)
			_, err = s.Select(ctx, reply, true)
			require.NoError(t, err)
			digest := s.digest
			s.Release()
			reader, d := h.open(t, h.e)
			require.Equal(t, kind, d.Kind)
			require.Equal(t, reply.MaxEventSeq, d.MaxEventSeq)
			if kind == biz.Transfer {
				_, err = reader.Transfer(ctx)
				require.ErrorIs(t, err, mq.ErrInvalidEvent)
				header, err := ingest.ParseRetrySource(h.probe.headers[0])
				require.NoError(t, err)
				require.Equal(t, phaseReply, header.Phase)
				require.Equal(t, digest, header.Digest)
			}
			reader.Release()
			retry := h.retry(phaseReply, digest)
			if kind == biz.Transfer {
				next, d := h.open(t, retry)
				require.Equal(t, biz.Encoding, d.Kind)
				require.Equal(t, h.d.Reply.Payload, d.Reply.Payload)
				require.Empty(t, d.Events)
				next.Release()
			} else {
				_, _, err = h.Open(ctx, retry)
				require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
			}
			require.Zero(t, h.budget.ordinary)
		}
	})
}

func TestDecodeReplyRetry(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		ctx := t.Context()
		h.toEncode()
		s, _ := h.open(t, h.e)
		_, err := s.Select(ctx, biz.Decision{Kind: biz.Transfer, Pool: "p0", Reason: "platform"}, false)
		require.NoError(t, err)
		e := h.retry(phaseDecode, s.digest)
		s.Release()
		s, _ = h.open(t, e)
		_, err = s.Select(ctx, h.d, false)
		require.NoError(t, err)
		_, err = s.Select(ctx, h.reply(biz.Transfer), true)
		require.ErrorIs(t, err, biz.ErrEventInvalid)
		_, err = s.Select(ctx, h.reply(biz.Encoding), true)
		require.NoError(t, err)
		s.Release()
		reader, d := h.open(t, e)
		require.Equal(t, biz.Encoding, d.Kind)
		require.Empty(t, d.Events)
		reader.Release()
	})
}

func TestSimulationStoresNoBusinessOutput(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		h.e.Simulated = true
		s, _ := h.open(t, h.e)
		_, err := s.Select(t.Context(), h.d, false)
		require.ErrorIs(t, err, biz.ErrEventInvalid)
		h.d.Events[0].Simulated = true
		h.d.Events[0].Points[0].RuleEligible = false
		debug, err := s.Select(t.Context(), h.d, false)
		require.NoError(t, err)
		require.Equal(t, biz.Decided, debug.Kind)
		s.Release()
		s, d := h.open(t, h.e)
		require.Equal(t, biz.Finished, d.Kind)
		require.Equal(t, "simulated", d.Reason)
		require.Empty(t, d.Events)
		s.Release()
	})
}

func TestEmptyDecision(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for _, d := range []biz.Decision{
			{Kind: biz.Decided, Code: alink.CodeOK, Duplicate: true},
			{Kind: biz.Decided, Code: alink.CodeOK, Own: true},
			{Kind: biz.Decided, Code: alink.CodeForbidden, Reason: "forbidden"},
			{Kind: biz.Decided, Code: alink.CodeOK},
		} {
			h := newPlanFixture(t)
			s, _ := h.open(t, h.e)
			chosen, err := s.Select(t.Context(), d, false)
			require.NoError(t, err)
			require.NotEmpty(t, chosen.Reason)
			require.Empty(t, chosen.Events)
			s.Release()
		}
	})
}

func TestReplayRequiresProofOfPhysicalRedeliveryAfterClose(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	for _, kind := range []biz.Kind{biz.Publish, biz.Connect} {
		e := h.e
		e.Kind, e.Epoch = kind, 3
		e.Delivery = new(*h.e.Delivery)
		e.Delivery.Replay, e.Delivery.PhysicalSequence = true, 77
		h.mem.guards[0].RetiredThrough, h.mem.guards[0].GuardSeq = 77, 15
		_, _, err := h.Open(t.Context(), e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		e.NumDelivered = 2
		s, d, err := h.Open(t.Context(), e)
		require.NoError(t, err)
		require.Equal(t, biz.Finished, d.Kind)
		if s != nil {
			s.Release()
		}
		e.Delivery.PhysicalSequence++
		_, _, err = h.Open(t.Context(), e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		e.Delivery.PhysicalSequence--
		e.Delivery.Epoch = idgen.NewString()
		_, _, err = h.Open(t.Context(), e)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	}
	retry := h.retry(phaseDecode, [32]byte{2})
	retry.NumDelivered, retry.Delivery.Replay = 2, true
	_, _, err := h.Open(t.Context(), retry)
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	require.Empty(t, h.mem.selected)
}

func TestReconnectDuringValidationKeepsBothGatesClosed(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	ctx := t.Context()
	h.checkSources = func(context.Context) error {
		h.connectionEvent(mq.ConnEvent{Kind: mq.ConnReconnected})
		return nil
	}
	h.revalidate(ctx)
	for _, g := range h.budget.gates {
		require.True(t, g.Paused())
	}
	h.checkSources = func(context.Context) error { return nil }
	h.revalidate(ctx)
	require.NoError(t, h.Check(ctx))
	h.connectionEvent(mq.ConnEvent{Kind: mq.ConnSlowConsumer})
	require.NoError(t, h.Check(ctx))
	h.connectionEvent(mq.ConnEvent{Kind: mq.ConnDisconnected})
	require.ErrorIs(t, h.Check(ctx), mq.ErrStreamMismatch)
	h.checkSources = func(context.Context) error { return errIdentityChanged }
	h.revalidate(ctx)
	h.checkSources = func(context.Context) error { return nil }
	h.revalidate(ctx)
	require.ErrorIs(t, h.Check(ctx), errIdentityChanged)
	for _, g := range h.budget.gates {
		require.True(t, g.Paused())
	}
}

func TestIngestConnectionBlocksEveryPublisher(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	h.pub.blocked = h.unavailable
	h.receipts.blocked = h.unavailable
	h.connectionEvent(mq.ConnEvent{Kind: mq.ConnDisconnected})
	ctx := t.Context()
	ev := h.d.Events[0]
	h.pub.Realtime(ctx, ev, nil)
	h.pub.Reply(ctx, biz.Reply{Identity: ev.Identity})
	h.pub.Trace(ctx, []biz.MessageTrace{sampleTrace(ev.Identity, 0)})
	require.ErrorIs(t, h.pub.Defer(ctx, []biz.Envelope{h.e}, "p0")[0], biz.ErrProcessing)
	require.ErrorIs(t, h.pub.PublishEvents(ctx, h.d.Events)[0].Err, biz.ErrProcessing)
	require.ErrorIs(t, h.receipts.publish(ctx, new(nats.Msg)), biz.ErrProcessing)
	require.Empty(t, h.probe.parents)
	require.Empty(t, h.pub.trace)
	require.Empty(t, h.pub.pending)
	require.Empty(t, h.receipts.slots)
}
