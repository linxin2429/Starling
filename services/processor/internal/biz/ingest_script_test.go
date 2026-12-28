package biz

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDecodeDecisionPersistsAcrossPoolRecovery(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := h.at(rawEnvelope(h.p), 1)
	h.decodeErr = ErrPoolUnavailable
	h.deferErr = ErrProcessing
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	require.Empty(t, h.proofs)
	require.Len(t, h.selections[1], 1)
	require.Equal(t, Transfer, h.selections[1][0].Kind)
	require.Equal(t, "p0", h.selections[1][0].Pool)
	h.decodeErr, h.deferErr = nil, nil
	h.transferSeq = 0
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	h.transferSeq = 500
	require.Equal(t, "deferred", h.run(t, e)[0].Label)
	require.Equal(t, 1, h.decodes)
	require.Equal(t, 3, h.transfers)
	require.Len(t, h.proofs, 1)
	require.Equal(t, int64(500), h.proofs[0].MaxRetrySeq)
	require.Empty(t, h.events)
	require.Empty(t, h.replies)
	require.Empty(t, h.deferred)
}

func TestScriptReplyEvidence(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := h.at(rawEnvelope(h.p), 1)
	h.receiptErr = ErrProcessing
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	require.Len(t, h.selections[1], 2)
	require.Equal(t, Decided, h.selections[1][0].Kind)
	require.Equal(t, Replied, h.selections[1][1].Kind)
	require.True(t, h.selections[1][0].EncodeReply)
	require.Equal(t, "binary", string(h.selections[1][1].Reply.Payload))
	require.Equal(t, []int64{101}, h.selections[1][1].MaxEventSeq)
	h.receiptErr = nil
	h.encoded.Data = []byte("different")
	h.productErr = ErrProductUnavailable
	h.poolDown = true
	require.NoError(t, h.run(t, e)[0].Err)
	require.Len(t, h.events, 1)
	require.Len(t, h.replies, 2)
	require.Equal(t, h.replies[0], h.replies[1])
	require.Equal(t, 1, h.decodes)
	require.Equal(t, 1, h.encodes)
	require.Len(t, h.proofs, 1)
	require.Equal(t, []int64{101}, h.proofs[0].MaxEventSeq)
}

func TestReplyTransferAfterPublish(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := h.at(rawEnvelope(h.p), 1)
	h.publishErr = ErrProcessing
	h.encodeErr = ErrPoolUnavailable
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	require.Len(t, h.selections[1], 1)
	require.Zero(t, h.encodes)
	require.Zero(t, h.transfers)
	h.publishErr = nil
	require.Equal(t, "deferred", h.run(t, e)[0].Label)
	require.Len(t, h.selections[1], 2)
	reply := h.selections[1][1]
	require.Equal(t, Transfer, reply.Kind)
	require.True(t, reply.EncodeReply)
	require.Equal(t, h.selections[1][0].Reply, reply.Reply)
	require.Len(t, h.events, 2)
	require.Empty(t, h.replies)
	require.Equal(t, 1, h.decodes)
	require.Equal(t, 1, h.encodes)
	require.Equal(t, 1, h.transfers)
	require.Len(t, h.proofs, 1)
	require.Equal(t, []int64{101}, h.proofs[0].MaxEventSeq)
	require.Equal(t, h.transferSeq, h.proofs[0].MaxRetrySeq)
	h.encodeErr = nil
	require.Equal(t, "deferred", h.run(t, e)[0].Label)
	require.Len(t, h.events, 2)
	require.Equal(t, 1, h.encodes)
	require.Equal(t, 2, h.transfers)
}

func TestRetryNeverCreatesRecursiveTransfer(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := rawEnvelope(h.p)
	e.Retry = true
	e = h.at(e, 10)
	h.encodeErr = ErrPoolUnavailable
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	require.Len(t, h.selections[10], 2)
	require.Equal(t, Encoding, h.selections[10][1].Kind)
	require.Len(t, h.events, 1)
	require.Empty(t, h.proofs)
	require.Empty(t, h.replies)
	h.encodeErr = nil
	h.productErr = ErrProductUnavailable
	require.NoError(t, h.run(t, e)[0].Err)
	require.Equal(t, 1, h.decodes)
	require.Equal(t, 2, h.encodes)
	require.Equal(t, h.encodeInput[0].Data, h.encodeInput[1].Data)
	require.Zero(t, h.transfers)
	require.Len(t, h.events, 1)
	require.Len(t, h.replies, 1)
	require.Len(t, h.proofs, 1)
	require.Equal(t, int64(110), h.proofs[0].Position.PhysicalSequence)
	require.Equal(t, []int64{101}, h.proofs[0].MaxEventSeq)
	require.Zero(t, h.proofs[0].MaxRetrySeq)
}
