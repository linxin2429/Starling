package biz

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
)

type ingestDouble struct {
	*fixture
	epoch                               string
	selections                          map[int64][]Decision
	proofs                              []Completion
	openErr, selectErr, receiptErr      error
	winner                              *Decision
	missingAck, missingProof, panicOpen bool
	released, transfers                 int
	transferSeq                         int64
}

func newIngestDouble(t *testing.T) *ingestDouble {
	t.Helper()
	h := &ingestDouble{
		fixture: newFixture(t), epoch: idgen.NewString(), selections: make(map[int64][]Decision), transferSeq: 7,
	}
	h.pipe.Ingest = h
	h.pipe.Publisher = h
	return h
}

func (h *ingestDouble) at(e Envelope, n int64) Envelope {
	e.Delivery = &InputPosition{SourcePosition: SourcePosition{Epoch: h.epoch, Sequence: n}, PhysicalSequence: n}
	if e.Retry {
		e.Delivery.Pool, e.Delivery.Phase = "p0", "decode"
		e.Delivery.PhysicalSequence += 100
	}
	return e
}

func (h *ingestDouble) OpenPartition(context.Context, int) OpenPlan { return h.open }

func (h *ingestDouble) open(e Envelope) (PlanSession, *Decision, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.panicOpen {
		panic("open")
	}
	if h.openErr != nil {
		return nil, nil, h.openErr
	}
	n := e.Delivery.Sequence
	s := &sessionDouble{h: h, n: n}
	if decisions := h.selections[n]; len(decisions) > 0 {
		d := decisions[len(decisions)-1]
		return s, &d, nil
	}
	return s, nil, nil
}

func (h *ingestDouble) Confirm(_ context.Context, items []Completion) []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.missingProof {
		return nil
	}
	errs := make([]error, len(items))
	for i := range items {
		errs[i] = h.receiptErr
		if errs[i] == nil {
			h.proofs = append(h.proofs, items[i])
		}
	}
	return errs
}

func (h *ingestDouble) PublishEvents(ctx context.Context, events []Event) []Published {
	res := h.fixture.PublishEvents(ctx, events)
	if h.missingAck {
		return res
	}
	for i := range res {
		res[i].Sequence = int64(101 + i)
		res[i].Partition = i % 2
	}
	return res
}

type sessionDouble struct {
	h    *ingestDouble
	n    int64
	once sync.Once
}

func (s *sessionDouble) Select(_ context.Context, d Decision, reply bool) (*Decision, error) {
	h := s.h
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.selectErr != nil {
		return nil, h.selectErr
	}
	if reply && len(h.selections[s.n]) != 1 {
		return nil, ErrEventInvalid
	}
	if h.winner != nil {
		d = *h.winner
	}
	h.selections[s.n] = append(h.selections[s.n], d)
	return &d, nil
}

func (s *sessionDouble) Transfer(context.Context) (int64, error) {
	h := s.h
	h.mu.Lock()
	defer h.mu.Unlock()
	h.transfers++
	return h.transferSeq, h.deferErr
}

func (s *sessionDouble) Release() {
	s.once.Do(func() {
		s.h.mu.Lock()
		defer s.h.mu.Unlock()
		s.h.released++
	})
}

func TestSelectedBeforePublication(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := h.at(sampleEnv(h.p, "thing/batch/post", batchPayload(3)), 2)
	h.publishErr = ErrProcessing
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	require.Len(t, h.events, 3)
	require.Len(t, h.selections[2], 1)
	require.Empty(t, h.replies)
	require.Empty(t, h.proofs)
	require.Empty(t, h.codes)
	h.publishErr = nil
	h.productErr = ErrProductUnavailable
	h.p.Config.LateThreshold = time.Hour
	h.receiptErr = ErrProcessing
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	require.Len(t, h.events, 6)
	require.Empty(t, h.proofs)
	h.receiptErr = nil
	require.Equal(t, "ok", h.run(t, e)[0].Label)
	require.Len(t, h.resolved, 1)
	require.Equal(t, 1, h.reads)
	require.Len(t, h.proofs, 1)
	require.Equal(t, []int64{103, 102}, h.proofs[0].MaxEventSeq)
	require.Equal(t, *e.Delivery, h.proofs[0].Position)
	require.Equal(t, h.events[:3], h.events[6:])
	require.Equal(t, 3, h.released)
	require.Equal(t, 6, h.points["rule.eligible"])
}

func TestResumeSplitPlan(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"history", "pack"} {
		h := newIngestDouble(t)
		e := h.at(sampleEnv(h.p, "thing/"+method+"/post", "{}"), 4)
		child := Identity{DeviceID: idgen.New(), TenantID: e.TenantID, ProductID: idgen.New(), GatewayID: e.DeviceID}
		h.selections[4] = []Decision{{
			Kind: Decided, Config: h.p.Config, Code: alink.CodeOK,
			Subjects: []PlanSubject{{DeviceID: child.DeviceID, ProductID: child.ProductID, ModelVersion: 3}},
			Events: []Event{{
				MID: e.MID, Identity: child, Backfill: true, Points: []Point{{Identifier: "power"}},
				Source: e.Delivery.SourcePosition, ReceiveTime: e.ReceiveTime, EventTime: e.ReceiveTime.Add(-time.Hour),
			}},
		}}
		h.productErr = ErrProductUnavailable
		require.NoError(t, h.run(t, e)[0].Err)
		require.Empty(t, h.resolved)
		require.Len(t, h.events, 1)
		require.Equal(t, child, h.events[0].Identity)
		require.Len(t, h.proofs, 1)
		if method == "history" {
			require.Empty(t, h.live)
		} else {
			require.Len(t, h.live, 1)
		}
	}
}

func TestWinnerSupplantsCandidate(t *testing.T) {
	t.Parallel()
	for _, kind := range []Disposition{Transfer, Finished, Decided} {
		h := newIngestDouble(t)
		h.winner = &Decision{Kind: kind, Code: alink.CodeUnsupported, Reason: "winner", Pool: "p0"}
		e := h.at(sampleEnv(h.p, "thing/property/post", postBody), 2)
		r := h.run(t, e)[0]
		require.NoError(t, r.Err)
		require.Empty(t, h.events)
		require.Empty(t, h.replies)
		require.Empty(t, h.codes)
		require.Len(t, h.proofs, 1)
		if kind == Transfer {
			require.Equal(t, "deferred", r.Label)
			require.Equal(t, h.transferSeq, h.proofs[0].MaxRetrySeq)
		}
	}
}

func TestNoIncompleteEvidence(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(h *ingestDouble, e *Envelope)
		want   error
	}{
		{"缺来源", func(_ *ingestDouble, e *Envelope) { e.Delivery = nil }, ErrEnvelopeInvalid},
		{"损坏", func(h *ingestDouble, _ *Envelope) { h.openErr = ErrEventInvalid }, ErrEventInvalid},
		{"异常", func(h *ingestDouble, _ *Envelope) { h.panicOpen = true }, ErrHandlerPanic},
		{"选择失败", func(h *ingestDouble, _ *Envelope) { h.selectErr = ErrProcessing }, ErrProcessing},
		{"确认无位置", func(h *ingestDouble, _ *Envelope) { h.missingAck = true }, ErrProcessing},
		{"缺凭证", func(h *ingestDouble, _ *Envelope) { h.missingProof = true }, ErrProcessing},
		{"平台失败", func(h *ingestDouble, _ *Envelope) { h.productErr = ErrProductUnavailable }, ErrProductUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newIngestDouble(t)
			e := h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
			tc.change(h, &e)
			require.ErrorIs(t, h.run(t, e)[0].Err, tc.want)
			require.Empty(t, h.proofs)
			if len(h.selections) == 0 {
				require.Empty(t, h.events)
				require.Empty(t, h.replies)
			}
		})
	}
}

func TestNoEarlyCommandReply(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	h.p.Model.Err = ErrProductUnavailable
	e := h.at(sampleEnv(h.p, "thing/property/get_reply", `{"id":"a","code":200,"data":{"power":8}}`), 3)
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProductUnavailable)
	require.Empty(t, h.events)
	require.Empty(t, h.proofs)
	require.Empty(t, h.selections)
	h.p.Model.Err = nil
	require.NoError(t, h.run(t, e)[0].Err)
	require.Len(t, h.events, 2)
	require.NotNil(t, h.events[0].Command)
	require.True(t, h.events[1].Points[0].RuleEligible)
}

func TestIngestDeviceDuplicates(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	e := h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
	other := h.at(e, 3)
	other.MID = idgen.New()
	h.publishErr = ErrProcessing
	res := h.run(t, e, other)
	require.ErrorIs(t, res[0].Err, ErrProcessing)
	require.ErrorIs(t, res[1].Err, ErrProcessing)
	require.Empty(t, h.selections[3])
	require.Empty(t, h.proofs)

	h = newIngestDouble(t)
	e = h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
	other = h.at(e, 3)
	other.MID = idgen.New()
	res = h.run(t, e, other)
	require.Equal(t, []Result{{Label: "ok"}, {Label: "duplicate"}}, res)
	require.Len(t, h.events, 1)
	require.Len(t, h.replies, 2)
	require.True(t, h.selections[3][0].Duplicate)
	require.Len(t, h.proofs, 2)
	require.Empty(t, h.proofs[1].MaxEventSeq)
}

func TestIngestStatusAndDelivery(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	online := h.at(lifecycle(h.p, Connect, ""), 7)
	delivered := h.at(lifecycle(h.p, Delivered, ""), 8)
	delivered.DownlinkMID = idgen.NewString()
	results := h.run(t, online, delivered)
	require.Equal(t, []Result{{Label: "ok"}, {Label: "ok"}}, results)
	require.Empty(t, h.selections)
	require.Len(t, h.proofs, 2)
	require.Equal(t, []int64{101}, h.proofs[0].MaxEventSeq)
	require.Equal(t, []int64{0, 102}, h.proofs[1].MaxEventSeq)
}

func TestRestoredPrimaryDrivesDeviceDuplicates(t *testing.T) {
	t.Parallel()
	for _, reverse := range []bool{false, true} {
		h := newIngestDouble(t)
		first := h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
		other := h.at(first, 3)
		other.MID = idgen.New()
		h.publishErr = ErrProcessing
		batch := []Envelope{first, other}
		for range 2 {
			before := len(h.events)
			for _, res := range h.run(t, batch...) {
				require.ErrorIs(t, res.Err, ErrProcessing)
			}
			require.Len(t, h.events, before+1)
			require.Empty(t, h.proofs)
			require.Len(t, h.selections[1], 1)
			require.True(t, h.selections[1][0].RecordDedup)
			require.Empty(t, h.selections[3])
			if reverse {
				batch[0], batch[1] = other, first
			}
		}
		h.publishErr = nil
		before := len(h.events)
		require.ElementsMatch(t, []Result{{Label: "ok"}, {Label: "duplicate"}}, h.run(t, batch...))
		require.Len(t, h.events, before+1)
		require.Equal(t, first.MID, h.events[before].MID)
		require.Len(t, h.selections[3], 1)
		require.True(t, h.selections[3][0].Duplicate)
		require.Len(t, h.proofs, 2)
		for i, proof := range h.proofs {
			require.Equal(t, batch[i].Delivery.PhysicalSequence, proof.Position.PhysicalSequence)
			if proof.Position.Sequence == 1 {
				require.NotEmpty(t, proof.MaxEventSeq)
			} else {
				require.Empty(t, proof.MaxEventSeq)
			}
		}
	}
}

func TestRestoredIndependentDecisionsRemainFrozen(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	first := h.at(sampleEnv(h.p, "thing/property/post", postBody), 1)
	other := h.at(first, 3)
	other.MID = idgen.New()
	h.publishErr = ErrProcessing
	require.ErrorIs(t, h.run(t, first)[0].Err, ErrProcessing)
	require.ErrorIs(t, h.run(t, other)[0].Err, ErrProcessing)
	h.publishErr = nil
	before := len(h.events)
	require.Equal(t, []Result{{Label: "ok"}, {Label: "ok"}}, h.run(t, other, first))
	require.Len(t, h.events, before+2)
	require.Equal(t, other.MID, h.events[before].MID)
	require.Equal(t, first.MID, h.events[before+1].MID)
	for _, proof := range h.proofs {
		require.NotEmpty(t, proof.MaxEventSeq)
	}
}

func TestClosedSignalsOnlyProduceTechnicalReceipt(t *testing.T) {
	t.Parallel()
	h := newIngestDouble(t)
	online := h.at(lifecycle(h.p, Connect, ""), 7)
	online.Delivery.PhysicalSequence, online.Delivery.Replay, online.NumDelivered = 77, true, 2
	h.selections[7] = []Decision{{Kind: Finished}}
	require.Equal(t, []Result{{Label: "ok"}}, h.run(t, online))
	require.Empty(t, h.events)
	require.Len(t, h.proofs, 1)
	require.Empty(t, h.proofs[0].MaxEventSeq)
	require.EqualValues(t, 77, h.proofs[0].Position.PhysicalSequence)
	h.selections[7] = []Decision{{Kind: Decided}}
	require.ErrorIs(t, h.run(t, online)[0].Err, ErrProcessing)
	require.Len(t, h.proofs, 1)
}
