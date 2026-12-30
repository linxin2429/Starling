package data

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type measuredStore struct {
	planStore
	reads [32]atomic.Int64
	heads atomic.Int64
	fail  error
}

type probeStore struct {
	*measuredStore
	calls  atomic.Int64
	high   int64
	proven bool
	err    error
}

func (s *probeStore) IngressProgress(context.Context, ingest.Guard, int64) (int64, bool, error) {
	s.calls.Add(1)
	return s.high, s.proven, s.err
}

func TestFreshOnlyForProvenReports(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	store := &probeStore{measuredStore: &measuredStore{planStore: h.store}, high: 7, proven: true}
	h.store = store
	h.mem.lookupErr = errors.New("必须精确查头")
	e := h.e
	e.Topic, e.ProductKey, e.DeviceName = "/sys/Product1/meter1/thing/property/post", "Product1", "meter1"
	e.NumDelivered = 1
	ctx := t.Context()
	open := h.OpenPartition(ctx, 0)
	s, d, err := open(e)
	require.NoError(t, err)
	require.Nil(t, d)
	s.Release()
	require.Zero(t, store.heads.Load())
	for _, change := range []func(*biz.Envelope){
		func(v *biz.Envelope) { v.NumDelivered = 0 },
		func(v *biz.Envelope) { v.NumDelivered = 2 },
		func(v *biz.Envelope) { v.Delivery.Sequence, v.Delivery.PhysicalSequence = 7, 7 },
		func(v *biz.Envelope) { v.Delivery.Sequence, v.Delivery.PhysicalSequence = 4097, 4097 },
		func(v *biz.Envelope) { v.Delivery.PhysicalSequence, v.Delivery.Replay = 9, true },
		func(v *biz.Envelope) { v.Topic = h.e.Topic },
		func(v *biz.Envelope) { v.Topic = "/sys/Product1/meter1/user/x" },
		func(v *biz.Envelope) { v.Simulated = true },
		func(v *biz.Envelope) { *v = h.retry(phaseDecode, [32]byte{1}) },
	} {
		v := e
		v.Delivery = new(*e.Delivery)
		change(&v)
		_, _, err = open(v)
		require.ErrorIs(t, err, h.mem.lookupErr)
	}
	require.EqualValues(t, 1, store.calls.Load())
	store.proven = false
	_, _, err = h.Open(ctx, e)
	require.ErrorIs(t, err, h.mem.lookupErr)
	store.err = context.DeadlineExceeded
	_, _, err = h.Open(ctx, e)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.EqualValues(t, 3, store.calls.Load())
	require.Zero(t, h.budget.ordinary)
}

func (s *measuredStore) Lookup(ctx context.Context, g ingest.Guard, seq int64, phase string,
	hold ...func(int) error,
) (ingest.Plan, bool, error) {
	s.heads.Add(1)
	return s.planStore.Lookup(ctx, g, seq, phase, hold...)
}

func (s *measuredStore) ReadGuard(ctx context.Context, epoch string, p int) (ingest.Guard, error) {
	s.reads[p].Add(1)
	if p == 0 && s.fail != nil {
		return ingest.Guard{}, s.fail
	}
	return s.planStore.ReadGuard(ctx, epoch, p)
}

func TestBatchGuardRead(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	store := &measuredStore{planStore: h.store, fail: errors.New("分区 0 未收到确认")}
	h.store = store
	// 查头失败作为已通过边界读取的标记，每个实际位置都必须独立查头。
	h.mem.lookupErr = errors.New("无计划响应")
	pipe := biz.NewPipeline(biz.Dependencies{Clock: h.clock, Ingest: h.Ingest, Metrics: h.metrics}, 2, 32)
	var envs [64]biz.Envelope
	for j := range envs {
		e := h.e
		e.Delivery = new(*e.Delivery)
		e.Delivery.Partition = j % 2
		e.Delivery.Sequence, e.Delivery.PhysicalSequence = int64(j+1), int64(j+1)
		envs[j] = e
	}
	for round := range 2 {
		results := pipe.HandleBatch(t.Context(), envs[:])
		for j, result := range results {
			if j%2 == 0 && round == 0 {
				require.ErrorIs(t, result.Err, store.fail)
			} else {
				require.ErrorIs(t, result.Err, h.mem.lookupErr)
			}
		}
		for p := range h.cfg.Partitions {
			require.EqualValues(t, round+1, store.reads[p].Load())
		}
		store.fail = nil
	}
	require.EqualValues(t, 32+64, store.heads.Load())
	require.Zero(t, h.budget.ordinary)
}

func TestBatchGuardRetiredDuringSelection(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		open := h.OpenPartition(ctx, 0)
		wrong := h.e
		wrong.Delivery = new(*wrong.Delivery)
		wrong.Delivery.Partition = 1
		_, _, err := open(wrong)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		wrong.Delivery.Partition, wrong.Delivery.Epoch = 0, "wrong"
		_, _, err = open(wrong)
		require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
		first, _, err := open(h.e)
		require.NoError(t, err)
		defer first.Release()
		g := &h.mem.guards[0]
		g.GuardSeq++
		g.RetiredThrough = h.e.Delivery.Sequence
		h.mem.verificationErr = ingest.ErrConflict
		newer, d, err := h.Open(t.Context(), h.e)
		require.NoError(t, err)
		defer newer.Release()
		require.Equal(t, biz.Finished, d.Kind)
		chosen, err := first.Select(ctx, h.d, false)
		require.ErrorIs(t, err, ingest.ErrConflict)
		require.Nil(t, chosen)
		require.Len(t, h.mem.checks, 1)
		cancel()
		_, _, err = open(h.e)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestFullUplinkWindowFlushesImmediately(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	v := &h.parts[0].verify
	g := h.baseline.Guards[0]
	first, _ := v.enqueue(g, ingest.Plan{Data: []byte{1}})
	for n := 1; n < 2*64; n++ {
		b, leader := v.enqueue(g, ingest.Plan{Data: []byte{1}})
		require.False(t, leader)
		require.Same(t, first, b)
	}
	select {
	case <-first.full:
	default:
		t.Fatal("两批上行全部在等校验，仍需等待定时器")
	}
}

func TestSignalGuardIsNotShared(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	open := h.OpenPartition(t.Context(), 0)
	s, _, err := open(h.e)
	require.NoError(t, err)
	defer s.Release()
	e := h.e
	e.Kind = biz.Delivered
	h.mem.guards[0].GuardSeq++
	h.mem.guards[0].RetiredThrough = e.Delivery.Sequence
	_, d, err := open(e)
	require.NoError(t, err)
	require.Equal(t, biz.Finished, d.Kind)
}

func TestReplayGuardUsesLatestBlock(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	open := h.OpenPartition(t.Context(), 0)
	h.mem.guards[0].GuardSeq, h.mem.guards[0].RetiredThrough = 7, 4096
	e := h.e
	e.Delivery = new(*e.Delivery)
	e.Delivery.Sequence, e.Delivery.PhysicalSequence = 8193, 8193
	first, _, err := open(e)
	require.NoError(t, err)
	defer first.Release()
	e.Delivery = new(*h.e.Delivery)
	e.Delivery.Replay, e.Delivery.PhysicalSequence, e.NumDelivered = true, 5000, 2
	_, _, err = open(e)
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	h.mem.guards[0].GuardSeq, h.mem.guards[0].RetiredThrough = 9, 8192
	late, d, err := open(e)
	require.NoError(t, err)
	defer late.Release()
	require.Equal(t, biz.Finished, d.Kind)
	require.Empty(t, h.mem.selected)
	require.Empty(t, h.mem.checks)
}

type missingHeadStore struct {
	planStore
	onMissing func()
}

func (s missingHeadStore) Lookup(ctx context.Context, g ingest.Guard, seq int64, phase string,
	hold ...func(int) error,
) (ingest.Plan, bool, error) {
	p, ok, err := s.planStore.Lookup(ctx, g, seq, phase, hold...)
	if !ok && err == nil {
		s.onMissing()
	}
	return p, ok, err
}

func TestBatchMissingHeadAfterRetirement(t *testing.T) {
	t.Parallel()
	for _, mode := range []string{"replay", "decode", "reply", "unproven", "readError"} {
		t.Run(mode, func(t *testing.T) {
			h := newPlanFixture(t)
			open := h.OpenPartition(t.Context(), 0)
			first, _, err := open(h.e)
			require.NoError(t, err)
			defer first.Release()
			e := h.e
			e.Delivery = new(*e.Delivery)
			e.Delivery.PhysicalSequence, e.Delivery.Replay = 77, true
			e.NumDelivered = 2
			h.store = missingHeadStore{h.store, func() {
				g := &h.mem.guards[0]
				g.GuardSeq, g.RetiredThrough = 45, 77
				if mode == "readError" {
					h.mem.guardErr = context.DeadlineExceeded
				}
			}}
			switch mode {
			case "decode", "reply":
				e = h.retry(mode, [32]byte{2})
			case "unproven":
				e.NumDelivered = 1
			}
			s, d, err := open(e)
			switch mode {
			case "unproven":
				require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
			case "readError":
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.False(t, biz.Permanent(err))
			default:
				require.NoError(t, err)
				defer s.Release()
				require.Equal(t, biz.Finished, d.Kind)
			}
			require.Empty(t, h.mem.selected)
			require.Empty(t, h.mem.checks)
		})
	}
}

func TestReadBackUsesVerifiedBuffer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		// 两次候选完全相同，第二次查空后条件写失败，存储交回第一次选定的缓冲。
		for round := range 2 {
			h.mem.denyLookup = round > 0
			s, previous := h.open(t, h.e)
			require.Nil(t, previous)
			d, err := s.Select(t.Context(), h.d, false)
			require.NoError(t, err)
			wire, err := decodePlan(h.mem.checks[round][0].Data)
			require.NoError(t, err)
			require.Same(t, &wire.Outputs[0].Body[0], &d.Events[0].Frozen.Body[0])
			s.Release()
		}
		require.Zero(t, h.budget.ordinary)
	})
}

func TestReplyHeadRetiredBetweenReads(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	h.toEncode()
	open := h.OpenPartition(t.Context(), 0)
	first, _, err := open(h.e)
	require.NoError(t, err)
	defer first.Release()
	plan := planFor(t, first.(*planSession), &h.d)
	h.mem.selected[testKey{8, phaseIngress}] = plan
	retry := h.retry(phaseReply, [32]byte{1})
	_, _, err = open(retry)
	require.ErrorIs(t, err, biz.ErrEnvelopeInvalid)
	h.store = missingHeadStore{h.store, func() {
		h.mem.guards[0].GuardSeq++
		h.mem.guards[0].RetiredThrough = retry.Delivery.Sequence
	}}
	s, d, err := open(retry)
	require.NoError(t, err)
	defer s.Release()
	require.Equal(t, biz.Finished, d.Kind)
	require.Empty(t, h.mem.checks)
}

func TestSingleOutputSelectedBytes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		s, _ := h.open(t, h.e)
		defer s.Release()
		ctx := t.Context()
		d, err := s.Select(ctx, h.d, false)
		require.NoError(t, err)
		p := h.mem.selected[testKey{8, phaseIngress}]
		raw, err := decodePlan(p.Data)
		require.NoError(t, err)
		var canonical eventv1.ProcessingPlan
		require.NoError(t, proto.Unmarshal(p.Data, &canonical))
		body, err := proto.MarshalOptions{Deterministic: true}.Marshal(&canonical)
		require.NoError(t, err)
		require.Equal(t, body, p.Data)
		require.Same(t, &raw.Outputs[0].Body[0], &d.Events[0].Frozen.Body[0])
		require.Len(t, h.mem.checks, 1)
		require.Equal(t, p.Digest, h.mem.checks[0][0].Digest)
		// 争用时即便本地候选合法，也不能代替存储交回的损坏赢家。
		h.mem.denyLookup = true
		for _, change := range []func(*ingest.Plan){
			func(x *ingest.Plan) { x.Sequence++ },
			func(x *ingest.Plan) { x.Phase = phaseDecode },
			func(x *ingest.Plan) { x.Digest[0]++ },
			func(x *ingest.Plan) {
				x.Data = []byte{0xff}
				x.Digest = sha256.Sum256(x.Data)
			},
		} {
			bad := p
			change(&bad)
			h.mem.selected[testKey{8, phaseIngress}] = bad
			loser, _ := h.open(t, h.e)
			got, err := loser.Select(ctx, h.d, false)
			loser.Release()
			require.Nil(t, got)
			require.ErrorIs(t, err, biz.ErrEventInvalid)
			require.Len(t, h.mem.checks, 1)
		}
	})
}
