package data

import (
	"context"
	"crypto/sha256"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

type testKey struct {
	n     int64
	phase string
}

type memoryStore struct {
	mu                                                           sync.Mutex
	guards                                                       []ingest.Guard
	usage                                                        mq.StreamUsage
	guardErr, usageErr, lookupErr, selectionErr, verificationErr error
	selected                                                     map[testKey]ingest.Plan
	checks                                                       [][]ingest.Plan
	denyLookup                                                   bool
}

func (s *memoryStore) ReadGuard(_ context.Context, _ string, p int) (ingest.Guard, error) {
	return s.guards[p], s.guardErr
}

func (s *memoryStore) Usage(context.Context, int) (mq.StreamUsage, error) {
	return s.usage, s.usageErr
}

func (s *memoryStore) IngressProgress(context.Context, ingest.Guard, int64) (int64, bool, error) {
	return 0, false, nil
}

func (s *memoryStore) Lookup(_ context.Context, _ ingest.Guard, n int64, phase string,
	hold ...func(int) error,
) (ingest.Plan, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.selected[testKey{n, phase}]
	if s.denyLookup {
		return ingest.Plan{}, false, nil
	}
	if ok && len(hold) > 0 {
		if err := hold[0](len(p.Data)); err != nil {
			return ingest.Plan{}, false, err
		}
	}
	return p, ok, s.lookupErr
}

func (s *memoryStore) Select(_ context.Context, _ ingest.Guard, n int64, phase string, data []byte,
	hold ...func(int) error,
) (ingest.Plan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.selectionErr != nil {
		return ingest.Plan{}, s.selectionErr
	}
	k := testKey{n, phase}
	if p, exists := s.selected[k]; exists {
		return p, hold[0](len(p.Data))
	}
	p := ingest.Plan{Sequence: n, Phase: phase, Data: data, Digest: sha256.Sum256(data)}
	s.selected[k] = p
	return p, nil
}

func (s *memoryStore) Verify(_ context.Context, _ ingest.Guard, _ int, plans []ingest.Plan) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.checks = append(s.checks, slices.Clone(plans))
	return s.verificationErr
}

type ingestFixture struct {
	*Ingest
	mem   *memoryStore
	e     biz.Envelope
	d     biz.Decision
	probe *traceProbe
}

func newPlanFixture(t testing.TB) *ingestFixture {
	t.Helper()
	return partitionFixture(t, 2)
}

func partitionFixture(t testing.TB, partitions int) *ingestFixture {
	t.Helper()
	src := ingest.ReceiptConfig{Epoch: idgen.NewString(), Partitions: partitions, ScriptPools: []string{"p0", "p1"}}
	pos := func(name string) ingest.Position {
		return ingest.Position{Name: name, CreatedAt: time.Unix(1710000000, 0)}
	}
	b := ingest.Baseline{
		Epoch: src.Epoch, BlockSize: 4096, CapturedAt: time.Unix(1710000010, 0),
		ScriptRetry: pos(mq.StreamScriptRetry), GuardStream: pos(mq.StreamProcGuard),
	}
	b.GuardStream.LastSeq = int64(partitions)
	b.Receipts = pos(mq.StreamIngestReceipts)
	for p := range src.Partitions {
		b.Uplink = append(b.Uplink, pos(mq.PartitionStreamName(mq.StreamUplink, p)))
		b.Events = append(b.Events, pos(mq.PartitionStreamName(mq.StreamEvents, p)))
		b.Plans = append(b.Plans, pos(mq.PartitionStreamName(mq.StreamProcPlan, p)))
		b.Guards = append(b.Guards, ingest.Guard{
			Epoch: src.Epoch, Partition: p, BlockSize: b.BlockSize, GuardSeq: int64(p + 1),
		})
	}
	mem := &memoryStore{
		guards: slices.Clone(b.Guards), usage: mq.StreamUsage{HasLeader: true, MaxBytes: 1 << 30},
		selected: make(map[testKey]ingest.Plan),
	}
	clk := clock.Real()
	c := breaker(t, clk, "events", CircuitPolicy{Failures: 1})
	trace := new(traceProbe)
	streams := NewStreams(nil, c, mq.EventsStreamNames(partitions), time.Second, .05)
	pub := NewPublisher(trace, trace, clk, streams, streams, c.metrics)
	gates := make([]*biz.Gate, partitions+len(src.ScriptPools))
	for p := range gates {
		gates[p] = new(biz.Gate)
	}
	i, err := newIngest(mem, pub, IngestOptions{
		Sources: src, BlockSize: 4096, Slot: 7, Gates: gates, Baseline: b,
	})
	require.NoError(t, err)
	require.NoError(t, i.check(t.Context()))
	i.delivered = func(context.Context, int) (int64, error) { return 8, nil }
	i.receipts = newReceiptPublisher(nil)
	ev := sampleEvent()
	ev.State = nil
	ev.ModelVersion = 4
	ev.Source = biz.SourcePosition{Epoch: src.Epoch, Sequence: 8}
	ev.Points = []biz.Point{
		{Identifier: "power", Value: tsl.Value{Type: tsl.TypeInt, Int: 11}, Time: ev.ReceiveTime, RuleEligible: true},
		{Identifier: "voltage", Value: tsl.Value{Type: tsl.TypeInt, Int: 22}, Time: ev.ReceiveTime.Add(-2 * time.Minute)},
	}
	env := biz.Envelope{
		Identity: ev.Identity, MID: ev.MID, Kind: biz.Publish, ReceiveTime: ev.ReceiveTime,
		Topic: "/sys/Product1/meter1/thing/model/up_raw", Bytes: []byte("input envelope"),
		Node: "node", ConnectionID: "instance",
		Delivery: &biz.InputPosition{SourcePosition: ev.Source, PhysicalSequence: 8},
	}
	return &ingestFixture{Ingest: i, mem: mem, e: env, probe: trace, d: biz.Decision{
		Kind: biz.Decided, Code: alink.CodeOK, ReplyCode: alink.CodeOK, Events: []biz.Event{ev},
		Config: biz.ProductConfig{
			TenantID: ev.TenantID, ProductID: ev.ProductID, LateThreshold: time.Minute,
			Revision: 2, ModelVersion: 4, ScriptVersion: 5,
		},
	}}
}

func (i *Ingest) Open(ctx context.Context, e biz.Envelope) (biz.PlanSession, *biz.Decision, error) {
	if e.Delivery == nil {
		return nil, nil, biz.ErrEnvelopeInvalid
	}
	return i.OpenPartition(ctx, e.Delivery.Partition)(e)
}

func (h *ingestFixture) open(t testing.TB, e biz.Envelope) (*planSession, *biz.Decision) {
	t.Helper()
	session, d, err := h.Open(t.Context(), e)
	require.NoError(t, err)
	return session.(*planSession), d
}

func (h *ingestFixture) retry(phase string, digest [32]byte) biz.Envelope {
	e := h.e
	e.Retry = true
	e.Delivery = &biz.InputPosition{
		SourcePosition: h.e.Delivery.SourcePosition, PhysicalSequence: 3, Pool: "p0", Phase: phase, Digest: digest,
	}
	return e
}

func (h *ingestFixture) toEncode() {
	h.d.EncodeReply = true
	h.d.Reply = biz.Reply{
		Identity: h.e.Identity, Topic: h.e.Topic + "_reply", Node: h.e.Node, ConnectionID: h.e.ConnectionID,
		Payload: []byte("encode me"),
	}
}

func (h *ingestFixture) reply(kind biz.Disposition) biz.Decision {
	r := biz.Decision{
		Kind: kind, Config: h.d.Config, Reply: h.d.Reply, MaxEventSeq: []int64{0, 0},
		EncodeReply: kind != biz.Replied,
	}
	r.MaxEventSeq[mq.Partition(h.e.DeviceID, 2)] = 9
	if kind == biz.Transfer {
		r.Pool, r.Reason = "p0", "platform"
	}
	if kind == biz.Replied {
		r.Reply.Payload = []byte("reply")
	}
	return r
}
