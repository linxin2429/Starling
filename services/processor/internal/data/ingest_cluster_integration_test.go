//go:build integration

package data

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func clusterConn(t testing.TB, url string, pending int) *mq.Conn {
	t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	cfg.AsyncMaxPending = pending
	var conn *mq.Conn
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		var err error
		conn, err = mq.Connect(ctx, cfg, mq.WithNATSOptions(nats.IgnoreDiscoveredServers()))
		assert.NoError(c, err)
	}, 45*time.Second, 250*time.Millisecond)
	t.Cleanup(func() { assert.NoError(t, conn.Close(context.WithoutCancel(t.Context()))) })
	return conn
}

func TestIntegrationDisconnectWhileQueued(t *testing.T) {
	ctx := t.Context()
	url := mqtest.RunServer(t)
	business := clusterConn(t, url, mq.DefaultAsyncMaxPending)
	tech := clusterConn(t, url, IngestPending)
	h := newPlanFixture(t)
	readyCluster(t, business, h, 1)
	clk := clock.NewFake(time.Unix(1, 0))
	h.pub.clock = clk
	i, err := NewIngest(ctx, tech, h.pub, IngestOptions{
		Sources: h.cfg, BlockSize: h.block, Gates: h.budget.gates,
		Baseline: h.baseline, Business: business, Replicas: 1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, i.Drain(context.WithoutCancel(ctx))) })
	done := make(chan error, 1)
	go func() {
		_, writeErr := i.store.Select(ctx, h.baseline.Guards[0], 1, phaseIngress, []byte("pending"))
		done <- writeErr
	}()
	require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	i.connectionEvent(mq.ConnEvent{Kind: mq.ConnDisconnected})
	clk.Advance(time.Second)
	writeErr := <-done
	stream, err := tech.JetStream().Stream(ctx, h.baseline.Plans[0].Name)
	require.NoError(t, err)
	require.Zero(t, stream.CachedInfo().State.Msgs)
	require.Error(t, writeErr)
}

func readyCluster(t testing.TB, conn *mq.Conn, h *ingestFixture, replicas int) jetstream.Consumer {
	t.Helper()
	ctx := t.Context()
	id, err := idgen.Parse(h.cfg.Epoch)
	require.NoError(t, err)
	o := mq.StreamOptions{Replicas: replicas, MaxBytes: 16 << 20}
	js := conn.JetStream()
	streams := make([]jetstream.StreamConfig, 0, 3+3*h.cfg.Partitions)
	streams = append(streams, mq.ProcGuardStream(id, o), mq.IngestReceiptsStream(o), mq.ScriptRetryStream(o))
	for p := range h.cfg.Partitions {
		streams = append(streams, mq.ProcPlanStream(id, p, o), mq.EventsStream(p, o), mq.UplinkStream(p, o))
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NoError(c, mq.EnsureStreams(ctx, js, streams...))
	}, 45*time.Second, 250*time.Millisecond)
	store := ingest.NewStore(conn)
	for p := range h.baseline.Guards {
		g := ingest.Guard{Epoch: h.cfg.Epoch, Partition: p, BlockSize: h.block}
		h.baseline.Guards[p], err = store.InitGuard(ctx, g)
		require.NoError(t, err)
	}
	b := &h.baseline
	all := make([]*ingest.Position, 0, 3+3*len(b.Guards))
	all = append(all, &b.ScriptRetry, &b.GuardStream, &b.Receipts)
	for p := range b.Guards {
		all = append(all, &b.Uplink[p], &b.Events[p], &b.Plans[p])
	}
	for _, pos := range all {
		s, err := js.Stream(ctx, pos.Name)
		require.NoError(t, err)
		info := s.CachedInfo()
		pos.CreatedAt, pos.LastSeq = info.Created, int64(info.State.LastSeq)
	}
	b.CapturedAt = h.clock.Now().UTC()
	require.NoError(t, b.Validate())
	interest, err := js.CreateOrUpdateConsumer(ctx, b.Events[0].Name, jetstream.ConsumerConfig{
		Durable: "proof-event-reader", AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	return interest
}

func (h *ingestFixture) produceUplink(t *testing.T, conn *mq.Conn) {
	t.Helper()
	h.uplinkAt(t, conn, 1)
}

func (h *ingestFixture) uplinkAt(t *testing.T, conn *mq.Conn, seq int64) {
	t.Helper()
	e := &h.e
	for mq.Partition(e.DeviceID, 2) != 0 {
		e.DeviceID = idgen.New()
	}
	e.ReceiveTime = h.clock.Now().UTC().Truncate(time.Millisecond)
	e.ProductKey, e.DeviceName = "Product1", "meter1"
	input := &eventv1.UplinkEnvelope{
		TenantId: e.TenantID.String(), ProductId: e.ProductID.String(), DeviceId: e.DeviceID.String(),
		Mid: e.MID.String(), Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		Topic: e.Topic, Node: e.Node, ConnectionId: e.ConnectionID, ReceiveTime: timestamppb.New(e.ReceiveTime),
		ProductKey: e.ProductKey, DeviceName: e.DeviceName, Epoch: 3, Payload: []byte("raw"),
	}
	b, err := proto.Marshal(input)
	require.NoError(t, err)
	e.Bytes = b
	ack, err := mq.NewPublisher(conn, mq.PublisherOptions{Service: "connector"}).Publish(t.Context(), mq.Event{
		ID: e.MID, Subject: mq.UplinkSubject(0), Type: mq.CETypeUplinkReceived, Time: e.ReceiveTime, Tenant: e.TenantID, Data: b,
	})
	require.NoError(t, err)
	require.Equal(t, h.baseline.Uplink[0].Name, ack.Stream)
	require.EqualValues(t, seq, ack.Sequence)
	e.Delivery.Sequence, e.Delivery.PhysicalSequence = seq, seq
}

// expandedDecision 构造一次合法批量展开后的候选。所有子项使用原身份，原始属性点早 61 秒，
// 其余事件含独立运行时生成的内容，确保第二次纯计算不能和赢家混片。
func (h *ingestFixture) expandedDecision(limit time.Duration) biz.Decision {
	d := h.d
	d.Config.LateThreshold = limit
	base := biz.Event{
		Identity: h.e.Identity, ReceiveTime: h.e.ReceiveTime, EventTime: h.e.ReceiveTime,
		Source: h.e.Delivery.SourcePosition,
	}
	first := base
	first.ModelVersion = d.Config.ModelVersion
	first.MID = h.e.MID
	first.Points = slices.Clone(d.Events[0].Points)
	first.Points[0].Time = h.e.ReceiveTime
	first.Points[1].Time = h.e.ReceiveTime.Add(-61 * time.Second)
	first.Points[1].RuleEligible = limit >= 61*time.Second
	d.Events = make([]biz.Event, maxOutputs)
	d.Events[0] = first
	marker := idgen.NewString()
	for i := 1; i < len(d.Events); i++ {
		ev := base
		ev.MID = idgen.Derive(h.e.MID, uint32(i))
		ev.Report = &biz.Report{
			ID: "notice", Level: "info",
			ParamsJSON: fmt.Sprintf(`{"run":%q,"item":%d,"text":%q}`, marker, i, strings.Repeat("a", 350)),
		}
		d.Events[i] = ev
	}
	return d
}

func (h *ingestFixture) processorAt(t testing.TB, business *mq.Conn, url string, slot int) *Ingest {
	t.Helper()
	tech := clusterConn(t, url, IngestPending)
	gates := make([]*biz.Gate, h.cfg.Partitions)
	for p := range gates {
		gates[p] = new(biz.Gate)
	}
	i, err := NewIngest(t.Context(), tech, h.pub, IngestOptions{
		Sources: h.cfg, BlockSize: h.block, Slot: slot, Gates: gates, Baseline: h.baseline,
		Replicas: 3, Business: business,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, i.Drain(context.WithoutCancel(t.Context()))) })
	return i
}

func reopen(t *testing.T, i *Ingest, e biz.Envelope) biz.Decision {
	t.Helper()
	var selected biz.Decision
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		s, d, err := i.Open(t.Context(), e)
		if !assert.NoError(c, err) {
			return
		}
		t.Cleanup(s.Release)
		if assert.NotNil(c, d) {
			selected = *d
		}
	}, 10*time.Second, 50*time.Millisecond)
	return selected
}

func selectCluster(t *testing.T, i *Ingest, s biz.PlanSession, e biz.Envelope, d biz.Decision) biz.Decision {
	t.Helper()
	t.Cleanup(s.Release)
	chosen, err := s.Select(t.Context(), d, false)
	if err != nil {
		// 宿主调度抖动会触发 50ms 校验截止。此时只能从完整已选头重新开始。
		require.ErrorIs(t, err, context.DeadlineExceeded)
		return reopen(t, i, e)
	}
	return *chosen
}

func TestIngestClusterPartialPublish(t *testing.T) {
	urls := mqtest.StartNATSCluster(t)
	ctx := t.Context()
	h := newPlanFixture(t)
	conn := clusterConn(t, urls[0], mq.DefaultAsyncMaxPending)
	h.pub.pub = mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"})
	t.Cleanup(func() { assert.NoError(t, h.pub.Drain(context.WithoutCancel(ctx))) })
	interest := readyCluster(t, conn, h, 3)
	h.produceUplink(t, conn)
	a, b := h.processorAt(t, conn, urls[0], 0), h.processorAt(t, conn, urls[1], 1)
	first, existing, err := a.Open(ctx, h.e)
	require.NoError(t, err)
	require.Nil(t, existing)
	second, existing, err := b.Open(ctx, h.e)
	require.NoError(t, err)
	require.Nil(t, existing)
	chosen := selectCluster(t, a, first, h.e, h.expandedDecision(time.Minute))
	require.Len(t, chosen.Events, maxOutputs)
	require.False(t, chosen.Events[0].Points[1].RuleEligible)
	store := ingest.NewStore(conn)
	g := h.baseline.Guards[0]
	p, ok, err := store.Lookup(ctx, g, 1, phaseIngress)
	require.NoError(t, err)
	require.True(t, ok)
	require.Greater(t, len(p.Data), planChunkBytes)
	partial := h.pub.PublishEvents(ctx, chosen.Events[:1])
	require.NoError(t, partial[0].Err)
	require.EqualValues(t, 1, partial[0].Sequence)
	// 另一副本先前同样读空，按新阈值算出相反答案。争同一个头时只能读到第一份。
	loser := selectCluster(t, b, second, h.e, h.expandedDecision(2*time.Minute))
	compareFrozen(t, chosen, loser)
	restarted := h.processorAt(t, conn, urls[2], 2)
	recovered := reopen(t, restarted, h.e)
	compareFrozen(t, chosen, recovered)
	confirmed := h.pub.PublishEvents(ctx, recovered.Events)
	require.Len(t, confirmed, maxOutputs)
	for _, pub := range confirmed {
		require.NoError(t, pub.Err)
		require.Zero(t, pub.Partition)
	}
	require.Equal(t, partial[0].Sequence, confirmed[0].Sequence)
	mqtest.WaitPending(t, interest, maxOutputs)
	complete := biz.Completion{Position: *h.e.Delivery, MaxEventSeq: []int64{confirmed[len(confirmed)-1].Sequence, 0}}
	require.NoError(t, restarted.Confirm(ctx, []biz.Completion{complete})[0])
	h.checkReceiptAndGuard(t, conn, p)
}

func compareFrozen(t *testing.T, want, got biz.Decision) {
	t.Helper()
	require.Equal(t, time.Minute, got.Config.LateThreshold)
	require.Len(t, got.Events, len(want.Events))
	require.False(t, got.Events[0].Points[1].RuleEligible)
	for index := range want.Events {
		a, b := want.Events[index].Frozen, got.Events[index].Frozen
		require.Equal(t, a.Subject, b.Subject)
		require.Equal(t, a.Body, b.Body)
		require.Equal(t, a.Headers, b.Headers)
	}
}

func (h *ingestFixture) checkReceiptAndGuard(t *testing.T, conn *mq.Conn, plan ingest.Plan) {
	t.Helper()
	ctx := t.Context()
	stream, err := conn.JetStream().Stream(ctx, mq.StreamIngestReceipts)
	require.NoError(t, err)
	msg, err := stream.GetLastMsgForSubject(ctx, mq.IngestReceiptSubject(0))
	require.NoError(t, err)
	b, err := h.cfg.Decode(&mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, b.SourceSequences)
	require.Equal(t, []int64{maxOutputs, 0}, b.MaxEventSeq)
	store := ingest.NewStore(conn)
	old := h.baseline.Guards[0]
	_, err = store.AdvanceGuard(ctx, old, 1)
	require.NoError(t, err)
	require.ErrorIs(t, store.Verify(ctx, old, 0, []ingest.Plan{plan}), ingest.ErrConflict)
}

func TestIngestClusterIdentitySwap(t *testing.T) {
	first, other := mqtest.StartNATS(t), mqtest.StartNATS(t)
	a := clusterConn(t, first, mq.DefaultAsyncMaxPending)
	b := clusterConn(t, other, IngestPending)
	h, twin := newPlanFixture(t), newPlanFixture(t)
	twin.cfg.Epoch, twin.baseline.Epoch = h.cfg.Epoch, h.cfg.Epoch
	interest := readyCluster(t, a, h, 1)
	readyCluster(t, b, twin, 1)
	require.Equal(t, h.baseline.Guards, twin.baseline.Guards)
	require.NotEqual(t, h.baseline.Receipts.CreatedAt, twin.baseline.Receipts.CreatedAt)
	h.produceUplink(t, a)
	h.pub.pub = mq.NewPublisher(a, mq.PublisherOptions{Service: "processor"})
	opts := IngestOptions{
		Sources: h.cfg, BlockSize: h.block, Gates: h.budget.gates,
		Baseline: h.baseline, Business: a, Replicas: 1,
	}
	ctx := t.Context()
	_, err := NewIngest(ctx, b, h.pub, opts)
	require.ErrorIs(t, err, errIdentityChanged)
	require.ErrorContains(t, err, "技术连接")

	cfg := mq.DefaultConfig()
	cfg.Servers = []string{first, other}
	cfg.AsyncMaxPending = IngestPending
	tech, err := mq.Connect(ctx, cfg, mq.WithNATSOptions(nats.DontRandomize(), nats.ReconnectBufSize(-1)))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, tech.Close(context.WithoutCancel(ctx))) })
	require.Equal(t, a.NATS().ConnectedServerId(), tech.NATS().ConnectedServerId())
	i, err := NewIngest(ctx, tech, h.pub, opts)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, i.Drain(context.WithoutCancel(ctx))) })
	// 业务连接在同一集群重连，只有双端重新校验成功才能继续。
	reconnectTo(t, i, a, a.NATS().ConnectedServerId())
	require.Eventually(t, func() bool {
		i.revalidate(ctx)
		return i.Check(ctx) == nil && !opts.Gates[0].Paused()
	}, 5*time.Second, 20*time.Millisecond)
	session, _, err := i.Open(ctx, h.e)
	require.NoError(t, err)
	defer session.Release()
	reconnectTo(t, i, tech, b.NATS().ConnectedServerId())
	require.ErrorIs(t, i.verifySources(ctx), errIdentityChanged)
	assertNoIngestEffects(t, h, i, session, interest, a, b)
	// 已证明来源被替换，即使又切回原地址也不能让旧进程自动继续。
	reconnectTo(t, i, tech, a.NATS().ConnectedServerId())
	require.ErrorIs(t, i.verifySources(ctx), errIdentityChanged)
	require.True(t, opts.Gates[0].Paused())
}

func reconnectTo(t *testing.T, i *Ingest, conn *mq.Conn, server string) {
	t.Helper()
	counter := conn.NATS().Stats().Reconnects
	require.NoError(t, conn.NATS().ForceReconnect())
	require.Eventually(t, func() bool {
		return conn.NATS().Stats().Reconnects > counter && conn.NATS().ConnectedServerId() == server &&
			i.budget.gates[0].Paused() && i.Check(t.Context()) != nil
	}, 8*time.Second, 20*time.Millisecond)
}

func assertNoIngestEffects(t *testing.T, h *ingestFixture, i *Ingest, s biz.PlanSession,
	interest jetstream.Consumer, a, b *mq.Conn,
) {
	t.Helper()
	ctx := t.Context()
	_, err := s.Select(ctx, h.d, false)
	require.ErrorIs(t, err, biz.ErrProcessing)
	require.ErrorIs(t, h.pub.PublishEvents(ctx, h.d.Events)[0].Err, biz.ErrProcessing)
	require.ErrorIs(t, i.Confirm(ctx, []biz.Completion{h.complete(1, 0, "")})[0], biz.ErrProcessing)
	pipe := biz.NewPipeline(biz.Dependencies{Clock: h.clock, Metrics: h.metrics, Ingest: i}, 1, 1)
	result := pipe.HandleBatch(ctx, []biz.Envelope{h.e})
	require.ErrorIs(t, result[0].Err, biz.ErrProcessing)
	info, err := interest.Info(ctx)
	require.NoError(t, err)
	require.Zero(t, info.NumPending)
	for _, conn := range []*mq.Conn{a, b} {
		for _, name := range []string{h.baseline.Plans[0].Name, mq.StreamIngestReceipts} {
			stream, err := conn.JetStream().Stream(ctx, name)
			require.NoError(t, err)
			require.Zero(t, stream.CachedInfo().State.Msgs)
		}
	}
}
