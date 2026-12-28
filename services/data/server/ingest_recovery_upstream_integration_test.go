//go:build integration

package server

import (
	"crypto/sha256"
	"maps"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	dlqdata "github.com/linxin2429/Starling/services/data/internal/data/dlq"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

func (r *recoveryRig) consume(t *testing.T, stream, durable string) jetstream.Msg {
	t.Helper()
	sub, err := r.job.Inspector.Conn.JetStream().Consumer(t.Context(), stream, durable)
	require.NoError(t, err)
	m, err := sub.Next(jetstream.FetchMaxWait(2 * time.Second))
	require.NoError(t, err)
	return m
}

func (r *recoveryRig) upstreamSample(t *testing.T) (mq.Event, *eventv1.ProcessingPlan) {
	at := r.j.Clock.Now().UTC().Truncate(time.Millisecond)
	mid, tenant, product := idgen.New(), idgen.New(), idgen.New()
	raw, err := proto.Marshal(&eventv1.UplinkEnvelope{
		Mid: mid.String(), TenantId: tenant.String(), ProductId: product.String(), DeviceId: idgen.NewString(),
		ProductKey: "testprod", DeviceName: "demo", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, Simulated: true, ReceiveTime: timestamppb.New(at),
		Topic: "/sensors/report", Payload: []byte("sample"),
	})
	require.NoError(t, err)
	hash := sha256.Sum256(raw)
	ev := mq.Event{
		ID: mid, Time: at, Source: mq.SourceOf("device"), Tenant: tenant, Subject: mq.UplinkSimSubject(0),
		Type: mq.CETypeUplinkReceived, Data: raw,
	}
	plan := &eventv1.ProcessingPlan{
		FormatVersion: 1, Mid: mid.String(), SourceEpoch: r.j.Epoch.String(),
		SourcePartition: new(int32), SourceSeq: 1, Phase: "ingress", EnvelopeDigest: hash[:],
		TenantId: tenant.String(), ProductId: product.String(), LateThreshold: durationpb.New(time.Minute),
		Disposition: eventv1.ProcessingPlan_DISPOSITION_DEFERRED, ScriptPool: "fast",
	}
	return ev, plan
}

func (r *recoveryRig) isolate(t *testing.T, ev mq.Event, durable string) jetstream.Msg {
	t.Helper()
	ctx := t.Context()
	conn := r.job.Inspector.Conn
	pub := mq.NewPublisher(conn, mq.PublisherOptions{Service: "processor"})
	ack, err := pub.Publish(ctx, ev)
	require.NoError(t, err)
	require.EqualValues(t, 1, ack.Sequence)
	stream := ack.Stream
	original := r.consume(t, stream, durable)
	require.Equal(t, ev.Data, original.Data())
	msg := ev
	msg.Subject = mq.DLQSubject("processor", durable)
	msg.MsgID = "dlq-" + stream + "-1-" + durable
	msg.Header = nats.Header{
		mq.HeaderDLQSubject: {ev.Subject}, mq.HeaderDLQStream: {stream}, mq.HeaderDLQConsumer: {durable},
		mq.HeaderDLQSequence: {"1"}, mq.HeaderDLQTime: {ev.Time.Format(mq.TimeLayout)},
		mq.HeaderDLQReason: {"permanent:INVALID"}, mq.HeaderDLQDelivered: {"3"},
	}
	maps.Copy(msg.Header, ev.Header)
	ack, err = pub.Publish(ctx, msg)
	require.NoError(t, err)
	require.NoError(t, original.DoubleAck(ctx))
	e := pg.Evidence{DB: r.d.App, Clock: r.j.Clock}
	replay := dlqdata.NewStream(conn, mq.NewPublisher(conn, mq.PublisherOptions{Service: "data"}), dlqdata.ReplayOptions{
		Partitions: 1, ScriptPools: []string{"fast"}, Activation: e.Activation,
		Fence: dlqdata.ReplayGuard{Evidence: e, Conn: conn},
	})
	isolated, err := replay.Get(ctx, ack.Sequence)
	require.NoError(t, err)
	require.True(t, isolated.Replayable)
	dup, err := replay.Publish(ctx, isolated, 1)
	require.NoError(t, err)
	require.False(t, dup)
	next := r.consume(t, stream, durable)
	require.Equal(t, ev.Data, next.Data())
	return next
}

func (r *recoveryRig) receipt(t *testing.T, m jetstream.Msg, maxRetry int64) {
	ctx := t.Context()
	md, err := m.Metadata()
	require.NoError(t, err)
	require.EqualValues(t, 2, md.Sequence.Stream)
	batch := &eventv1.IngestReceiptBatch{
		Mid: idgen.NewString(), SourceEpoch: r.j.Epoch.String(),
		SourceKind:      eventv1.IngestReceiptBatch_SOURCE_KIND_UPLINK,
		Source:          &eventv1.IngestReceiptBatch_SourcePartition{SourcePartition: 0},
		SourceSequences: []int64{coverage.Sequence(md.Sequence.Stream)}, MaxRetrySeq: maxRetry, MaxEventSeq: []int64{0},
	}
	if md.Stream == mq.StreamScriptRetry {
		batch.SourceKind = eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY
		batch.Source = &eventv1.IngestReceiptBatch_ScriptPool{ScriptPool: "fast"}
	}
	config := proof.ReceiptConfig{Epoch: r.j.Epoch.String(), Partitions: 1, ScriptPools: []string{"fast"}}
	raw, err := config.Build(ctx, mq.NewBuilder("processor", r.j.Clock, nil), batch)
	require.NoError(t, err)
	_, err = r.job.Inspector.Conn.JetStream().PublishMsg(ctx, raw)
	require.NoError(t, err)
	require.NoError(t, m.DoubleAck(ctx))
	got := r.consume(t, mq.StreamIngestReceipts, "data-ingest-receipt")
	verified, err := config.Decode(&mq.Message{Subject: got.Subject(), Data: got.Data(), Header: got.Headers()})
	require.NoError(t, err)
	_, changed, err := r.j.Confirm(ctx, []coverage.Completion{{
		Stream: md.Stream, Sequences: verified.GetSourceSequences(), MaxRetrySeq: verified.GetMaxRetrySeq(),
		MaxEventSeq: verified.GetMaxEventSeq(),
	}})
	require.NoError(t, err)
	require.True(t, changed)
	require.NoError(t, got.DoubleAck(ctx))
}

func (r *recoveryRig) testUpstream(t *testing.T) {
	ctx := t.Context()
	i := r.job.Inspector
	store := proof.NewStore(i.Conn)
	g := i.Baseline.Guards[0]
	ev, plan := r.upstreamSample(t)
	selectPlan := func() *proof.Plan {
		raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(plan)
		require.NoError(t, err)
		p, err := store.Select(ctx, g, 1, plan.GetPhase(), raw)
		require.NoError(t, err)
		return &p
	}
	first := selectPlan()
	u := r.isolate(t, ev, "processor-uplink")
	origin, err := proof.ParseReplaySource(u.Headers())
	require.NoError(t, err)
	require.Equal(t, r.j.Epoch.String(), origin.Epoch)
	require.EqualValues(t, 1, origin.Sequence)
	require.NoError(t, store.Verify(ctx, g, 0, []proof.Plan{*first}))

	origin.Phase, origin.Digest = "decode", first.Digest
	ev.Subject = mq.ScriptRetrySubject("fast", true)
	ev.Header, err = origin.Header()
	require.NoError(t, err)
	retry := r.isolate(t, ev, "processor-script-fast")
	header, err := proof.ParseRetrySource(retry.Headers())
	require.NoError(t, err)
	require.Equal(t, origin, header)
	r.receipt(t, u, 1)
	plan.Phase, plan.ScriptPool, plan.Disposition = "decode", "", eventv1.ProcessingPlan_DISPOSITION_SIMULATED
	second := selectPlan()
	require.NoError(t, store.Verify(ctx, g, 0, []proof.Plan{*first, *second}))
	r.receipt(t, retry, 0)

	r.round(t)
	for _, stream := range []string{i.Baseline.Uplink[0].Name, mq.StreamScriptRetry} {
		key := &coverage.ReplayWitness{TenantID: ev.Tenant, Stream: stream, Original: 1}
		raw, err := r.job.Inspect(ctx, coverage.Repair, r.j.Epoch, key)
		require.NoError(t, err)
		votes := r.approve(t, raw)
		require.NoError(t, r.job.Apply(ctx, raw, votes))
	}
	r.round(t)
	var count int
	q := `SELECT count(*) FROM ingest_progress WHERE source_epoch=? AND contiguous_seq=2 AND
 ((stream='UPLINK_0' AND max_retry_seq=1) OR (stream='SCRIPT_RETRY' AND max_retry_seq=0))`
	require.NoError(t, r.d.Migrator.Conn(ctx).Raw(q, r.j.Epoch).Scan(&count).Error)
	require.Equal(t, 2, count)
}
