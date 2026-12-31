//go:build integration

package server

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
)

type proofFlow struct {
	*flow
	base    ingest.Baseline
	sources ingest.ReceiptConfig
	plans   *ingest.Store
}

func startProofFlow(t *testing.T) *proofFlow {
	t.Helper()
	return startProofWithCapacity(t, 16<<20, 16<<20)
}

func startProofWithCapacity(t *testing.T, receiptBytes, planBytes int64) *proofFlow {
	t.Helper()
	p := new(proofFlow)
	p.flow = startFlow(t, func(f *flow) bool {
		for mq.Partition(f.device, 2) != 0 {
			f.device = idgen.New()
		}
		p.base = activateProofs(t, f.config, f.conn, receiptBytes, planBytes)
		p.sources = ingest.ReceiptConfig{Epoch: p.base.Epoch, Partitions: 2, ScriptPools: []string{"p0", "old"}}
		p.plans = ingest.NewStore(f.conn)
		_, err := f.conn.Subscribe(t.Context(), "ingest.receipt.*", mq.SubscribeOptions{}, f.accept)
		require.NoError(t, err)
		_, err = f.conn.JetStream().CreateOrUpdateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, 0),
			jetstream.ConsumerConfig{Durable: "verify-proof", AckPolicy: jetstream.AckExplicitPolicy})
		require.NoError(t, err)
		return true
	})
	return p
}

func (f *proofFlow) receipt(t *testing.T, seq int64, script bool) *eventv1.IngestReceiptBatch {
	t.Helper()
	subject := mq.IngestReceiptSubject(0)
	if script {
		subject = mq.IngestScriptReceiptSubject
	}
	for n := 1; ; n++ {
		msg := f.wait(t, subject, "", n)
		require.NotContains(t, msg.Header, mq.HeaderTenant)
		batch, err := f.sources.Decode(msg)
		require.NoError(t, err)
		if slices.Contains(batch.SourceSequences, seq) {
			return batch
		}
	}
}

func (f *proofFlow) selected(t *testing.T, seq int64, phase string) (*eventv1.ProcessingPlan, ingest.Plan) {
	t.Helper()
	plan, ok, err := f.plans.Lookup(t.Context(), f.base.Guards[0], seq, phase)
	require.NoError(t, err)
	require.True(t, ok)
	p := new(eventv1.ProcessingPlan)
	require.NoError(t, proto.Unmarshal(plan.Data, p))
	require.Equal(t, phase, p.Phase)
	require.Equal(t, f.base.Epoch, p.SourceEpoch)
	require.Equal(t, seq, p.SourceSeq)
	return p, plan
}

func TestIngestRestartAndReplay(t *testing.T) {
	f := startProofFlow(t)
	ctx := t.Context()
	e := f.newMessage("property/post", postBody)
	e.Payload = fmt.Appendf(nil, `{"id":"first","params":{"power":{"value":42,"time":%d}}}`,
		e.ReceiveTime.AsTime().Add(-time.Hour-time.Millisecond).UnixMilli())
	f.send(t, e, false)
	b := f.receipt(t, 1, false)
	require.Equal(t, []int64{1, 0}, b.MaxEventSeq)
	require.Zero(t, b.MaxRetrySeq)
	report := f.event(t, mq.EventTypeProp, e.Mid).GetProperty()
	require.Equal(t, new(uint32(0)), report.SourcePartition)
	require.Equal(t, f.base.Epoch, report.SourceEpoch)
	require.EqualValues(t, 1, report.SourceSeq)
	require.Equal(t, new(false), report.Points[0].RuleEligible)
	p, selected := f.selected(t, 1, "ingress")
	require.Len(t, p.Outputs, 1)
	original := f.wait(t, p.Outputs[0].Subject, e.Mid, 1)
	require.Equal(t, p.Outputs[0].Body, original.Data)
	require.Equal(t, original.Data, f.wait(t, mq.RealtimeSubject(f.tenant, mq.EventTypeProp), e.Mid, 1).Data)
	f.stop()
	f.h, f.stop = runManagedNode(t, f.config)
	ref := ingest.RetrySource{Epoch: f.base.Epoch, Sequence: 1}
	headers, err := ref.ReplayHeader()
	require.NoError(t, err)
	headers.Set(mq.HeaderReplay, "1")
	ack, err := f.pub.Publish(ctx, mq.Event{
		ID: uuid.MustParse(e.Mid), Time: e.ReceiveTime.AsTime(), Tenant: f.tenant, Type: mq.CETypeUplinkReceived,
		Subject: mq.UplinkSubject(0), Payload: e, MsgID: e.Mid + "-r1", Header: headers,
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, ack.Sequence)
	replay := f.receipt(t, 2, false)
	require.Equal(t, b.MaxEventSeq, replay.MaxEventSeq)
	require.Equal(t, original.Data, f.wait(t, original.Subject, e.Mid, 2).Data)
	_, after := f.selected(t, 1, "ingress")
	require.Equal(t, selected.Digest, after.Digest)
	_, ok, err := f.plans.Lookup(ctx, f.base.Guards[0], 2, "ingress")
	require.NoError(t, err)
	require.False(t, ok)

	// 有坐标但正文不同，哪怕原始代、租户和 mid 都相同，也不能取得资格。
	e.Payload = []byte(postBody)
	headers.Set(mq.HeaderReplay, "2")
	_, err = f.pub.Publish(ctx, mq.Event{
		ID: uuid.MustParse(e.Mid), Tenant: f.tenant, Type: mq.CETypeUplinkReceived,
		Time: e.ReceiveTime.AsTime(), Subject: mq.UplinkSubject(0), Payload: e, MsgID: e.Mid + "-r2", Header: headers,
	})
	require.NoError(t, err)
	f.wait(t, mq.DLQSubject("processor", "processor-uplink"), e.Mid, 1)
	require.Nil(t, f.find(mq.IngestReceiptSubject(0), "", 3))
	require.Nil(t, f.find(original.Subject, e.Mid, 3))
}

// 处理器从遥测日志隔离的上报经死信重放到 UPLINK 时，来源头写原始日志的分区与帧序号。
// 它在新位置取得计划和凭证，正常产出事件并应答，但不参与规则判断。
func TestIngestDetachedReplay(t *testing.T) {
	f := startProofFlow(t)
	e := f.newMessage("property/post", postBody)
	headers, err := ingest.RetrySource{Epoch: f.base.Epoch, Partition: 2, Sequence: 9000}.ReplayHeader()
	require.NoError(t, err)
	publish := func(n string) uint64 {
		headers.Set(mq.HeaderReplay, n)
		ack, err := f.pub.Publish(t.Context(), mq.Event{
			ID: uuid.MustParse(e.Mid), Time: e.ReceiveTime.AsTime(), Tenant: f.tenant, Type: mq.CETypeUplinkReceived,
			Subject: mq.UplinkSubject(0), Payload: e, MsgID: e.Mid + "-r" + n, Header: headers,
		})
		require.NoError(t, err)
		return ack.Sequence
	}
	require.EqualValues(t, 1, publish("1"))
	require.Equal(t, []int64{1, 0}, f.receipt(t, 1, false).MaxEventSeq)
	report := f.event(t, mq.EventTypeProp, e.Mid).GetProperty()
	require.Equal(t, new(uint32(0)), report.SourcePartition)
	require.EqualValues(t, 1, report.SourceSeq)
	require.Equal(t, new(false), report.Points[0].RuleEligible)
	require.Contains(t, string(f.downlink(t, 1).Payload), `"code":200`)

	// 其他分区的来源头不可信。
	headers.Set(ingest.HeaderSourcePartition, "3")
	require.EqualValues(t, 2, publish("2"))
	f.wait(t, mq.DLQSubject("processor", "processor-uplink"), e.Mid, 1)
}

func TestIngestScriptTransfer(t *testing.T) {
	f := startProofFlow(t)
	f.down.Store(true)
	e := f.newMessage("model/up_raw", "offline")
	f.send(t, e, false)
	msg := f.wait(t, mq.ScriptRetrySubject("p0", false), e.Mid, 1)
	ref, err := ingest.ParseRetrySource(msg.Header)
	require.NoError(t, err)
	require.Equal(t, "decode", ref.Phase)
	require.EqualValues(t, 1, ref.Sequence)
	require.Equal(t, f.base.Epoch, ref.Epoch)
	u := f.receipt(t, 1, false)
	require.Equal(t, []int64{0, 0}, u.MaxEventSeq)
	require.EqualValues(t, 1, u.MaxRetrySeq)
	p, selected := f.selected(t, 1, "ingress")
	require.Empty(t, p.Outputs)
	require.Equal(t, selected.Digest, ref.Digest)
	f.down.Store(false)
	r := f.receipt(t, u.MaxRetrySeq, true)
	require.Equal(t, "p0", r.GetScriptPool())
	require.Zero(t, r.MaxRetrySeq)
	require.Equal(t, []int64{1, 0}, r.MaxEventSeq)
	prop := f.event(t, mq.EventTypeProp, e.Mid).GetProperty()
	require.Equal(t, new(true), prop.Points[0].RuleEligible)
	require.Equal(t, ref.Sequence, prop.SourceSeq)
	require.Equal(t, "binary-ack", string(f.downlink(t, 1).Payload))
	decoded, decode := f.selected(t, 1, "decode")
	require.Equal(t, ref.Digest[:], decoded.PredecessorDigest)
	reply, _ := f.selected(t, 1, "reply")
	require.Equal(t, decode.Digest[:], reply.PredecessorDigest)
	require.Equal(t, r.MaxEventSeq, reply.MaxEventSeq)
	require.Equal(t, "binary-ack", string(reply.ReplyBody))
	calls := f.decodeCalls.Load()
	f.down.Store(true)
	f.encodeDown.Store(true)
	headers, err := ref.Header()
	require.NoError(t, err)
	headers.Set(mq.HeaderReplay, "1")
	ack, err := f.pub.Publish(t.Context(), mq.Event{
		ID: uuid.MustParse(e.Mid), Time: e.ReceiveTime.AsTime(), Tenant: f.tenant, Type: mq.CETypeUplinkReceived,
		Subject: msg.Subject, Data: msg.Data, MsgID: e.Mid + "-r1", Header: headers,
	})
	require.NoError(t, err)
	require.EqualValues(t, 2, ack.Sequence)
	replay := f.receipt(t, 2, true)
	require.Equal(t, r.MaxEventSeq, replay.MaxEventSeq)
	require.Zero(t, replay.MaxRetrySeq)
	require.Equal(t, calls, f.decodeCalls.Load())
	require.Nil(t, f.find(mq.EventSubject(0, mq.EventTypeProp, f.tenant, f.product), e.Mid, 2))
	require.Equal(t, "binary-ack", string(f.downlink(t, 2).Payload))
}

func TestIngestReplyTransfer(t *testing.T) {
	f := startProofFlow(t)
	f.encodeDown.Store(true)
	e := f.newMessage("model/up_raw", "encode-unavailable")
	f.send(t, e, false)
	u := f.receipt(t, 1, false)
	require.Equal(t, []int64{1, 0}, u.MaxEventSeq)
	require.EqualValues(t, 1, u.MaxRetrySeq)
	msg := f.wait(t, mq.ScriptRetrySubject("p0", false), e.Mid, 1)
	ref, err := ingest.ParseRetrySource(msg.Header)
	require.NoError(t, err)
	require.Equal(t, "reply", ref.Phase)
	p, reply := f.selected(t, 1, "reply")
	require.Equal(t, eventv1.ProcessingPlan_DISPOSITION_DEFERRED, p.Disposition)
	require.Equal(t, reply.Digest, ref.Digest)
	require.NotEmpty(t, p.ReplyBody)
	f.encodeDown.Store(false)
	r := f.receipt(t, u.MaxRetrySeq, true)
	require.Equal(t, u.MaxEventSeq, r.MaxEventSeq)
	require.Equal(t, "binary-ack", string(f.downlink(t, 1).Payload))
	require.EqualValues(t, 1, f.decodeCalls.Load())
	require.Nil(t, f.find(mq.EventSubject(0, mq.EventTypeProp, f.tenant, f.product), e.Mid, 2))
	require.Nil(t, f.find(msg.Subject, e.Mid, 2))
}

func TestIngestSimulationAndSignals(t *testing.T) {
	f := startProofFlow(t)
	e := f.newMessage("property/post", postBody)
	e.Simulated = true
	client := mq.NewPublisher(f.conn, mq.PublisherOptions{Service: "device"})
	_, err := client.Publish(t.Context(), mq.Event{
		ID: uuid.MustParse(e.Mid), Time: e.ReceiveTime.AsTime(), Tenant: f.tenant, Type: mq.CETypeUplinkReceived,
		Subject: mq.UplinkSimSubject(0), Payload: e,
	})
	require.NoError(t, err)
	b := f.receipt(t, 1, false)
	require.Equal(t, []int64{1, 0}, b.MaxEventSeq)
	sim := f.event(t, mq.EventTypeProp, e.Mid)
	require.True(t, sim.Simulated)
	require.Equal(t, new(false), sim.GetProperty().Points[0].RuleEligible)
	p, _ := f.selected(t, 1, "ingress")
	require.Equal(t, "simulated", p.Reason)
	require.Empty(t, p.Outputs)
	require.Empty(t, p.ReplyBody)

	e = f.newMessage("", "")
	e.Kind, e.Topic = eventv1.UplinkKind_UPLINK_KIND_CONNECT, ""
	f.send(t, e, false)
	b = f.receipt(t, 2, false)
	require.Equal(t, []int64{2, 0}, b.MaxEventSeq)
	ev := f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, ev.GetConnectivity().State)
	_, ok, err := f.plans.Lookup(t.Context(), f.base.Guards[0], 2, "ingress")
	require.NoError(t, err)
	require.False(t, ok)
}

// TestIngestReceiptOutage 用小于单条消息的独立凭证配额注入一次故障，不填充磁盘或删除记录。
func TestIngestReceiptOutage(t *testing.T) {
	f := startProofWithCapacity(t, 128, 16<<20)
	ctx, js := t.Context(), f.conn.JetStream()
	up := f.base.Uplink[0].Name
	e := f.newMessage("property/post", postBody)
	f.send(t, e, false)
	require.Equal(t, new(true), f.event(t, mq.EventTypeProp, e.Mid).GetProperty().Points[0].RuleEligible)
	require.Eventually(t, func() bool {
		return f.metric("iot_processor_ingest_failures_total", "receipt") > 0
	}, 10*time.Second, 25*time.Millisecond)
	s, err := js.Stream(ctx, mq.StreamIngestReceipts)
	require.NoError(t, err)
	require.Zero(t, s.CachedInfo().State.Msgs)
	floor, err := f.conn.ConsumerAckFloor(ctx, up, "processor-uplink")
	require.NoError(t, err)
	require.Zero(t, floor)
	_, selected := f.selected(t, 1, "ingress")

	require.NoError(t, mq.EnsureStreams(ctx, js, mq.IngestReceiptsStream(mq.StreamOptions{MaxBytes: 16 << 20})))
	require.Eventually(t, func() bool {
		seq, err := f.conn.ConsumerAckFloor(ctx, up, "processor-uplink")
		return err == nil && seq == 1
	}, 15*time.Second, 25*time.Millisecond)
	info, err := s.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, info.State.Msgs)
	proof, err := s.GetMsg(ctx, info.State.LastSeq)
	require.NoError(t, err)
	b, err := f.sources.Decode(&mq.Message{Subject: proof.Subject, Header: proof.Header, Data: proof.Data})
	require.NoError(t, err)
	require.Equal(t, []int64{1}, b.SourceSequences)
	require.Equal(t, []int64{1, 0}, b.MaxEventSeq)
	plan, after := f.selected(t, 1, "ingress")
	require.Equal(t, selected.Digest, after.Digest)
	require.Equal(t, plan.Outputs[0].Body, f.wait(t, plan.Outputs[0].Subject, e.Mid, 1).Data)
	require.Equal(t, plan.Outputs[0].Body, f.wait(t, plan.Outputs[0].Subject, e.Mid, 2).Data)
	f.verifyEmptyDLQ(t)
}

// TestIngestHeldRecovery 在小配额中验证本地保留。第一个位置已确认，
// guard 仍为零，第二项的服务器投递数必须始终是 1。
func TestIngestHeldRecovery(t *testing.T) {
	f := startProofWithCapacity(t, 16<<20, 64<<10)
	ctx := t.Context()
	f.send(t, f.newMessage("property/post", postBody), false)
	f.receipt(t, 1, false)
	up := f.base.Uplink[0].Name
	require.Eventually(t, func() bool {
		floor, err := f.conn.ConsumerAckFloor(ctx, up, "processor-uplink")
		return err == nil && floor == 1
	}, 10*time.Second, 20*time.Millisecond)
	f.stop()
	// 只用一个 52 KiB 的隔离占位项模拟停止线，不创建额外上行。
	_, err := f.plans.Select(ctx, f.base.Guards[0], 4096, "ingress", make([]byte, 52<<10))
	require.NoError(t, err)
	js := f.conn.JetStream()
	limit := mq.ProcPlanStream(uuid.MustParse(f.base.Epoch), 0, mq.StreamOptions{MaxBytes: 64 << 10})
	require.NoError(t, mq.EnsureStreams(ctx, js, limit))
	f.h, f.stop = runManagedNode(t, f.config)
	held := f.newMessage("property/post", `{"id":"held","params":{"power":41}}`)
	f.send(t, held, false)
	f.receipt(t, 2, false)
	require.Greater(t, f.metric("iot_processor_ingest_failures_total", "pressure"), 0.0)
	require.NotNil(t, f.event(t, mq.EventTypeProp, held.Mid))
	c, err := js.Consumer(ctx, up, "processor-uplink")
	require.NoError(t, err)
	require.EqualValues(t, 2, c.CachedInfo().Delivered.Consumer)
	require.Zero(t, c.CachedInfo().NumRedelivered)
	// 停止线后的新位置，即使被本地保留也不能借用前一轮补全空间。
	before := f.metric("iot_processor_ingest_failures_total", "pressure")
	next := f.newMessage("property/post", `{"id":"after","params":{"power":42}}`)
	f.send(t, next, false)
	require.Eventually(t, func() bool {
		return f.metric("iot_processor_ingest_failures_total", "pressure") >= before+2
	}, 10*time.Second, 20*time.Millisecond)
	_, chosen, err := f.plans.Lookup(ctx, f.base.Guards[0], 3, "ingress")
	require.NoError(t, err)
	require.False(t, chosen)
	other := f.newMessage("property/post", postBody)
	for id := idgen.New(); ; id = idgen.New() {
		if mq.Partition(id, 2) == 1 {
			other.DeviceId = id.String()
			break
		}
	}
	f.sendTo(t, other, mq.UplinkSubject(1))
	f.wait(t, mq.IngestReceiptSubject(1), "", 1)
	limit.MaxBytes = 16 << 20
	require.NoError(t, mq.EnsureStreams(ctx, js, limit))
	f.receipt(t, 3, false)
	require.NotNil(t, f.event(t, mq.EventTypeProp, next.Mid))
	f.verifyEmptyDLQ(t)
}

func TestIngestMalformedSignalQuarantined(t *testing.T) {
	f := startProofFlow(t)
	for i := range 2 {
		e := f.newMessage("", "")
		e.Kind, e.Topic = eventv1.UplinkKind_UPLINK_KIND_CONNECT, ""
		if i == 0 {
			e.Epoch = 0
		} else {
			id := f.device
			id[6] = 0x40
			e.DeviceId = id.String()
		}
		p := mq.Partition(uuid.MustParse(e.DeviceId), 2)
		f.sendTo(t, e, mq.UplinkSubject(p))
		f.wait(t, mq.DLQSubject("processor", "processor-uplink"), e.Mid, 1)
		require.Nil(t, f.find(mq.IngestReceiptSubject(p), "", 1))
		require.Nil(t, f.find(mq.EventSubject(p, mq.EventTypeStatus, f.tenant, f.product), e.Mid, 1))
	}
}
