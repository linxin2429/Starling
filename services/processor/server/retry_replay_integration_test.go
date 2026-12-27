//go:build integration

package server

import (
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/mq"
)

type retrySample struct {
	original *mq.Message
	letter   *jetstream.RawStreamMsg
	sequence uint64
	sim      bool
}

// TestScriptRetryReplay 先让脚本池不可用，使原始信封由 processor 转存。恢复后物模型损坏，
// 重试消费者把消息隔离。修复后由新副本补处理，验证重复发布、原死信重放和同序号再次投递。
func TestScriptRetryReplay(t *testing.T) {
	for _, pool := range []string{"p0", "p1", "old"} {
		t.Run(pool, func(t *testing.T) { checkRetryReplay(t, pool) })
	}
}

func checkRetryReplay(t *testing.T, pool string) {
	t.Helper()
	f := startFlow(t, func(f *flow) bool {
		s := &f.config.Script
		s.Pools["p1"] = s.Pools["p0"]
		s.Dedicated = map[uuid.UUID]string{f.otherTenant: "p1"}
		switch pool {
		case "p1":
			s.Dedicated = map[uuid.UUID]string{f.tenant: "p1"}
		case "old":
			s.DrainingPools = nil
			s.Pools["old"] = s.Pools["p0"]
			s.Dedicated[f.tenant] = "old"
		}
		return true
	})
	js := f.conn.JetStream()
	part := mq.Partition(f.device, 2)
	events, err := js.CreateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, part),
		jetstream.ConsumerConfig{Durable: "verify-script-retry", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	dlq, err := js.Stream(t.Context(), mq.StreamDLQ)
	require.NoError(t, err)
	samples := []retrySample{
		f.retryLetter(t, dlq, pool, false),
		f.retryLetter(t, dlq, pool, true),
	}
	f.stop()
	initial, err := events.Info(t.Context())
	require.NoError(t, err)
	require.Zero(t, initial.NumPending)
	f.repaired.Store(true)
	if pool == "old" {
		// 旧池只保留消费者。仍需从原 subject 读取，执行则重新路由到共享池。
		delete(f.config.Script.Pools, pool)
		delete(f.config.Script.Dedicated, f.tenant)
		f.config.Script.DrainingPools = []string{pool}
	}
	f.h, f.stop = runManagedNode(t, f.config)
	for i, sample := range samples {
		sample.verify(t, f, dlq, events, i+1)
	}
	require.Equal(t, 2.0, f.metric("iot_mq_replayed_messages_total", "processor-script-"+pool))
	require.Equal(t, 2.0, f.metric("iot_processor_dedup_total", "hit"))
	require.Nil(t, f.find(mq.DownSubject("connector-1"), "", 4), "模拟上行不能向真实设备发送应答")
	samples[0].redeliver(t, f, events)
	f.verifyEmptyDLQ(t)
}

// 同 mid 再发布会生成新的流序号。这里另外验证同一序号的再次投递：先停掉工作副本，
// 在原 durable 上取出一份副本并 NAK，交给接替的 processor 读取，核对跨副本去重结果。
func (s retrySample) redeliver(t *testing.T, f *flow, events jetstream.Consumer) {
	t.Helper()
	f.stop()
	js := f.conn.JetStream()
	durable := s.letter.Header.Get(mq.HeaderDLQConsumer)
	consumer, err := js.Consumer(t.Context(), mq.StreamScriptRetry, durable)
	require.NoError(t, err)
	ack, err := f.pub.PublishMsg(t.Context(), s.message("-nak"))
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	m, err := consumer.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	meta, err := m.Metadata()
	require.NoError(t, err)
	require.Equal(t, s.original.Subject, m.Subject())
	require.Equal(t, s.original.ID(), m.Headers().Get(mq.HeaderID))
	require.Equal(t, ack.Sequence, meta.Sequence.Stream)
	require.EqualValues(t, 1, meta.NumDelivered)
	require.NoError(t, m.Nak())
	require.NoError(t, f.conn.Flush(t.Context()))
	f.h = runNode(t, f.config)
	f.awaitRetryAck(t, durable, ack.Sequence)
	require.Equal(t, 1.0, f.metric("iot_mq_redelivered_messages_total", durable))
	require.Equal(t, 1.0, f.metric("iot_processor_dedup_total", "hit"))
	require.Equal(t, "binary-ack", string(f.downlink(t, 4).Payload))
	s.checkStored(t, f, events, 2)
	retry, err := js.Stream(t.Context(), mq.StreamScriptRetry)
	require.NoError(t, err)
	require.Equal(t, ack.Sequence, retry.CachedInfo().State.LastSeq)
	require.Zero(t, retry.CachedInfo().State.Msgs)
}

func (f *flow) retryLetter(t *testing.T, dlq jetstream.Stream, pool string, sim bool) retrySample {
	t.Helper()
	e := f.newMessage("model/up_raw", "retry-replay")
	e.ProductKey = "ReplayModel"
	e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
	f.down.Store(true)
	defer f.down.Store(false)
	f.send(t, e, sim)
	original := f.wait(t, mq.ScriptRetrySubject(pool, sim), e.Mid, 1)
	f.down.Store(false)
	data, err := proto.Marshal(e)
	require.NoError(t, err)
	require.Equal(t, data, original.Data)
	require.Equal(t, f.tenant, original.Tenant())
	durable := "processor-script-" + pool
	subject := mq.DLQSubject("processor", durable)
	observed := f.wait(t, subject, e.Mid, 1)
	seq, err := strconv.ParseUint(observed.Header.Get(mq.HeaderDLQSequence), 10, 64)
	require.NoError(t, err)
	require.Positive(t, seq)
	f.awaitRetryAck(t, durable, seq)
	letter, err := dlq.GetLastMsgForSubject(t.Context(), subject)
	require.NoError(t, err)
	h := letter.Header
	require.Equal(t, data, letter.Data)
	require.Equal(t, e.Mid, h.Get(mq.HeaderID))
	require.Equal(t, mq.StreamScriptRetry, h.Get(mq.HeaderDLQStream))
	require.Equal(t, durable, h.Get(mq.HeaderDLQConsumer))
	require.Equal(t, original.Subject, h.Get(mq.HeaderDLQSubject))
	require.True(t, strings.HasPrefix(h.Get(mq.HeaderDLQReason), mq.DLQReasonPermanent))
	require.Empty(t, h.Get(mq.HeaderReplay))
	require.Equal(t, observed.Header.Get(mq.HeaderDLQSequence), h.Get(mq.HeaderDLQSequence))
	require.Nil(t, f.find(mq.TraceSubject(mq.Partition(f.device, 2)), e.Mid, 1))
	return retrySample{original, letter, seq, sim}
}

func (f *flow) awaitRetryAck(t *testing.T, durable string, sequence uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		n, err := f.conn.ConsumerAckFloor(t.Context(), mq.StreamScriptRetry, durable)
		return err == nil && n >= sequence
	}, 10*time.Second, 25*time.Millisecond, "等待 %s 确认 SCRIPT_RETRY/%d", durable, sequence)
	// 消费者已确认，观察端的异步订阅仍可能有排队的回调。等这些回调完成再断言消息条数。
	done := make(chan struct{})
	require.NoError(t, f.conn.NATS().Barrier(func() { close(done) }))
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("等待观察端订阅回调超时")
	}
}

// 按 data 的单条重放契约从真实死信恢复消息，去掉死信头并改写流去重键。
// 其他投递也保留原 ce-id，发布到同一脚本池的原 subject。
func (s retrySample) message(suffix string) *nats.Msg {
	m := &nats.Msg{Subject: s.original.Subject, Header: maps.Clone(s.original.Header), Data: s.original.Data}
	if suffix == "-r1" {
		m.Subject = s.letter.Header.Get(mq.HeaderDLQSubject)
		m.Data = s.letter.Data
		m.Header = maps.Clone(s.letter.Header)
		for k := range m.Header {
			if strings.HasPrefix(k, "Iot-Dlq-") || strings.HasPrefix(k, "Nats-") {
				delete(m.Header, k)
			}
		}
		m.Header.Set(mq.HeaderReplay, "1")
	}
	m.Header.Set(mq.HeaderMsgID, s.original.ID()+suffix)
	return m
}

func (s retrySample) verify(t *testing.T, f *flow, dlq jetstream.Stream, events jetstream.Consumer, want int) {
	t.Helper()
	mid := s.original.ID()
	durable := s.letter.Header.Get(mq.HeaderDLQConsumer)
	last := s.sequence
	for i, suffix := range []string{"-recover", "-dup", "-r1"} {
		before := f.decodeCalls.Load()
		msg := s.message(suffix)
		ack, err := f.pub.PublishMsg(t.Context(), msg)
		require.NoError(t, err)
		require.Equal(t, mq.StreamScriptRetry, ack.Stream)
		require.False(t, ack.Duplicate, "重投必须进入消费者，不能由流去重")
		require.Greater(t, ack.Sequence, last)
		last = ack.Sequence
		if suffix == "-r1" {
			require.NoError(t, dlq.DeleteMsg(t.Context(), s.letter.Sequence))
		}
		f.awaitRetryAck(t, durable, last)
		require.Greater(t, f.decodeCalls.Load(), before)
		observed := f.wait(t, s.original.Subject, mid, i+2)
		require.Equal(t, s.original.Data, observed.Data)
		require.Equal(t, s.original.Tenant(), observed.Tenant())
		require.Equal(t, s.original.Source(), observed.Source())
		require.Equal(t, s.original.Type(), observed.Type())
		require.Equal(t, s.original.Time(), observed.Time())
		require.Equal(t, mid+suffix, observed.Header.Get(mq.HeaderMsgID))
		if suffix == "-r1" {
			require.Equal(t, "1", observed.Header.Get(mq.HeaderReplay))
		} else {
			require.Empty(t, observed.Header.Get(mq.HeaderReplay))
		}
		require.Empty(t, observed.Header.Get(mq.HeaderDLQSubject))
		if !s.sim {
			require.Equal(t, "binary-ack", string(f.downlink(t, i+1).Payload))
		}
		s.checkStored(t, f, events, want)
	}
	require.Nil(t, f.find(s.original.Subject, mid, 5), "来自 SCRIPT_RETRY 的信封不能再次转存")
}

func (s retrySample) checkStored(t *testing.T, f *flow, events jetstream.Consumer, want int) {
	t.Helper()
	mid := s.original.ID()
	prop := f.event(t, mq.EventTypeProp, mid)
	require.Equal(t, s.sim, prop.GetSimulated())
	require.Len(t, prop.GetProperty().GetPoints(), 1)
	require.EqualValues(t, 10, prop.GetProperty().GetPoints()[0].GetValue().GetIntValue())
	tr := f.trace(t, mid)
	require.Equal(t, s.sim, tr.GetSimulated())
	require.EqualValues(t, 200, tr.GetCode())
	require.EqualValues(t, 1, tr.GetEventCount())
	// 模拟消息不进设备去重窗口。用真实流的记录数排除相同 mid 重投期间重复存储。
	info, err := events.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, want, info.NumPending)
	part := mq.Partition(f.device, 2)
	trace, err := f.conn.JetStream().Stream(t.Context(), mq.PartitionStreamName(mq.StreamTrace, part))
	require.NoError(t, err)
	require.EqualValues(t, want, trace.CachedInfo().State.Msgs)
	if !s.sim {
		subject := mq.EventSubject(part, mq.EventTypeProp, f.tenant, f.product)
		require.Nil(t, f.find(subject, mid, 2))
		require.Nil(t, f.find(mq.TraceSubject(part), mid, 2))
	}
}
