package dlq

import (
	"context"
	"maps"
	"strconv"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
	"github.com/linxin2429/Starling/services/data/internal/service"
)

// logFence 记录核对过的位置，reject 中的流按已重建处理。
type logFence struct {
	fixtureFence
	seen   map[string]int64
	reject string
}

func (f *logFence) CheckPosition(_ context.Context, _ uuid.UUID, stream string, seq int64) error {
	if stream == f.reject {
		return biz.ErrDLQMessageNotReplayable
	}
	f.seen[stream] = seq
	return nil
}

func newLogFixture(t testing.TB) (*replayFixture, *logFence) {
	t.Helper()
	f := newReplayFixture()
	fence := &logFence{seen: map[string]int64{}}
	v, err := protovalidate.New()
	require.NoError(t, err)
	f.s.rules.Fence = fence
	f.s.rules.ValidateRecord = service.Decoder{Partitions: f.s.rules.Partitions, Validator: v}.ValidateDLQRecord
	return f, fence
}

// record 构造来源为原始帧 41 的记录。
func (f *replayFixture) record(t testing.TB, edit func(*eventv1.DeviceEvent)) *eventv1.TelemetryRecord {
	t.Helper()
	ev := &eventv1.DeviceEvent{
		Mid: f.mid.String(), TenantId: f.tenant.String(), ProductId: f.product.String(), DeviceId: f.device.String(),
		EventTime: timestamppb.New(f.at), ReceiveTime: timestamppb.New(f.at),
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			ThingModelVersion: 1, SourceEpoch: f.epoch.String(), SourceSeq: 41,
			SourcePartition: new(uint32(f.s.rules.Partitions + f.partition())),
			Points: []*eventv1.PropertyPoint{{
				PropertyId: "Temp", SampleTime: timestamppb.New(f.at), RuleEligible: new(true),
				Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 5.5}},
			}},
		}},
	}
	if edit != nil {
		edit(ev)
	}
	body, err := proto.Marshal(ev)
	require.NoError(t, err)
	return &eventv1.TelemetryRecord{Event: body, Sequence: 41, Index: 2, Traceparent: "00-trace"}
}

func (f *replayFixture) logged(t testing.TB, reader string, r *eventv1.TelemetryRecord) *mq.DLQMessage {
	t.Helper()
	svc := "data"
	if reader == telemetry.ReaderRule {
		svc = "rule"
	}
	origin := mq.PartitionStreamName(mq.StreamTelemetry, f.partition())
	target := mq.EventSubject(f.partition(), mq.EventTypeProp, f.tenant, f.product)
	raw := f.letter(dlq.Consumer(svc+"."+reader), target, mq.CETypePropertyReported, "processor", r.GetEvent())
	for k, v := range map[string]string{
		mq.HeaderDLQStream: origin, mq.HeaderDLQIndex: "3", telemetry.HeaderRecord: "41.2.0",
		mq.HeaderTraceparent: r.GetTraceparent(), mq.HeaderMsgID: "dlq-" + origin + "-7-3-" + reader,
	} {
		raw.Header.Set(k, v)
	}
	return raw
}

// 遥测日志的死信只写回原读者的重试流，记录的字节与来源不变。
func TestLogReplayTargetsReader(t *testing.T) {
	t.Parallel()
	for _, reader := range telemetry.RequiredReaders() {
		f, fence := newLogFixture(t)
		var got telemetry.Record
		var items []*eventv1.TelemetryRetryItem
		var replay int
		f.s.rules.BuildRetry = func(_ context.Context, epoch uuid.UUID, at telemetry.Record, n int, v []*eventv1.TelemetryRetryItem) (*nats.Msg, error) {
			require.Equal(t, f.epoch, epoch)
			got, items, replay = at, v, n
			return &nats.Msg{Subject: mq.TelemetryRetrySubject(at.Reader, at.Partition), Header: nats.Header{}}, nil
		}
		record := f.record(t, nil)
		raw := f.logged(t, reader, record)
		for n := range int32(2) {
			if n > 0 {
				raw.Header.Set(mq.HeaderReplay, "1")
				raw.Header.Set(mq.HeaderMsgID, raw.Header.Get(mq.HeaderMsgID)+"-r1")
			}
			m := f.inspect(t, raw)
			require.True(t, m.Replayable)
			require.True(t, m.Direct)
			require.True(t, m.Private)
			pub, err := f.s.prepare(t.Context(), m, n+1)
			require.NoError(t, err)
			require.Equal(t, "iot.telretry."+reader+"."+strconv.Itoa(f.partition()), pub.Subject)
			require.Equal(t, mq.StreamTelemetryRetry, pub.Header.Get(jetstream.ExpectedStreamHeader))
			require.Zero(t, pub.slot.Target, "重试流没有需要保护的处理计划")
			require.Nil(t, pub.witness)
			require.Equal(t, telemetry.Record{Reader: reader, Partition: f.partition(), Frame: 7}, got)
			require.EqualValues(t, n+1, replay)
			require.Len(t, items, 1)
			require.EqualValues(t, 3, items[0].GetIndex())
			require.True(t, proto.Equal(record, items[0].GetRecord()))
		}
		require.Equal(t, map[string]int64{
			mq.PartitionStreamName(mq.StreamTelemetry, f.partition()):    7,
			mq.PartitionStreamName(mq.StreamTelemetryRaw, f.partition()): 41,
		}, fence.seen)
	}
}

func TestLogReplayRejectsBrokenEvidence(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*replayFixture, *logFence, *mq.DLQMessage){
		"缺少下标":   func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Del(mq.HeaderDLQIndex) },
		"下标非规范":  func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Set(mq.HeaderDLQIndex, "03") },
		"下标不符":   func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Set(mq.HeaderDLQIndex, "4") },
		"缺少来源":   func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Del(telemetry.HeaderRecord) },
		"来源不符":   func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Set(telemetry.HeaderRecord, "42.2.0") },
		"来源为帧终点": func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Set(telemetry.HeaderRecord, "41.2.1") },
		"重复下标":   func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Add(mq.HeaderDLQIndex, "3") },
		"重复追踪头":  func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Add(mq.HeaderTraceparent, "x") },
		"带来源头":   func(_ *replayFixture, _ *logFence, m *mq.DLQMessage) { m.Header.Set(ingest.HeaderSourceEpoch, "x") },
		"其他分区": func(f *replayFixture, _ *logFence, m *mq.DLQMessage) {
			m.Header.Set(mq.HeaderDLQStream, mq.PartitionStreamName(mq.StreamTelemetry, (f.partition()+1)%4))
		},
		"原始日志": func(f *replayFixture, _ *logFence, m *mq.DLQMessage) {
			m.Header.Set(mq.HeaderDLQStream, mq.PartitionStreamName(mq.StreamTelemetryRaw, f.partition()))
		},
		"其他产品": func(f *replayFixture, _ *logFence, m *mq.DLQMessage) {
			m.Header.Set(mq.HeaderDLQSubject, mq.EventSubject(f.partition(), mq.EventTypeProp, f.tenant, idgen.New()))
		},
		"日志已重建": func(f *replayFixture, fence *logFence, _ *mq.DLQMessage) {
			fence.reject = mq.PartitionStreamName(mq.StreamTelemetry, f.partition())
		},
		"原始日志已重建": func(f *replayFixture, fence *logFence, _ *mq.DLQMessage) {
			fence.reject = mq.PartitionStreamName(mq.StreamTelemetryRaw, f.partition())
		},
		"激活之前接收": func(f *replayFixture, _ *logFence, _ *mq.DLQMessage) { f.from = f.at.Add(time.Millisecond) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f, fence := newLogFixture(t)
			raw := f.logged(t, telemetry.ReaderTimeseries, f.record(t, nil))
			require.True(t, f.inspect(t, raw).Replayable)
			change(f, fence, raw)
			f.deny(t, raw)
		})
	}
	f, _ := newLogFixture(t)
	f.deny(t, f.logged(t, telemetry.ReaderTimeseries, f.record(t, func(ev *eventv1.DeviceEvent) {
		ev.GetProperty().SourcePartition = new(uint32(0))
	})))
	// 只有三个读者能产生这类死信，EVENTS 的死信也不能带帧内下标。
	other := f.logged(t, telemetry.ReaderTimeseries, f.record(t, nil))
	other.Subject = mq.DLQSubject("device", "device-status")
	other.Header.Set(mq.HeaderDLQConsumer, "device-status")
	f.deny(t, other)
	plain := f.uplink(t, false, false)
	plain.Header.Set(mq.HeaderDLQIndex, "0")
	f.deny(t, plain)
}

func (f *replayFixture) isolatedLetter(t testing.TB) *mq.DLQMessage {
	t.Helper()
	raw := f.uplink(t, false, false)
	origin := mq.PartitionStreamName(mq.StreamTelemetryRaw, f.partition())
	raw.Subject = mq.DLQSubject("processor", "processor-telemetry")
	raw.Header.Set(mq.HeaderDLQConsumer, "processor-telemetry")
	raw.Header.Set(mq.HeaderDLQStream, origin)
	raw.Header.Set(mq.HeaderDLQIndex, "5")
	raw.Header.Set(mq.HeaderMsgID, "dlq-"+origin+"-7-5-processor-telemetry")
	return raw
}

// 处理器隔离的信封重放到 UPLINK，来源头指向原始日志。再次隔离后来源不变。
func TestIsolatedReplayTargetsUplink(t *testing.T) {
	t.Parallel()
	f, fence := newLogFixture(t)
	raw := f.isolatedLetter(t)
	m := f.inspect(t, raw)
	require.True(t, m.Replayable)
	require.False(t, m.Direct)
	pub, err := f.s.prepare(t.Context(), m, 1)
	require.NoError(t, err)
	uplink := mq.PartitionStreamName(mq.StreamUplink, f.partition())
	source := ingest.RetrySource{Epoch: f.epoch.String(), Partition: f.s.rules.Partitions + f.partition(), Sequence: 7}
	check := func(pub *preparedReplay, n string) {
		t.Helper()
		require.Equal(t, mq.UplinkSubject(f.partition()), pub.Subject)
		require.Equal(t, uplink, pub.Header.Get(jetstream.ExpectedStreamHeader))
		require.Equal(t, f.mid.String()+"-r"+n, pub.Header.Get(mq.HeaderMsgID))
		require.Zero(t, pub.slot.Target)
		require.Empty(t, pub.Header.Get(mq.HeaderDLQIndex))
		got, err := ingest.ParseReplaySource(pub.Header)
		require.NoError(t, err)
		require.Equal(t, source, got)
	}
	check(pub, "1")
	require.EqualValues(t, 7, fence.seen["TELEMETRY_RAW_"+strconv.Itoa(f.partition())])

	again := f.uplink(t, false, false)
	h, err := source.ReplayHeader()
	require.NoError(t, err)
	maps.Copy(again.Header, h)
	again.Header.Set(mq.HeaderReplay, "1")
	again.Header.Set(mq.HeaderDLQSequence, "3")
	again.Header.Set(mq.HeaderMsgID, "dlq-"+uplink+"-3-processor-uplink")
	m = f.inspect(t, again)
	require.True(t, m.Replayable, "新的物理位置可以小于原始帧序号，两者属于不同的流")
	pub, err = f.s.prepare(t.Context(), m, 2)
	require.NoError(t, err)
	check(pub, "2")
	require.EqualValues(t, 3, fence.seen[uplink])

	for name, change := range map[string]func(*mq.DLQMessage){
		"错代": func(m *mq.DLQMessage) { m.Header.Set(ingest.HeaderSourceEpoch, idgen.NewString()) },
		"其他分区": func(m *mq.DLQMessage) {
			m.Header.Set(ingest.HeaderSourcePartition, strconv.Itoa(4+(f.partition()+1)%4))
		},
		"未标重放": func(m *mq.DLQMessage) { m.Header.Del(mq.HeaderReplay) },
	} {
		t.Run(name, func(t *testing.T) {
			bad := *again
			bad.Header = maps.Clone(again.Header)
			change(&bad)
			f.deny(t, &bad)
		})
	}
	fence.reject = "TELEMETRY_RAW_" + strconv.Itoa(f.partition())
	f.deny(t, raw)
	f.deny(t, again)
	fence.reject = ""
	replayed := f.isolatedLetter(t)
	replayed.Header.Set(mq.HeaderReplay, "1")
	replayed.Header.Set(mq.HeaderMsgID, replayed.Header.Get(mq.HeaderMsgID)+"-r1")
	f.deny(t, replayed)
	sim := f.uplink(t, true, false)
	for _, k := range []string{mq.HeaderDLQConsumer, mq.HeaderDLQStream, mq.HeaderDLQIndex, mq.HeaderMsgID} {
		sim.Header.Set(k, raw.Header.Get(k))
	}
	sim.Subject = raw.Subject
	f.deny(t, sim)
}
