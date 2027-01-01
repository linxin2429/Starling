//go:build integration

package server

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 连接真实 data_app、writer 和 NATS，验证激活代只读查询、原文回放及冻结后的行为。
// 旧测试的 P2 兼容判断只在尚无激活记录时成立。
func TestIntegrationP3DLQ(t *testing.T) {
	t.Parallel()
	r := newDLQRig(t)
	epoch := idgen.New()
	now := r.w.app.Clock().Now().UTC().Truncate(time.Millisecond)
	for p := range r.w.cfg.NATS.Partitions {
		const insert = `INSERT INTO ingest_health(id,source_epoch,source_partition,partition_count,
            source_from,baseline_digest) VALUES(?,?,?,?,?,?)`
		require.NoError(t, r.db.Writer.Conn(t.Context()).Exec(insert, idgen.New(), epoch, p,
			r.w.cfg.NATS.Partitions, now.Add(-time.Hour), make([]byte, 32)).Error)
	}
	t.Run("属性原文保留资格假值与来源零分区", func(t *testing.T) { r.replayProperty(t, epoch, now) })
	t.Run("设备归档核对原流和载荷", func(t *testing.T) { r.replayArchives(t, epoch, now) })
	t.Run("敏感正文禁止回显或重放", r.privateNotification)
	t.Run("截断设备死信只能审计丢弃", func(t *testing.T) {
		ev := r.propertyLetter(t, epoch, now, 37)
		const durable = "data-writer-tdengine"
		ev.Subject = mq.DLQSubject("data", durable)
		ev.Header.Set(mq.HeaderDLQConsumer, durable)
		ev.Header.Set(mq.HeaderDLQSubject, strings.Replace(ev.Header.Get(mq.HeaderDLQSubject), ".prop.", ".event.", 1))
		ev.Type = mq.CETypeEventReported
		ev.MsgID = "dlq-" + ev.Header.Get(mq.HeaderDLQStream) + "-37-" + durable
		ev.Data = []byte{0x0a, 0x03, 0xff}
		name := r.publish(t, ev)
		row, err := r.messages.GetDlqMessage(dlqCaller(t, "owner"), &datav1.GetDlqMessageRequest{Name: name})
		require.NoError(t, err)
		require.Empty(t, row.GetPayload())
		require.Empty(t, row.GetPayloadJson())
		r.rejectLetter(t, name, "DLQ_MESSAGE_NOT_REPLAYABLE")
	})
	t.Run("来源冻结仍能审计丢弃", func(t *testing.T) {
		ev := r.propertyLetter(t, epoch, now, 31)
		name := r.publish(t, ev)
		require.NoError(t, r.db.Writer.Conn(t.Context()).Exec("UPDATE ingest_health SET frozen=true").Error)
		r.rejectLetter(t, name, "UNAVAILABLE")
	})
}

func (r *dlqRig) replayArchives(t *testing.T, epoch uuid.UUID, now time.Time) {
	t.Helper()
	ctx := dlqCaller(t, "owner")
	for _, tc := range []struct{ typ, token, source string }{
		{mq.CETypeLogReported, mq.EventTypeLog, "processor"},
		{mq.CETypeJobExecutionRecorded, mq.EventTypeJob, "command"},
		{mq.CETypeOTAModuleRecorded, mq.EventTypeOTA, "ota"},
		{mq.CETypeRequestReceived, "req.job", "processor"},
	} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "..", "api", "testdata", "events", tc.typ+".binpb"))
		require.NoError(t, err)
		m := new(eventv1.DeviceEvent)
		require.NoError(t, proto.Unmarshal(raw, m))
		m.EventTime, m.ReceiveTime = timestamppb.New(now), timestamppb.New(now)
		if job := m.GetJobExecution(); job != nil {
			job.EndTime = m.EventTime
		}
		letter, stream := r.archiveLetter(t, epoch, m, tc.typ, tc.token, tc.source)
		name := r.publish(t, letter)
		row, err := r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
		require.NoError(t, err)
		require.Empty(t, row.GetPayload())
		require.Contains(t, row.GetPayloadJson(), m.DeviceId)
		require.NotContains(t, row.GetPayloadJson(), "9007199254740993")
		require.NotContains(t, row.GetPayloadJson(), "开始温度采集")
		if tc.token == "req.job" {
			require.False(t, row.GetReplayable())
			r.rejectLetter(t, name, "DLQ_MESSAGE_NOT_REPLAYABLE")
			continue
		}
		require.True(t, row.GetReplayable(), tc.token)
		_, err = r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
		require.NoError(t, err)
		replay, err := stream.GetLastMsgForSubject(ctx, letter.Header.Get(mq.HeaderDLQSubject))
		require.NoError(t, err)
		require.Equal(t, letter.Data, replay.Data)
		require.Equal(t, letter.ID.String()+"-r1", replay.Header.Get(mq.HeaderMsgID))
	}
}

func (r *dlqRig) archiveLetter(
	t *testing.T, epoch uuid.UUID, m *eventv1.DeviceEvent, typ, token, source string,
) (mq.Event, jetstream.Stream) {
	t.Helper()
	ctx := t.Context()
	part := mq.Partition(uuid.MustParse(m.DeviceId), r.w.cfg.NATS.Partitions)
	js := r.w.mq.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.EventsStream(part, mq.StreamOptions{})))
	stream, err := js.Stream(ctx, mq.PartitionStreamName(mq.StreamEvents, part))
	require.NoError(t, err)
	const durable = "data-writer-tdengine"
	_, err = stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: durable, FilterSubject: "iot.evt.*.>", AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	data, err := proto.Marshal(m)
	require.NoError(t, err)
	tenant := uuid.MustParse(m.TenantId)
	ev := mq.Event{
		ID: uuid.MustParse(m.Mid), Tenant: tenant, Type: typ, Source: mq.SourceOf(source),
		Time: m.EventTime.AsTime(), Subject: mq.EventSubject(part, token, tenant, uuid.MustParse(m.ProductId)), Data: data,
	}
	ack, err := r.w.publisher.Publish(ctx, ev)
	require.NoError(t, err)
	const insert = `INSERT INTO ingest_progress(id,source_epoch,stream,stream_created_at,
 base_seq,tail_seq,contiguous_seq,max_event_seq) VALUES(?,?,?,?,0,?,0,'{0,0}') ON CONFLICT DO NOTHING`
	require.NoError(t, r.db.Writer.Conn(ctx).Exec(insert, idgen.New(), epoch, ack.Stream,
		stream.CachedInfo().Created, ack.Sequence).Error)
	return archiveFailure(ev, ack), stream
}

// 模拟写入已发生但应答丢失，交付耗尽时保存原信封、来源位置和死信去重键。
func archiveFailure(ev mq.Event, ack mq.PubAck) mq.Event {
	const durable = "data-writer-tdengine"
	seq := strconv.FormatUint(ack.Sequence, 10)
	ev.Header = nats.Header{
		mq.HeaderDLQSubject: {ev.Subject}, mq.HeaderDLQStream: {ack.Stream}, mq.HeaderDLQConsumer: {durable},
		mq.HeaderDLQSequence: {seq}, mq.HeaderDLQTime: {ev.Time.Format(mq.TimeLayout)},
		mq.HeaderDLQDelivered: {"5"}, mq.HeaderDLQReason: {"exhausted:WRITE"},
	}
	ev.Subject, ev.MsgID = mq.DLQSubject("data", durable), "dlq-"+ack.Stream+"-"+seq+"-"+durable
	return ev
}

func (r *dlqRig) propertyLetter(t *testing.T, epoch uuid.UUID, at time.Time, sequence int) mq.Event {
	t.Helper()
	mid, tenant, device, product := idgen.New(), idgen.New(), idgen.New(), idgen.New()
	p := mq.Partition(device, r.w.cfg.NATS.Partitions)
	e := &eventv1.DeviceEvent{
		Mid: mid.String(), TenantId: tenant.String(), ProductId: product.String(), DeviceId: device.String(),
		EventTime: timestamppb.New(at.Add(-time.Hour)), ReceiveTime: timestamppb.New(at),
		Simulated: true, Backfill: true, Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			SourceEpoch: epoch.String(), SourcePartition: new(uint32(0)), SourceSeq: 17, ThingModelVersion: 2,
			Points: []*eventv1.PropertyPoint{{
				PropertyId: "privateMeasurement", SampleTime: timestamppb.New(at.Add(-time.Hour)), RuleEligible: new(false),
				Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_IntValue{IntValue: 44}},
			}},
		}},
	}
	data, err := proto.Marshal(e)
	require.NoError(t, err)
	stream := mq.PartitionStreamName(mq.StreamEvents, p)
	subject := mq.EventSubject(p, mq.EventTypeProp, tenant, product)
	seq := strconv.Itoa(sequence)
	return mq.Event{
		ID: mid, Type: mq.CETypePropertyReported, Time: e.EventTime.AsTime(), Source: mq.SourceOf("processor"), Tenant: tenant,
		Subject: mq.DLQSubject("rule", "rule-eval"), Data: data, MsgID: "dlq-" + stream + "-" + seq + "-rule-eval",
		Header: nats.Header{
			mq.HeaderDLQSubject: {subject}, mq.HeaderDLQStream: {stream}, mq.HeaderDLQConsumer: {"rule-eval"},
			mq.HeaderDLQSequence: {seq}, mq.HeaderDLQTime: {at.Format(mq.TimeLayout)},
			mq.HeaderDLQDelivered: {"3"}, mq.HeaderDLQReason: {"permanent:INVALID"},
		},
	}
}

func (r *dlqRig) replayProperty(t *testing.T, epoch uuid.UUID, at time.Time) {
	ctx := dlqCaller(t, "owner")
	ev := r.propertyLetter(t, epoch, at, 28)
	var parsed eventv1.DeviceEvent
	require.NoError(t, proto.Unmarshal(ev.Data, &parsed))
	p := mq.Partition(uuid.MustParse(parsed.DeviceId), r.w.cfg.NATS.Partitions)
	js := r.w.mq.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.EventsStream(p, mq.StreamOptions{})))
	stream := ev.Header.Get(mq.HeaderDLQStream)
	_, err := js.CreateOrUpdateConsumer(ctx, stream, jetstream.ConsumerConfig{
		Durable: "rule-eval", FilterSubject: "iot.evt.*.>", AckPolicy: jetstream.AckExplicitPolicy,
	})
	require.NoError(t, err)
	r.seedEventProof(t, epoch, ev)
	name := r.publish(t, ev)
	m, err := r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
	require.NoError(t, err)
	require.True(t, m.GetReplayable())
	require.Empty(t, m.GetPayload())
	require.Contains(t, m.GetPayloadJson(), parsed.DeviceId)
	require.NotContains(t, m.GetPayloadJson(), "privateMeasurement")
	result, err := r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
	require.NoError(t, err)
	require.Equal(t, int32(1), result.GetReplayCount())
	st, err := js.Stream(ctx, stream)
	require.NoError(t, err)
	replay, err := st.GetLastMsgForSubject(ctx, ev.Header.Get(mq.HeaderDLQSubject))
	require.NoError(t, err)
	require.Equal(t, ev.Data, replay.Data)
	require.Equal(t, ev.ID.String(), replay.Header.Get(mq.HeaderID))
	require.Equal(t, ev.ID.String()+"-r1", replay.Header.Get(mq.HeaderMsgID))
	_, err = r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
	dlqReason(t, err, "DLQ_MESSAGE_NOT_FOUND")
	stale := r.propertyLetter(t, idgen.New(), at, 29)
	r.rejectLetter(t, r.publish(t, stale), "DLQ_MESSAGE_NOT_REPLAYABLE")
	missing := r.propertyLetter(t, epoch, at, 30)
	require.NoError(t, proto.Unmarshal(missing.Data, &parsed))
	parsed.GetProperty().Points[0].RuleEligible = nil
	missing.Data, err = proto.Marshal(&parsed)
	require.NoError(t, err)
	r.rejectLetter(t, r.publish(t, missing), "DLQ_MESSAGE_NOT_REPLAYABLE")
}

func (r *dlqRig) privateNotification(t *testing.T) {
	tenant, mid, notice := idgen.New(), idgen.New(), idgen.New()
	ev := dlqSource{"notify", "notify-send", mq.NotifySubject(tenant, "request"), mq.CETypeNotificationRequested}
	body, err := proto.Marshal(&eventv1.NotificationRequested{
		NotificationId: notice.String(), TenantId: tenant.String(), Mid: mid.String(), BusinessKey: "private-business-key",
		Variables: []*eventv1.NotificationVariable{{
			Key:   "private-var",
			Value: &eventv1.NotificationVariable_EnumValue{EnumValue: "PRIVATE_VALUE"},
		}},
	})
	require.NoError(t, err)
	msg := ev.event(tenant, body)
	msg.ID = mid
	name := r.publish(t, msg)
	row, err := r.messages.GetDlqMessage(dlqCaller(t, "owner"), &datav1.GetDlqMessageRequest{Name: name})
	require.NoError(t, err)
	require.Empty(t, row.GetPayload())
	require.Contains(t, row.GetPayloadJson(), notice.String())
	require.NotContains(t, row.GetPayloadJson(), "private")
	require.NotContains(t, row.GetPayloadJson(), "PRIVATE_VALUE")
	_, err = r.create(t, ev)
	dlqReason(t, err, "DLQ_MESSAGE_NOT_REPLAYABLE")
	r.rejectLetter(t, name, "DLQ_MESSAGE_NOT_REPLAYABLE")
}

func (r *dlqRig) rejectLetter(t *testing.T, name, reason string) {
	t.Helper()
	ctx := dlqCaller(t, "owner")
	_, err := r.messages.ReplayDlqMessage(ctx, &datav1.ReplayDlqMessageRequest{Name: name})
	dlqReason(t, err, reason)
	row, err := r.messages.GetDlqMessage(ctx, &datav1.GetDlqMessageRequest{Name: name})
	require.NoError(t, err)
	require.False(t, row.GetReplayable())
	_, err = r.messages.DiscardDlqMessage(ctx, &datav1.DiscardDlqMessageRequest{Name: name, Reason: "已核实来源失效"})
	require.NoError(t, err)
}

func (r *dlqRig) seedEventProof(t *testing.T, epoch uuid.UUID, ev mq.Event) {
	t.Helper()
	ctx := t.Context()
	js := r.w.mq.JetStream()
	require.NoError(t, mq.EnsureStreams(ctx, js, mq.UplinkStream(0, mq.StreamOptions{})))
	for _, target := range []struct {
		stream, subject string
		sequence        uint64
	}{
		{ev.Header.Get(mq.HeaderDLQStream), ev.Header.Get(mq.HeaderDLQSubject), 28},
		{mq.PartitionStreamName(mq.StreamUplink, 0), mq.UplinkSubject(0), 17},
	} {
		st, err := js.Stream(ctx, target.stream)
		require.NoError(t, err)
		info := st.CachedInfo()
		for i := info.State.LastSeq; i < target.sequence; i++ {
			_, err := js.Publish(ctx, target.subject, ev.Data)
			require.NoError(t, err)
		}
		const insert = `INSERT INTO ingest_progress(id,source_epoch,stream,stream_created_at,
 base_seq,tail_seq,contiguous_seq,max_event_seq) VALUES(?,?,?,?,0,?,0,'{0,0}')`
		err = r.db.Writer.Conn(ctx).Exec(insert, idgen.New(), epoch, target.stream, info.Created, target.sequence).Error
		require.NoError(t, err)
	}
}
