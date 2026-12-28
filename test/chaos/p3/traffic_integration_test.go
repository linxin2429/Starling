//go:build integration

package p3

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/chaos/natscluster"
)

type flow struct {
	tenant, epoch, device, product uuid.UUID
	events, records                jetstream.Stream
	processor, rule                *mq.Publisher
	readers                        map[string]jetstream.Consumer
	first                          pair
}

func newFlow(t *testing.T, c *natscluster.Cluster, bindings []binding, processor, rule, writer *client) *flow {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	f := &flow{
		tenant: c.DeliveryTenant, epoch: c.SourceEpoch, device: idgen.New(), product: idgen.New(),
		processor: mq.NewPublisher(processor.Conn, mq.PublisherOptions{Service: "processor"}),
		rule:      mq.NewPublisher(rule.Conn, mq.PublisherOptions{Service: "rule"}),
		readers:   make(map[string]jetstream.Consumer),
	}
	var err error
	f.events, err = rule.JetStream().Stream(ctx, bindings[0].stream)
	require.NoError(t, err)
	f.records, err = rule.JetStream().Stream(ctx, mq.StreamRuleExec)
	require.NoError(t, err)
	for _, b := range bindings {
		// 服务凭据只绑定已预置的持久消费者，不创建替代者。
		bus := writer
		if b.durable == eval {
			bus = rule
		}
		f.readers[b.durable], err = bus.JetStream().Consumer(ctx, b.stream, b.durable)
		require.NoError(t, err)
	}
	return f
}

type packet struct {
	msg    *nats.Msg
	seq    uint64
	stream jetstream.Stream
	pub    *mq.Publisher
}

type pair struct{ property, record packet }

func (f *flow) sample(t *testing.T, seq uint32) pair {
	t.Helper()
	now := clock.Real().Now().UTC().Truncate(time.Millisecond)
	at := timestamppb.New(now)
	mid, record := idgen.New(), idgen.New()
	trace := "00-" + idgen.Compact(mid) + "-" + idgen.Compact(record)[16:] + "-01"
	ctx := mq.ExtractTrace(t.Context(), nats.Header{mq.HeaderTraceparent: {trace}})
	event, err := mq.NewBuilder("processor", nil, nil).Build(ctx, &mq.Event{
		Subject: mq.EventSubject(0, mq.EventTypeProp, f.tenant, f.product), ID: mid,
		Tenant: f.tenant, Type: mq.CETypePropertyReported, Time: now,
		Payload: &eventv1.DeviceEvent{
			Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY, Mid: mid.String(), TenantId: f.tenant.String(),
			ProductId: f.product.String(), DeviceId: f.device.String(), ReceiveTime: at, EventTime: at,
			Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
				ThingModelVersion: 1, SourceSeq: int64(seq), SourcePartition: new(uint32(0)), SourceEpoch: f.epoch.String(),
				Points: []*eventv1.PropertyPoint{{
					PropertyId: "temperature", SampleTime: at, RuleEligible: new(true),
					Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 8 + float64(seq)}},
				}},
			}},
		},
	})
	require.NoError(t, err)
	require.Equal(t, trace, event.Header.Get(mq.HeaderTraceparent))
	summary, err := mq.NewBuilder("rule", nil, nil).Build(ctx, &mq.Event{
		Subject: mq.RuleExecSubject(f.tenant), ID: record, Tenant: f.tenant, Type: mq.CETypeRuleExecutionRecorded, Time: now,
		Payload: &eventv1.RuleExecutionRecorded{
			TenantId: f.tenant.String(), RecordId: record.String(), RecordTime: at, ExecutionId: idgen.NewString(),
			RuleId: idgen.NewString(), BindingId: idgen.NewString(), VersionId: idgen.NewString(), Revision: 1,
			InputMid: mid.String(), RootMid: mid.String(), DeviceId: f.device.String(),
			Duration:   durationpb.New(time.Millisecond),
			SourceKind: eventv1.RuleExecutionRecorded_SOURCE_KIND_PROPERTY, State: eventv1.RuleExecutionRecorded_STATE_SUCCEEDED,
		},
	})
	require.NoError(t, err)
	require.Equal(t, trace, summary.Header.Get(mq.HeaderTraceparent))
	return pair{packet{event, uint64(seq), f.events, f.processor}, packet{summary, uint64(seq), f.records, f.rule}}
}

func (p packet) publish(t *testing.T, duplicate bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ack, err := p.pub.PublishMsg(ctx, p.msg)
	require.NoError(t, err)
	require.Equal(t, mq.PubAck{Stream: p.stream.CachedInfo().Config.Name, Sequence: p.seq, Duplicate: duplicate}, ack)
}

// 核对原始 protobuf 字节和业务身份，重连和服务端重投不能替换消息 ID。
func (p packet) check(t *testing.T, subject string, header nats.Header, data []byte) {
	t.Helper()
	require.Equal(t, p.msg.Subject, subject)
	require.Equal(t, p.msg.Data, data)
	for key, values := range p.msg.Header {
		require.Equal(t, values, header.Values(key), key)
	}
	require.Empty(t, header.Get(mq.HeaderReplay))
}

func (p packet) retained(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	msg, err := p.stream.GetMsg(ctx, p.seq)
	require.NoError(t, err)
	require.Equal(t, p.seq, msg.Sequence)
	p.check(t, msg.Subject, msg.Header, msg.Data)
}

func (f *flow) receive(t *testing.T, name string, p packet, attempt uint64, confirm bool) jetstream.Msg {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	msg, err := f.readers[name].Next(jetstream.FetchContext(ctx))
	require.NoError(t, err, name)
	meta, err := msg.Metadata()
	require.NoError(t, err)
	require.Equal(t, name, meta.Consumer)
	require.Equal(t, p.stream.CachedInfo().Config.Name, meta.Stream)
	require.Equal(t, p.seq, meta.Sequence.Stream)
	require.Equal(t, attempt, meta.NumDelivered, name)
	p.check(t, msg.Subject(), msg.Headers(), msg.Data())
	if confirm {
		require.NoError(t, msg.DoubleAck(ctx), name)
	}
	if attempt > 1 {
		t.Logf("%s 原序号 %d 第 %d 次投递，原始消息与身份一致", name, p.seq, attempt)
	}
	return msg
}

func (f *flow) position(t *testing.T, name string, floor, deliveries uint64, pending int) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		info, err := f.readers[name].Info(ctx)
		require.NoError(c, err)
		assert.Equal(c, floor, info.AckFloor.Stream, "连续确认流序号")
		assert.Equal(c, deliveries, info.Delivered.Consumer, "累计投递")
		assert.Zero(c, info.NumPending, "未投递")
		assert.Equal(c, pending, info.NumAckPending, "未确认")
		if pending == 0 {
			assert.Equal(c, deliveries, info.AckFloor.Consumer, "连续确认消费者序号")
		}
	}, 8*time.Second, 200*time.Millisecond, "%s 确认位置不符", name)
}

func empty(t *testing.T, s jetstream.Stream, seq uint64) {
	t.Helper()
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		info, err := s.Info(ctx)
		return err == nil && info.State.Msgs == 0 && info.State.LastSeq == seq
	}, 8*time.Second, 200*time.Millisecond, "%s 确认后未排空", s.CachedInfo().Config.Name)
}

func (f *flow) sendProperty(t *testing.T, p packet) {
	t.Helper()
	p.publish(t, false)
	f.receive(t, td, p, 1, true)
	f.receive(t, latest, p, 1, true)
}

// TD 和 latest 逐一确认，最后一份兴趣尚未确认时仍能按原序号读取。
func (f *flow) fresh(t *testing.T, seq uint32, confirm bool) pair {
	t.Helper()
	p := f.sample(t, seq)
	f.sendProperty(t, p.property)
	p.property.retained(t)
	f.receive(t, eval, p.property, 1, confirm)
	if confirm {
		empty(t, f.events, uint64(seq))
	}
	p.record.publish(t, false)
	f.receive(t, archive, p.record, 1, confirm)
	return p
}

func (f *flow) initial(t *testing.T) {
	t.Helper()
	f.first = f.fresh(t, 1, false)
	f.position(t, td, 1, 1, 0)
	f.position(t, latest, 1, 1, 0)
	f.position(t, eval, 0, 1, 1)
	f.position(t, archive, 0, 1, 1)
	f.first.property.retained(t)
	f.first.record.retained(t)
}

func (f *flow) degraded(t *testing.T) {
	t.Helper()
	f.first.property.publish(t, true)
	f.first.record.publish(t, true)
	f.position(t, td, 1, 1, 0)
	f.position(t, latest, 1, 1, 0)
	f.first.property.retained(t)
	f.first.record.retained(t)
	// 不发 NAK，真实等待 rule-eval 的 30 秒确认期限。
	f.receive(t, eval, f.first.property, 2, true)
	empty(t, f.events, 1)
	f.fresh(t, 2, true)
	f.position(t, eval, 2, 3, 0)
	// 第二条执行摘要已经确认，第一条仍缺确认，连续水位不能提前。
	f.position(t, archive, 0, 2, 1)
	f.first.record.retained(t)
}

func (f *flow) restored(t *testing.T) {
	t.Helper()
	f.first.record.retained(t)
	f.receive(t, archive, f.first.record, 2, true)
	f.position(t, archive, 2, 3, 0)
	empty(t, f.records, 2)
	f.fresh(t, 3, true)
	empty(t, f.records, 3)
	f.position(t, td, 3, 3, 0)
	f.position(t, latest, 3, 3, 0)
	f.position(t, eval, 3, 4, 0)
	f.position(t, archive, 3, 4, 0)
	t.Log("四个消费者均连续确认到序号 3，累计投递 TD=3 latest=3 rule-eval=4 data-rule-exec=4，未结 0")
}
