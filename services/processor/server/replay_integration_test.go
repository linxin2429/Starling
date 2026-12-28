//go:build integration

package server

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
)

// TestModelReplay 保留真实 DLQ 的正文和 ce-id，模拟模型修复后由新副本接手重放。
// 先行的 REPLY 在 JetStream 中仍然只有一份，PROPERTY 的编号也不因首次中断而改变。
func TestModelReplay(t *testing.T) {
	f := newFlow(t)
	part := mq.Partition(f.device, 2)
	js := f.conn.JetStream()
	events, err := js.CreateOrUpdateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, part),
		jetstream.ConsumerConfig{Durable: "verify-replay", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	e := f.newMessage("property/get_reply", `{"id":"`+idgen.Compact(idgen.New())+`","code":200,"data":{"power":55}}`)
	e.ProductKey = "ReplayModel"
	e.Topic = strings.Replace(e.Topic, "Product1", e.ProductKey, 1)
	f.send(t, e, false)
	dlq := f.wait(t, mq.DLQSubject("processor", "processor-uplink"), e.Mid, 1)
	subj := mq.EventSubject(part, mq.EventTypeReply, f.tenant, f.product)
	original := f.wait(t, subj, e.Mid, 1)
	require.Equal(t, mq.UplinkSubject(part), dlq.Header.Get(mq.HeaderDLQSubject))
	require.Nil(t, f.find(mq.TraceSubject(part), e.Mid, 1))
	f.stop()
	f.repaired.Store(true)
	f.h = runNode(t, f.config)
	ack, err := f.pub.Publish(t.Context(), mq.Event{
		ID: uuid.MustParse(dlq.ID()), Tenant: dlq.Tenant(), Time: dlq.Time(), Type: mq.CETypeUplinkReceived,
		Subject: dlq.Header.Get(mq.HeaderDLQSubject), Header: nats.Header{mq.HeaderReplay: {"1"}},
		Data: dlq.Data, MsgID: e.Mid + "-r1",
	})
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	require.Equal(t, original.Data, f.wait(t, subj, e.Mid, 2).Data)
	attr := f.event(t, mq.EventTypeProp, idgen.Derive(uuid.MustParse(e.Mid), 1).String())
	require.EqualValues(t, 55, attr.GetProperty().GetPoints()[0].GetValue().GetIntValue())
	require.EqualValues(t, 2, f.trace(t, e.Mid).EventCount)
	info, err := events.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, info.NumPending)
}

func TestResendBeforeOriginal(t *testing.T) {
	f := newFlow(t)
	first := f.newMessage("property/post", postBody)
	resent := f.newMessage("property/post", postBody)
	for first.Mid[32:] == resent.Mid[32:] {
		resent.Mid = idgen.NewString()
	}
	first.ReceiveTime = timestamppb.New(resent.ReceiveTime.AsTime().Truncate(5 * time.Minute).Add(-time.Second))
	f.send(t, resent, false)
	require.Len(t, f.event(t, mq.EventTypeProp, resent.Mid).GetProperty().GetPoints(), 1)
	reply := f.downlink(t, 1) // 去重记录在应答之前写入
	f.send(t, first, false)
	tr := f.trace(t, first.Mid)
	require.EqualValues(t, 200, tr.Code)
	require.True(t, tr.Duplicate)
	require.Zero(t, tr.EventCount)
	require.Equal(t, reply.Payload, f.downlink(t, 2).Payload)
	subj := mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeProp, f.tenant, f.product)
	require.Nil(t, f.find(subj, first.Mid, 1))
	f.verifyEmptyDLQ(t)
}

// replay 模拟设备上行在处理完毕与确认之间中断，保留原始身份和正文，让新投递通过上游去重窗口。
func (f *flow) replay(t *testing.T, e *eventv1.UplinkEnvelope) {
	t.Helper()
	ack, err := f.pub.Publish(t.Context(), mq.Event{
		ID: uuid.MustParse(e.Mid), Tenant: f.tenant, Time: e.ReceiveTime.AsTime(), Type: mq.CETypeUplinkReceived,
		Subject: mq.UplinkSubject(mq.Partition(f.device, 2)), Header: nats.Header{mq.HeaderReplay: {"1"}},
		Payload: e, MsgID: e.Mid + "-r1",
	})
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
}

// TestInterruptedCommit 先置入与第一次处理完全相同的已确认事件，Valkey 中还没有去重记录。
// 补处理时 JetStream 吸收相同事件。收到应答后又重投一次，这次应直接复用已写入的设备码。
func TestInterruptedCommit(t *testing.T) {
	f := newFlow(t)
	part := mq.Partition(f.device, 2)
	events, err := f.conn.JetStream().CreateOrUpdateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, part),
		jetstream.ConsumerConfig{Durable: "verify-commit", AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	e := f.debugMessage("property/post", postBody)
	subj := mq.EventSubject(part, mq.EventTypeProp, f.tenant, f.product)
	seed := &eventv1.DeviceEvent{
		Mid: e.Mid, TenantId: e.TenantId, ProductId: e.ProductId, DeviceId: e.DeviceId,
		ReceiveTime: e.ReceiveTime, EventTime: e.ReceiveTime, Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
		Payload: &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
			ThingModelVersion: 1, Points: []*eventv1.PropertyPoint{{
				PropertyId: "power", SampleTime: e.ReceiveTime,
				Value: &eventv1.PropertyValue{Value: &eventv1.PropertyValue_IntValue{IntValue: 42}},
			}},
		}},
	}
	pub := mq.NewPublisher(f.conn, mq.PublisherOptions{Service: "processor"})
	ack, err := pub.Publish(t.Context(), mq.Event{
		ID: uuid.MustParse(e.Mid), Tenant: f.tenant, Time: e.ReceiveTime.AsTime(), Type: mq.CETypePropertyReported,
		Subject: subj, Payload: seed,
	})
	require.NoError(t, err)
	require.False(t, ack.Duplicate)
	f.send(t, e, false)
	first := f.wait(t, subj, e.Mid, 1)
	require.Equal(t, first.Data, f.wait(t, subj, e.Mid, 2).Data)
	require.EqualValues(t, 200, f.trace(t, e.Mid).Code)
	reply := f.downlink(t, 1)
	f.replay(t, e)
	require.Equal(t, reply.Payload, f.downlink(t, 2).Payload)
	require.Nil(t, f.find(subj, e.Mid, 3))
	require.Nil(t, f.find(mq.TraceSubject(part), e.Mid, 2))
	info, err := events.Info(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, info.NumPending)
	f.verifyEmptyDLQ(t)
}

func (f *flow) nextTimer(t *testing.T) *schedulerv1.TimerSpec {
	t.Helper()
	select {
	case v := <-f.schedule:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("未收到离线登记请求")
		return nil
	}
}

// TestReplayAfterRegistration 重复登记的时刻、版本和载荷一致。第一次到期复核能看到重连，
// 重投时第二次连接也已断开，无法再证明曾经重连，两次断开的事件 ID 必须各自稳定。
func TestReplayAfterRegistration(t *testing.T) {
	f := newFlow(t)
	e := f.disconnect(0)
	f.send(t, e, false)
	first := f.nextTimer(t)
	f.replay(t, e)
	repeated := f.nextTimer(t)
	require.True(t, proto.Equal(first, repeated))
	f.reconnect(t, e, f.device, time.Second)
	f.schedule <- first
	f.deliverTimer(t, e, false)
	subject := mq.EventSubject(mq.Partition(f.device, 2), mq.EventTypeStatus, f.tenant, f.product)
	require.Nil(t, f.find(subject, e.Mid, 1))
	require.NoError(t, f.store.Del(t.Context(), session.Key(e.ProductKey, e.DeviceName)).Err())
	next := f.disconnect(0)
	next.Epoch = e.Epoch + 1
	next.ReceiveTime = timestamppb.New(e.ReceiveTime.AsTime().Add(2 * time.Second))
	f.fire(t, next, false)
	f.schedule <- repeated
	f.deliverTimer(t, e, false)
	newer := f.event(t, mq.EventTypeStatus, next.Mid)
	older := f.event(t, mq.EventTypeStatus, e.Mid)
	require.Equal(t, next.Epoch, newer.GetConnectivity().GetEpoch())
	require.Equal(t, e.Epoch, older.GetConnectivity().GetEpoch())
	require.NotEqual(t, older.Mid, newer.Mid)
	require.Nil(t, f.find(subject, e.Mid, 2))
	require.Nil(t, f.find(subject, next.Mid, 2))
	f.verifyEmptyDLQ(t)
}
