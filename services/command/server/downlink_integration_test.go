//go:build integration

package server

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/downlink"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

const node = "it-node"

func (e *stack) connect(t *testing.T, epoch int64) {
	t.Helper()
	s := session.Session{
		TenantID: e.tenant, ProductID: e.product, DeviceID: e.device, Epoch: epoch,
		Node: node, ConnectionID: testProductKey + ".lamp#" + strconv.FormatInt(epoch, 10),
		Revision: 2, ConnectTime: clock.Real().Now(), MQTTVersion: "5",
	}
	require.NoError(t, e.vk.HSet(t.Context(), session.Key(testProductKey, "lamp"), session.Encode(s)).Err())
	t.Cleanup(func() {
		require.NoError(t, e.vk.Del(context.WithoutCancel(t.Context()), session.Key(testProductKey, "lamp")).Err())
	})
}

func (e *stack) serve(t *testing.T, name string, h downlink.Handler) {
	t.Helper()
	sub, err := downlink.Serve(t.Context(), e.broker, name, h, downlink.ServeOptions{Workers: 1, BroadcastWorkers: 1})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sub.Unsubscribe()) })
	require.NoError(t, e.broker.Flush(t.Context()))
}

func written() *eventv1.DeliveryAck {
	return &eventv1.DeliveryAck{Result: eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN}
}

func (e *stack) event(ctx context.Context, kind, typ string, body *eventv1.DeviceEvent) error {
	mid := idgen.New()
	at := timestamppb.Now()
	body.Mid, body.TenantId, body.DeviceId, body.ProductId = mid.String(), e.tenant.String(), e.device.String(), e.product.String()
	body.EventTime, body.ReceiveTime = at, at
	_, err := e.pub.Publish(ctx, mq.Event{
		ID: mid, Tenant: e.tenant, Time: at.AsTime(), Subject: mq.EventSubject(0, kind, e.tenant, e.product),
		Type: typ, Payload: body,
	})
	return err
}

func (e *stack) fired(t *testing.T, spec *schedulerv1.TimerSpec) {
	t.Helper()
	id := idgen.New()
	event := &eventv1.TimerFired{
		FireId: id.String(), TenantId: e.tenant.String(), Owner: "command", Kind: spec.GetKind(),
		Key: spec.GetKey(), Version: spec.GetVersion(), FireTime: spec.GetFireTime(), ScheduleTime: timestamppb.Now(),
	}
	pub := mq.NewPublisher(e.broker, mq.PublisherOptions{Service: "scheduler"})
	_, err := pub.Publish(t.Context(), mq.Event{
		ID: id, Tenant: e.tenant, Time: event.GetFireTime().AsTime(),
		Subject: mq.TimerSubject("command", event.GetKind()), Type: mq.CETypeTimerFired, Payload: event,
	})
	require.NoError(t, err)
}

func (e *stack) wait(t *testing.T, name string, state commandv1.Command_State) *commandv1.Command {
	t.Helper()
	ctx := e.user(t)
	var current *commandv1.Command
	require.Eventually(t, func() bool {
		c, err := e.commands.GetCommand(ctx, &commandv1.GetCommandRequest{Name: name})
		if err != nil || c.GetState() != state {
			return false
		}
		current = c
		return true
	}, 8*time.Second, 20*time.Millisecond)
	return current
}

func (e *stack) answer(ctx context.Context, down *eventv1.DownlinkMessage, code int32) error {
	req, err := alink.ParseRequest(down.GetPayload())
	if err != nil {
		return err
	}
	return e.event(ctx, mq.EventTypeReply, mq.CETypeServiceReplied, &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY,
		Payload: &eventv1.DeviceEvent_Reply{Reply: &eventv1.CommandReply{
			DeviceMessageId: req.ID, Method: req.Method,
			Code: code, DataJson: `{"light":true}`, Message: "ok",
		}},
	})
}

func (e *stack) resend(t *testing.T) {
	ctx := e.user(t)
	c, err := e.commands.SetDeviceProperties(ctx, e.set())
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, c.GetState())
	require.NoError(t, e.vk.FlushAll(ctx).Err())
	received := make(chan *eventv1.DownlinkMessage, 4)
	e.serve(t, node, func(_ context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		received <- msg
		return written()
	})
	const epoch = 45
	e.connect(t, epoch)
	for range 2 {
		require.NoError(t, e.event(ctx, mq.EventTypeStatus, mq.CETypeStatusChanged, &eventv1.DeviceEvent{
			Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
			Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
				Epoch: epoch, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE,
			}},
		}))
	}
	spec := e.scheduler.find(t, biz.TimerResend, e.device.String())
	e.fired(t, spec)
	sent := e.wait(t, c.GetName(), commandv1.Command_STATE_SENT)
	require.Equal(t, c.GetRevision()+1, sent.GetRevision())
	require.Len(t, received, 1)
	msg := <-received
	require.Equal(t, c.GetName(), "commands/"+msg.GetMid())
	e.fired(t, spec)
	for range 2 {
		require.NoError(t, e.event(ctx, mq.EventTypeDelivery, mq.CETypeCommandDelivered, &eventv1.DeviceEvent{
			Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY,
			Payload: &eventv1.DeviceEvent_Delivery{Delivery: &eventv1.CommandDelivery{
				CommandMid: msg.GetMid(), Epoch: epoch, Node: node, ConnectionId: "lamp#1", Qos: 1,
			}},
		}))
	}
	e.wait(t, c.GetName(), commandv1.Command_STATE_DELIVERED)
	// 计数器和会话同时丢失后，已写出指令的数字 ID 仍由 PG 解析。
	require.NoError(t, e.vk.FlushAll(ctx).Err())
	for range 2 {
		require.NoError(t, e.answer(ctx, msg, 200))
	}
	done := e.wait(t, c.GetName(), commandv1.Command_STATE_SUCCEEDED)
	require.Equal(t, sent.GetRevision()+2, done.GetRevision())
	require.Equal(t, int32(200), done.GetReplyCode())
	require.Empty(t, received)
}

func (e *stack) retry(t *testing.T) {
	ctx := e.user(t)
	e.connect(t, 46)
	var count atomic.Int32
	received := make(chan *eventv1.DownlinkMessage, 4)
	e.serve(t, node, func(_ context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		received <- msg
		if count.Add(1) == 1 {
			return &eventv1.DeliveryAck{Result: eventv1.DeliveryResult_DELIVERY_RESULT_NOT_SUBSCRIBED}
		}
		return written()
	})
	c, err := e.commands.SendDeviceMessage(ctx, &commandv1.SendDeviceMessageRequest{
		Device: e.set().GetDevice(), Path: "ctrl/run",
		Payload: []byte{0xff, 0x00}, Qos: new(int32(0)),
	})
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_QUEUED, c.GetState())
	require.Len(t, received, 1)
	msg := <-received
	spec := e.scheduler.find(t, biz.TimerRetry, msg.GetMid())
	require.Equal(t, int64(1), spec.GetVersion())
	for range 2 {
		e.fired(t, spec)
	}
	done := e.wait(t, c.GetName(), commandv1.Command_STATE_SUCCEEDED)
	require.Equal(t, int32(2), done.GetAttempts())
	require.Equal(t, []byte{0xff, 0x00}, msg.GetPayload())
	require.Equal(t, "base64", done.GetParams().GetStructValue().GetFields()["encoding"].GetStringValue())
	require.Equal(t, msg.GetMid(), (<-received).GetMid())
	require.Equal(t, int32(2), count.Load())
}

func (e *stack) syncCall(t *testing.T) {
	ctx := e.user(t)
	e.connect(t, 47)
	var calls atomic.Int32
	blocked := make(chan struct{})
	defer close(blocked)
	e.serve(t, node, func(ctx context.Context, msg *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		calls.Add(1)
		if err := e.answer(ctx, msg, 200); err != nil {
			t.Errorf("发布应答 %v", err)
		}
		select {
		case <-blocked:
		case <-ctx.Done():
		}
		return written()
	})
	req := &commandv1.FetchDevicePropertiesRequest{
		Device: e.set().GetDevice(), RequestId: idgen.NewString(),
		Timeout: durationpb.New(time.Second),
	}
	c, err := e.commands.FetchDeviceProperties(ctx, req)
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_SUCCEEDED, c.GetState())
	require.True(t, c.GetOutput().GetStructValue().GetFields()["light"].GetBoolValue())
	replay, err := e.commands.FetchDeviceProperties(ctx, req)
	require.NoError(t, err)
	require.Equal(t, c.GetName(), replay.GetName())
	require.Equal(t, int32(1), calls.Load())
}

func (e *stack) failedScheduler(t *testing.T) {
	e.connect(t, 48)
	e.scheduler.fail.Store(true)
	defer e.scheduler.fail.Store(false)
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return written()
	})
	ctx := e.user(t)
	_, err := e.commands.FetchDeviceProperties(ctx, &commandv1.FetchDevicePropertiesRequest{Device: e.set().GetDevice()})
	require.ErrorIs(t, err, biz.ErrUnavailable)
	require.Zero(t, calls.Load())
	c, err := e.commands.InvokeDeviceService(ctx, &commandv1.InvokeDeviceServiceRequest{Device: e.set().GetDevice(), ServiceId: "reboot"})
	require.NoError(t, err)
	require.Equal(t, commandv1.Command_STATE_SENT, c.GetState())
	require.Equal(t, int32(1), calls.Load())
}

func (e *stack) broadcast(t *testing.T) {
	ctx := e.user(t)
	score := float64(clock.Real().Now().Add(time.Minute).UnixMilli())
	require.NoError(t, e.vk.ZAdd(ctx, session.NodeIndexKey(), redis.Z{Score: score, Member: node}, redis.Z{Score: score, Member: "node-b"}).Err())
	var calls atomic.Int32
	e.serve(t, node, func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		ack := written()
		ack.RecipientCount = 7
		return ack
	})
	e.serve(t, "node-b", func(context.Context, *eventv1.DownlinkMessage, bool) *eventv1.DeliveryAck {
		calls.Add(1)
		return &eventv1.DeliveryAck{Result: eventv1.DeliveryResult_DELIVERY_RESULT_ERROR, Detail: "publish_failed"}
	})
	req := &commandv1.CreateBroadcastRequest{RequestId: idgen.NewString(), Broadcast: &commandv1.Broadcast{
		ProductKey: testProductKey, Path: "announce", Payload: []byte{0xff},
	}}
	b, err := e.broadcasts.CreateBroadcast(ctx, req)
	require.NoError(t, err)
	require.Equal(t, int32(2), b.GetNodeCount())
	require.Equal(t, int32(1), b.GetRespondedNodeCount())
	require.Equal(t, int64(7), b.GetRecipientCount())
	replay, err := e.broadcasts.CreateBroadcast(ctx, req)
	require.NoError(t, err)
	require.Equal(t, b.GetName(), replay.GetName())
	require.Equal(t, int32(2), calls.Load())
	got, err := e.broadcasts.GetBroadcast(ctx, &commandv1.GetBroadcastRequest{Name: b.GetName()})
	require.NoError(t, err)
	require.Empty(t, got.GetPayload())
	list, err := e.broadcasts.ListBroadcasts(ctx, &commandv1.ListBroadcastsRequest{Filter: `product_key="p123456789"`})
	require.NoError(t, err)
	require.Len(t, list.GetBroadcasts(), 1)
}
