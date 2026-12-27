//go:build integration

package server

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

type consumerInput struct {
	durable string
	msg     *nats.Msg
}

type consumerResult struct {
	state     commandv1.Command_State
	code      int32
	attempts  int32
	revision  int64
	rawEvents int
}

const replayRevisions = 5

// TestCommandConsumerReplay 让同一设备的两条离线指令分别走单次顺序投递和逆序重放。
// 每个消费者都收到两条有先后关系的消息，逐条等它确认，避免把尚未处理的消息误判成幂等。
func TestCommandConsumerReplay(t *testing.T) {
	e := startStack(t)
	conn, err := db.Open(t.Context(), e.migrator)
	require.NoError(t, err)
	t.Cleanup(conn.Close)
	subject := mq.EventSubject(0, mq.EventTypeCmd, e.tenant, e.product)
	js := e.broker.JetStream()
	events, err := js.CreateConsumer(t.Context(), mq.PartitionStreamName(mq.StreamEvents, 0),
		jetstream.ConsumerConfig{
			Durable: "verify-command-versions", FilterSubject: subject, AckPolicy: jetstream.AckExplicitPolicy,
		})
	require.NoError(t, err)
	var control []consumerResult
	for i, name := range []string{"single", "reordered-duplicate-replay"} {
		if !t.Run(name, func(t *testing.T) {
			reorder := i > 0
			cmds := e.exerciseConsumers(t, int64(101+i*2), reorder)
			got := e.commandResults(t, conn, events, cmds, i*len(cmds)*replayRevisions, reorder)
			if !reorder {
				control = got
			} else {
				require.Equal(t, control, got, "投递顺序、重投和死信重放不得改变终态和原始事件数量")
			}
			dlq, err := js.Stream(t.Context(), mq.StreamDLQ)
			require.NoError(t, err)
			require.Zero(t, dlq.CachedInfo().State.Msgs)
		}) {
			return
		}
	}
}

func (e *stack) exerciseConsumers(t *testing.T, epoch int64, reorder bool) []*commandv1.Command {
	t.Helper()
	ctx := e.user(t)
	cmds := make([]*commandv1.Command, 2)
	for i := range cmds {
		c, err := e.commands.SetDeviceProperties(ctx, e.set())
		require.NoError(t, err)
		require.Equal(t, commandv1.Command_STATE_QUEUED, c.GetState())
		cmds[i] = c
	}
	received := make(chan *eventv1.DownlinkMessage, 16)
	e.serve(t, node, func(_ context.Context, m *eventv1.DownlinkMessage, _ bool) *eventv1.DeliveryAck {
		received <- m
		return written()
	})
	e.connect(t, epoch)
	e.onlineAndResend(t, epoch, reorder)
	require.Len(t, received, len(cmds))

	feedback := make([]consumerInput, 0, 2*len(cmds))
	for _, c := range cmds {
		e.wait(t, c.GetName(), commandv1.Command_STATE_SENT)
		m := <-received
		require.Equal(t, c.GetName(), "commands/"+m.GetMid())
		feedback = append(feedback, e.feedbackInputs(t, m, epoch)...)
	}
	if reorder {
		// 两个 durable 均先见到第二条指令，且第二条业务应答先于它的送达回执。
		feedback = []consumerInput{feedback[3], feedback[2], feedback[0], feedback[1]}
	}
	e.consumeInputs(t, feedback, reorder)
	require.Empty(t, received)
	for i, c := range cmds {
		current, err := e.commands.GetCommand(ctx, &commandv1.GetCommandRequest{Name: c.GetName()})
		require.NoError(t, err)
		require.Equal(t, commandv1.Command_STATE_SUCCEEDED, current.GetState())
		require.EqualValues(t, 200, current.GetReplyCode())
		require.True(t, current.GetOutput().GetStructValue().GetFields()["light"].GetBoolValue())
		require.NotNil(t, current.GetSentTime())
		require.NotNil(t, current.GetDeliveredTime())
		require.NotNil(t, current.GetFinishTime())
		require.False(t, current.GetDeliveryUnconfirmed())
		require.EqualValues(t, 1, current.GetAttempts())
		require.EqualValues(t, replayRevisions, current.GetRevision())
		cmds[i] = current
	}
	return cmds
}

func (e *stack) onlineAndResend(t *testing.T, epoch int64, reorder bool) {
	t.Helper()
	versions := []int64{epoch - 1, epoch}
	if reorder {
		slices.Reverse(versions)
	}
	now := clock.Real().Now()
	statuses := make([]consumerInput, 0, len(versions))
	timers := make([]consumerInput, 0, len(versions))
	for _, v := range versions {
		connect := now.Add(time.Duration(v-epoch) * time.Second)
		event := &eventv1.DeviceEvent{
			Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
			Payload: &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
				Epoch: v, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE,
			}},
		}
		statuses = append(statuses, e.deviceInput(t, mq.EventTypeStatus, mq.CETypeStatusChanged, connect, event))
	}
	e.consumeInputs(t, statuses, reorder)
	for _, v := range versions {
		spec := e.scheduler.findVersion(t, biz.TimerResend, e.device.String(), v)
		id := idgen.New()
		fired := &eventv1.TimerFired{
			FireId: id.String(), TenantId: e.tenant.String(), Owner: "command", Kind: spec.GetKind(),
			Key: spec.GetKey(), Version: v, FireTime: spec.GetFireTime(), ScheduleTime: timestamppb.New(now),
		}
		msg, err := mq.NewBuilder("scheduler", clock.Real(), nil).Build(t.Context(), &mq.Event{
			ID: id, Tenant: e.tenant, Time: fired.GetFireTime().AsTime(), Subject: mq.TimerSubject("command", fired.GetKind()),
			Type: mq.CETypeTimerFired, Payload: fired,
		})
		require.NoError(t, err)
		timers = append(timers, consumerInput{"command-timer", msg})
	}
	e.consumeInputs(t, timers, reorder)
}

func (e *stack) feedbackInputs(t *testing.T, m *eventv1.DownlinkMessage, epoch int64) []consumerInput {
	t.Helper()
	req, err := alink.ParseRequest(m.GetPayload())
	require.NoError(t, err)
	receipt := &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY,
		Payload: &eventv1.DeviceEvent_Delivery{Delivery: &eventv1.CommandDelivery{
			CommandMid: m.GetMid(), Epoch: epoch, Node: node, ConnectionId: "lamp#1", Qos: 1,
		}},
	}
	reply := &eventv1.DeviceEvent{
		Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY,
		Payload: &eventv1.DeviceEvent_Reply{Reply: &eventv1.CommandReply{
			DeviceMessageId: req.ID, Method: req.Method, Code: 200, Message: "ok", DataJson: `{"light":true}`,
		}},
	}
	return []consumerInput{
		e.deviceInput(t, mq.EventTypeDelivery, mq.CETypeCommandDelivered, clock.Real().Now(), receipt),
		e.deviceInput(t, mq.EventTypeReply, mq.CETypeServiceReplied, clock.Real().Now(), reply),
	}
}

func (e *stack) deviceInput(t *testing.T, kind, typ string, at time.Time, body *eventv1.DeviceEvent) consumerInput {
	t.Helper()
	mid := idgen.New()
	body.Mid, body.TenantId = mid.String(), e.tenant.String()
	body.DeviceId, body.ProductId = e.device.String(), e.product.String()
	body.EventTime, body.ReceiveTime = timestamppb.New(at), timestamppb.New(at)
	msg, err := mq.NewBuilder("processor", clock.Real(), nil).Build(t.Context(), &mq.Event{
		ID: mid, Tenant: e.tenant, Time: at, Subject: mq.EventSubject(0, kind, e.tenant, e.product), Type: typ, Payload: body,
	})
	require.NoError(t, err)
	return consumerInput{"command-" + kind, msg}
}

func (e *stack) consumeInputs(t *testing.T, inputs []consumerInput, repeat bool) {
	t.Helper()
	acks := make([]mq.PubAck, len(inputs))
	for i, in := range inputs {
		acks[i] = e.publishAndConfirm(t, in.durable, in.msg)
	}
	if !repeat {
		return
	}
	for i, in := range inputs {
		h := maps.Clone(in.msg.Header)
		h.Set(mq.HeaderMsgID, h.Get(mq.HeaderID)+"-dup")
		duplicate := e.publishAndConfirm(t, in.durable, &nats.Msg{Subject: in.msg.Subject, Header: h, Data: in.msg.Data})
		require.Greater(t, duplicate.Sequence, acks[i].Sequence)
		replay := e.replayConsumer(t, in, acks[i])
		require.Greater(t, replay.Sequence, duplicate.Sequence)
	}
}

func (e *stack) publishAndConfirm(t *testing.T, durable string, msg *nats.Msg) mq.PubAck {
	t.Helper()
	ack, err := e.pub.PublishMsg(t.Context(), msg)
	require.NoError(t, err)
	require.False(t, ack.Duplicate, "注入的副本没有通过流去重窗口")
	stream := mq.PartitionStreamName(mq.StreamEvents, 0)
	if durable == "command-timer" {
		stream = mq.StreamTimers
	}
	require.Equal(t, stream, ack.Stream)
	require.Eventually(t, func() bool {
		n, err := e.broker.ConsumerAckFloor(t.Context(), stream, durable)
		return err == nil && n >= ack.Sequence
	}, 8*time.Second, 20*time.Millisecond, "等待 %s 确认 %s/%d", durable, stream, ack.Sequence)
	return ack
}

// 按 MQ-58 把已经处理成功的消息放入真实 DLQ，并按单条重放协议恢复。运维 API 在 e2e 验证。
func (e *stack) replayConsumer(t *testing.T, in consumerInput, origin mq.PubAck) mq.PubAck {
	t.Helper()
	ctx := t.Context()
	h := maps.Clone(in.msg.Header)
	seq := strconv.FormatUint(origin.Sequence, 10)
	h.Set(mq.HeaderMsgID, "dlq-"+origin.Stream+"-"+seq+"-"+in.durable)
	h.Set(mq.HeaderDLQSubject, in.msg.Subject)
	h.Set(mq.HeaderDLQStream, origin.Stream)
	h.Set(mq.HeaderDLQSequence, seq)
	h.Set(mq.HeaderDLQConsumer, in.durable)
	h.Set(mq.HeaderDLQDelivered, "1")
	h.Set(mq.HeaderDLQReason, mq.DLQReasonPermanent+":REPLAY_TEST")
	h.Set(mq.HeaderDLQTime, clock.Real().Now().UTC().Format(mq.TimeLayout))
	js := e.broker.JetStream()
	ack, err := js.PublishMsg(ctx, &nats.Msg{
		Subject: mq.DLQSubject("command", in.durable), Header: h, Data: in.msg.Data,
	})
	require.NoError(t, err)
	require.Equal(t, mq.StreamDLQ, ack.Stream)
	require.False(t, ack.Duplicate)
	dlq, err := js.Stream(ctx, mq.StreamDLQ)
	require.NoError(t, err)
	letter, err := dlq.GetMsg(ctx, ack.Sequence)
	require.NoError(t, err)
	require.Equal(t, in.msg.Data, letter.Data)
	require.Equal(t, in.msg.Header.Get(mq.HeaderID), letter.Header.Get(mq.HeaderID))
	h = maps.Clone(letter.Header)
	for key := range h {
		if strings.HasPrefix(key, "Iot-Dlq-") || strings.HasPrefix(key, "Nats-") {
			delete(h, key)
		}
	}
	h.Set(mq.HeaderReplay, "1")
	h.Set(mq.HeaderMsgID, h.Get(mq.HeaderID)+"-r1")
	replayed := e.publishAndConfirm(t, in.durable, &nats.Msg{
		Subject: letter.Header.Get(mq.HeaderDLQSubject), Header: h, Data: letter.Data,
	})
	require.NoError(t, dlq.DeleteMsg(ctx, ack.Sequence))
	return replayed
}

// 消费者确认后没有未提交的业务变化，再等 outbox 发布完成。按原始行数与独立订阅的
// 消息数分别核对，不以命令归档按 revision 合并后的行数或当前 revision 推算发布次数。
func (e *stack) commandResults(t *testing.T, conn *db.DB, events jetstream.Consumer,
	cmds []*commandv1.Command, previous int, reorder bool,
) []consumerResult {
	t.Helper()
	ctx := t.Context()
	subject := mq.EventSubject(0, mq.EventTypeCmd, e.tenant, e.product)
	total := len(cmds) * replayRevisions
	var stored, published int
	require.Eventually(t, func() bool {
		row := conn.Gorm().WithContext(ctx).Raw(`SELECT count(id), count(published_at) FROM mq_outbox
			WHERE tenant_id=? AND subject=? AND ce_type=?`, e.tenant, subject, mq.CETypeCommandStateChanged).Row()
		return row.Scan(&stored, &published) == nil && stored >= previous+total && published == stored
	}, 15*time.Second, 50*time.Millisecond, "等待原始 cmd 事件全部发布")
	require.Equal(t, previous+total, stored)
	info, err := events.Info(ctx)
	require.NoError(t, err)
	require.EqualValues(t, total, info.NumPending)
	byCommand := make(map[string][]*eventv1.CommandRecord)
	for range total {
		record := e.readCommandEvent(t, conn, events, subject)
		id := record.GetCommandMid()
		byCommand[id] = append(byCommand[id], record)
	}
	require.Len(t, byCommand, len(cmds))
	results := make([]consumerResult, 0, len(cmds))
	for i, c := range cmds {
		records := byCommand[strings.TrimPrefix(c.GetName(), "commands/")]
		checkRevisions(t, records, c, reorder && i == 1)
		results = append(results, consumerResult{
			state: c.GetState(), code: c.GetReplyCode(), attempts: c.GetAttempts(),
			revision: c.GetRevision(), rawEvents: len(records),
		})
	}
	return results
}

func (e *stack) readCommandEvent(t *testing.T, conn *db.DB, events jetstream.Consumer,
	subject string,
) *eventv1.CommandRecord {
	t.Helper()
	m, err := events.Next(jetstream.FetchMaxWait(5 * time.Second))
	require.NoError(t, err)
	require.Equal(t, subject, m.Subject())
	require.Equal(t, mq.CETypeCommandStateChanged, m.Headers().Get(mq.HeaderType))
	var ev eventv1.DeviceEvent
	require.NoError(t, proto.Unmarshal(m.Data(), &ev))
	require.Equal(t, e.tenant.String(), ev.GetTenantId())
	require.Equal(t, e.device.String(), ev.GetDeviceId())
	require.Equal(t, e.product.String(), ev.GetProductId())
	require.Equal(t, ev.GetMid(), m.Headers().Get(mq.HeaderID))
	require.Equal(t, ev.GetMid(), m.Headers().Get(mq.HeaderMsgID))
	require.NotNil(t, ev.GetCommand())
	var payload []byte
	err = conn.Gorm().WithContext(t.Context()).Raw(`SELECT payload FROM mq_outbox
		WHERE tenant_id=? AND subject=? AND id=? AND published_at IS NOT NULL`,
		e.tenant, subject, ev.GetMid()).Row().Scan(&payload)
	require.NoError(t, err)
	require.Equal(t, payload, m.Data())
	require.NoError(t, m.DoubleAck(t.Context()))
	return ev.GetCommand()
}

func checkRevisions(t *testing.T, records []*eventv1.CommandRecord, c *commandv1.Command, lateDelivery bool) {
	t.Helper()
	require.Len(t, records, replayRevisions)
	slices.SortFunc(records, func(a, b *eventv1.CommandRecord) int {
		return cmp.Compare(a.GetRevision(), b.GetRevision())
	})
	want := []eventv1.CommandState{
		eventv1.CommandState_COMMAND_STATE_CREATED,
		eventv1.CommandState_COMMAND_STATE_QUEUED,
		eventv1.CommandState_COMMAND_STATE_SENT,
		eventv1.CommandState_COMMAND_STATE_DELIVERED,
		eventv1.CommandState_COMMAND_STATE_SUCCEEDED,
	}
	if lateDelivery {
		// 终态后的首次送达只补记 delivered_at，不能退回 DELIVERED 或遗漏这个新版本。
		want[3] = eventv1.CommandState_COMMAND_STATE_SUCCEEDED
		require.Nil(t, records[3].GetDeliveredTime())
	}
	for i, rec := range records {
		require.EqualValues(t, i+1, rec.GetRevision())
		require.Equal(t, want[i], rec.GetState())
	}
	last := records[len(records)-1]
	require.Equal(t, c.GetRevision(), last.GetRevision())
	require.Equal(t, c.GetReplyCode(), last.GetReplyCode())
	require.Equal(t, c.GetAttempts(), last.GetAttempts())
	require.NotNil(t, last.GetSentTime())
	require.NotNil(t, last.GetDeliveredTime())
	require.NotNil(t, last.GetFinishTime())
}
