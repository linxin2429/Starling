package data

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Forwarder 原样转发已经形成完整 CloudEvents 头的消息。
type Forwarder interface {
	ForwardCore(context.Context, string, *mq.Message) error
}

// Events 在事务内写出站事件，提交后尽力推送同一份字节与消息头。
type Events struct {
	writer     audit.EventWriter
	recorder   *audit.Recorder
	publisher  Forwarder
	builder    *mq.Builder
	ids        idgen.Generator
	partitions int
	metrics    *Metrics
}

// NewEvents 将审计和设备事件连接到同一个事务发件箱。
func NewEvents(w audit.EventWriter, p Forwarder, partitions int, clk clock.Clock, ids idgen.Generator, m *Metrics,
) (*Events, error) {
	recorder, err := audit.NewRecorder("command", w, audit.WithClock(clk))
	if err != nil {
		return nil, err
	}
	return &Events{
		writer: w, recorder: recorder, publisher: p, builder: mq.NewBuilder("command", clk, ids),
		ids: ids, partitions: partitions, metrics: m,
	}, nil
}

func stamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	return timestamppb.New(t)
}

func count(n int64) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	if n < 0 {
		return 0
	}
	return int32(n)
}

func commandRecord(c *biz.Command) *eventv1.CommandRecord {
	typ := eventv1.CommandType_value["COMMAND_TYPE_"+strings.ToUpper(string(c.Type))]
	mode := eventv1.CommandMode_value["COMMAND_MODE_"+strings.ToUpper(string(c.Mode))]
	state := eventv1.CommandState_value["COMMAND_STATE_"+strings.ToUpper(string(c.State))]
	record := &eventv1.CommandRecord{
		CommandMid: c.ID.String(), Revision: c.Revision, DeliveryUnconfirmed: new(c.DeliveryUnconfirmed()),
		Type: eventv1.CommandType(typ), Mode: eventv1.CommandMode(mode), State: eventv1.CommandState(state),
		Method: c.Method, Topic: c.Topic, Qos: c.QoS, DeviceMessageId: c.MessageID(), ParamsJson: c.ParamsJSON,
		ReplyCode: c.ReplyCode, ReplyMessage: c.ReplyMessage, OutputJson: c.OutputJSON, ErrorReason: c.ErrorReason,
		CreatedBy: c.Creator, CreateTime: stamp(c.CreatedAt), SentTime: stamp(c.SentAt),
		DeliveredTime: stamp(c.DeliveredAt),
		FinishTime:    stamp(c.FinishedAt), ExpireTime: stamp(c.ExpireTime()), Attempts: count(c.Attempts),
	}
	if c.TerminalRevision > 0 {
		record.TerminalRevision = new(c.TerminalRevision)
	}
	if c.Rule != nil {
		record.ActionId = c.Rule.ActionID.String()
	}
	return record
}

func (e *Events) append(ctx context.Context, tx *gorm.DB, c *biz.Command) (mq.Event, error) {
	mid := e.ids.New()
	payload := &eventv1.DeviceEvent{
		Mid: mid.String(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND,
		TenantId: c.TenantID.String(), ProductId: c.ProductID.String(), DeviceId: c.DeviceID.String(),
		EventTime: stamp(c.UpdatedAt), ReceiveTime: stamp(c.UpdatedAt),
		Payload: &eventv1.DeviceEvent_Command{Command: commandRecord(c)},
	}
	if c.Creator == biz.RuleCreator {
		if c.Rule == nil || c.Rule.ActionID == uuid.Nil || c.Rule.RootMID == uuid.Nil ||
			c.Rule.CausationMID == uuid.Nil || c.Rule.Hop < 1 || c.Rule.Hop > 8 {
			return mq.Event{}, biz.ErrRuleUnsafe
		}
		payload.Hop = c.Rule.Hop
		payload.RootMid, payload.CausationMid = c.Rule.RootMID.String(), c.Rule.CausationMID.String()
	} else {
		payload.RootMid = payload.GetMid()
	}
	if err := protovalidate.Validate(payload); err != nil {
		return mq.Event{}, fmt.Errorf("校验指令事件: %w", err)
	}
	data, err := proto.Marshal(payload)
	if err != nil {
		return mq.Event{}, fmt.Errorf("序列化指令事件: %w", err)
	}
	partition := mq.Partition(c.DeviceID, e.partitions)
	event := mq.Event{
		ID: mid, Tenant: c.TenantID, Type: mq.CETypeCommandStateChanged, Time: c.UpdatedAt,
		Subject: mq.EventSubject(partition, mq.EventTypeCmd, c.TenantID, c.ProductID), Data: data,
	}
	return event, e.writer.Add(ctx, tx, event)
}

func (e *Events) push(ctx context.Context, event mq.Event) {
	msg, err := e.builder.Build(ctx, &event)
	if err == nil {
		original := &mq.Message{Subject: msg.Subject, Header: msg.Header, Data: msg.Data}
		err = e.publisher.ForwardCore(ctx, mq.RealtimeSubject(event.Tenant, mq.EventTypeCmd), original)
	}
	if err != nil {
		e.metrics.Degraded(ctx, "rt", err)
	}
}

// Notify 在应答事务已经提交后，向等待方转发原始的消息体和头部。
func (e *Events) Notify(ctx context.Context, mid uuid.UUID, msg *mq.Message) error {
	return e.publisher.ForwardCore(ctx, mq.RPCReplySubject(mid), msg)
}
