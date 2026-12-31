package data

import (
	"fmt"
	"math"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func optionalID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

func propertyValue(v tsl.Value) (*eventv1.PropertyValue, error) {
	out := new(eventv1.PropertyValue)
	switch v.Type {
	case tsl.TypeInt, tsl.TypeLong, tsl.TypeDate, tsl.TypeEnum:
		out.Value = &eventv1.PropertyValue_IntValue{IntValue: v.Int}
	case tsl.TypeFloat, tsl.TypeDouble:
		out.Value = &eventv1.PropertyValue_DoubleValue{DoubleValue: v.Float}
	case tsl.TypeText:
		out.Value = &eventv1.PropertyValue_StringValue{StringValue: v.Text}
	case tsl.TypeBool:
		out.Value = &eventv1.PropertyValue_BoolValue{BoolValue: v.Bool}
	case tsl.TypeStruct, tsl.TypeArray:
		out.Value = &eventv1.PropertyValue_JsonValue{JsonValue: string(v.JSON)}
	default:
		return nil, fmt.Errorf("%w: 未知属性类型", biz.ErrEventInvalid)
	}
	return out, nil
}

func properties(e *biz.Event) (*eventv1.DeviceEvent_Property, error) {
	out := &eventv1.PropertyReport{
		ThingModelVersion: e.ModelVersion, Dropped: e.Dropped, Points: make([]*eventv1.PropertyPoint, len(e.Points)),
	}
	// 未切换来源代的兼容路径不签发资格，分区 0 也必须有显式存在位。
	if s := e.Source; s.Epoch != "" {
		if s.Partition < 0 || s.Partition > math.MaxInt32 || s.Sequence <= 0 {
			return nil, biz.ErrEventInvalid
		}
		out.SourceSeq, out.SourceEpoch, out.SourcePartition = s.Sequence, s.Epoch, new(uint32(s.Partition))
	}
	for i := range e.Points {
		pt := &e.Points[i]
		value, err := propertyValue(pt.Value)
		if err != nil {
			return nil, err
		}
		out.Points[i] = &eventv1.PropertyPoint{
			PropertyId: pt.Identifier, Value: value, SampleTime: timestamppb.New(pt.Time),
		}
		if out.SourcePartition != nil {
			out.Points[i].RuleEligible = new(pt.RuleEligible)
		}
	}
	return &eventv1.DeviceEvent_Property{Property: out}, nil
}

func connectivity(s *biz.State) *eventv1.DeviceEvent_Connectivity {
	state := eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE
	if s.Online {
		state = eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE
	}
	return &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
		State: state, Epoch: s.Epoch, Node: s.Node, Reason: s.Reason,
		RemoteAddr: s.RemoteAddr, Protocol: eventv1.Protocol(s.Protocol),
	}}
}

// eventPayload 同时选择 subject 类型、ce-type 和对应载荷，避免三者分离。
func eventPayload(e *biz.Event, partition int) (mq.Event, error) {
	body := &eventv1.DeviceEvent{
		Mid: e.MID.String(), TenantId: e.TenantID.String(), DeviceId: e.DeviceID.String(),
		ProductId: e.ProductID.String(),
		GatewayId: optionalID(e.GatewayID), EventTime: timestamppb.New(e.EventTime),
		ReceiveTime: timestamppb.New(e.ReceiveTime),
		Backfill:    e.Backfill, Simulated: e.Simulated, EventTimeCorrected: e.Corrected,
	}
	var kind, typ string
	switch {
	case len(e.Points) > 0:
		kind, typ = mq.EventTypeProp, mq.CETypePropertyReported
		body.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY
		props, err := properties(e)
		if err != nil {
			return mq.Event{}, err
		}
		body.Payload = props
	case e.State != nil:
		kind, typ = mq.EventTypeStatus, mq.CETypeStatusChanged
		body.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS
		body.Payload = connectivity(e.State)
	case e.Report != nil:
		kind, typ = mq.EventTypeEvent, mq.CETypeEventReported
		body.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT
		body.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{
			EventId: e.Report.ID, Level: e.Report.Level, ParamsJson: e.Report.ParamsJSON,
		}}
	case e.Raw != nil:
		kind, typ = mq.EventTypeRaw, mq.CETypeRawReported
		body.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_RAW
		body.Payload = &eventv1.DeviceEvent_Raw{Raw: &eventv1.RawMessage{
			Topic: e.Raw.Topic, Payload: e.Raw.Payload, ContentJson: e.Raw.ContentJSON, ScriptCode: int32(e.Raw.Code),
		}}
	case e.Command != nil:
		c := e.Command
		kind, typ = mq.EventTypeReply, mq.CETypeServiceReplied
		body.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY
		body.Payload = &eventv1.DeviceEvent_Reply{Reply: &eventv1.CommandReply{
			CommandMid: c.CommandMID, DeviceMessageId: c.ID, Method: c.Method,
			Code: c.Code, Message: c.Message, DataJson: c.DataJSON,
		}}
	case e.Delivery != nil:
		d := e.Delivery
		kind, typ = mq.EventTypeDelivery, mq.CETypeCommandDelivered
		body.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY
		body.Payload = &eventv1.DeviceEvent_Delivery{Delivery: &eventv1.CommandDelivery{
			CommandMid: d.CommandMID, Node: d.Node, ConnectionId: d.ConnectionID, Epoch: d.Epoch, Qos: 1,
		}}
	default:
		return mq.Event{}, biz.ErrEventInvalid
	}
	return mq.Event{
		ID: e.MID, Tenant: e.TenantID, Time: e.EventTime, Payload: body, Type: typ,
		Subject: mq.EventSubject(partition, kind, e.TenantID, e.ProductID),
	}, nil
}

func encodeDeviceEvent(e *biz.Event, partition int) (mq.Event, error) {
	ev, err := eventPayload(e, partition)
	if err != nil {
		return mq.Event{}, err
	}
	ev.Data, err = proto.MarshalOptions{Deterministic: true}.Marshal(ev.Payload)
	if err != nil {
		return mq.Event{}, fmt.Errorf("%w: %w", biz.ErrEventInvalid, err)
	}
	ev.Payload = nil
	return ev, nil
}

// EventCodec 用与 EVENTS 相同的规则编码写入遥测日志的事件。
type EventCodec struct{}

// Encode 返回确定性编码的 DeviceEvent。
func (EventCodec) Encode(e *biz.Event) ([]byte, error) {
	ev, err := encodeDeviceEvent(e, 0)
	return ev.Data, err
}

func traceMessage(tr *biz.MessageTrace) *eventv1.MessageTrace {
	return &eventv1.MessageTrace{
		Mid: tr.MID.String(), TenantId: tr.TenantID.String(), ProductId: tr.ProductID.String(),
		DeviceId:  tr.DeviceID.String(),
		GatewayId: optionalID(tr.GatewayID), ReceiveTime: timestamppb.New(tr.ReceiveTime),
		Topic: tr.Topic, Method: tr.Method,
		DeviceMessageId: tr.ID, Code: int32(tr.Code), Reason: tr.Reason, PayloadSize: wireCount(tr.PayloadSize),
		Payload: tr.Payload, EventCount: wireCount(tr.EventCount),
		ProcessLatency: durationpb.New(tr.Latency), Node: tr.Node,
		Qos: tr.QoS, Protocol: eventv1.Protocol(tr.Protocol), Simulated: tr.Simulated,
		Duplicate: tr.Duplicate, Dropped: tr.Dropped,
	}
}

func wireCount(n int) int32 {
	if n < 0 || n > 1<<20 {
		return 0
	}
	return int32(n)
}
