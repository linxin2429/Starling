package data

import (
	"errors"
	"math"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

// 只显式映射契约允许的字段，避免将节点、来源 IP、创建者或指令入参转给终端。
func encode(kind biz.Kind, frame *pushv1.ServerFrame) (biz.Frame, error) {
	b, err := protojson.Marshal(frame)
	if err != nil {
		return biz.Frame{}, err
	}
	return biz.Frame{Event: kind.String(), Data: b}, nil
}

func propertyFrame(e *eventv1.DeviceEvent) (biz.Frame, error) {
	points := e.GetProperty().GetPoints()
	samples := make([]*pushv1.PropertyUpdate_Sample, 0, len(points))
	for _, point := range points {
		samples = append(samples, &pushv1.PropertyUpdate_Sample{
			PropertyId: point.GetPropertyId(), Value: propertyValue(point.GetValue()),
			Ts: point.GetSampleTime().AsTime().UnixMilli(),
		})
	}
	v := &pushv1.PropertyUpdate{
		Device: "devices/" + e.GetDeviceId(), Mid: e.GetMid(), Samples: samples,
		Backfill: e.GetBackfill(), Simulated: e.GetSimulated(),
	}
	return encode(biz.Property, &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Property{Property: v}})
}

func propertyValue(p *eventv1.PropertyValue) *pushv1.PropertyUpdate_Value {
	v := &pushv1.PropertyUpdate_Value{}
	switch x := p.GetValue().(type) {
	case *eventv1.PropertyValue_IntValue:
		v.Value = &pushv1.PropertyUpdate_Value_IntValue{IntValue: x.IntValue}
	case *eventv1.PropertyValue_DoubleValue:
		v.Value = &pushv1.PropertyUpdate_Value_DoubleValue{DoubleValue: x.DoubleValue}
	case *eventv1.PropertyValue_BoolValue:
		v.Value = &pushv1.PropertyUpdate_Value_BoolValue{BoolValue: x.BoolValue}
	case *eventv1.PropertyValue_StringValue:
		v.Value = &pushv1.PropertyUpdate_Value_StringValue{StringValue: x.StringValue}
	case *eventv1.PropertyValue_JsonValue:
		v.Value = &pushv1.PropertyUpdate_Value_JsonValue{JsonValue: x.JsonValue}
	}
	return v
}

func validPoints(report *eventv1.PropertyReport) bool {
	for _, p := range report.GetPoints() {
		if p.GetPropertyId() == "" || !p.GetSampleTime().IsValid() || p.GetValue().GetValue() == nil {
			return false
		}
		d := p.GetValue().GetDoubleValue()
		if math.IsNaN(d) || math.IsInf(d, 0) {
			return false
		}
	}
	return len(report.GetPoints()) != 0
}

func stateOf(s eventv1.ConnectivityState) devicev1.DeviceConnectivity_State {
	name := strings.TrimPrefix(eventv1.ConnectivityState_name[int32(s)], "CONNECTIVITY_")
	if name == "STATE_SLEEP" {
		name = "STATE_SLEEPING"
	}
	return devicev1.DeviceConnectivity_State(devicev1.DeviceConnectivity_State_value[name])
}

func statusUpdate(e *eventv1.DeviceEvent) (*pushv1.ServerFrame, error) {
	c := e.GetConnectivity()
	state := stateOf(c.GetState())
	protocol := eventv1.Protocol_name[int32(c.GetProtocol())]
	if state == 0 || protocol == "" || c.GetProtocol() == 0 || !e.GetEventTime().IsValid() {
		return nil, errors.New("push: 无效的设备状态")
	}
	v := &pushv1.StatusUpdate{
		Device: "devices/" + e.GetDeviceId(), State: state,
		ChangeTime: e.GetEventTime(), Reason: c.GetReason(), Epoch: c.GetEpoch(),
		Protocol: strings.ToLower(strings.TrimPrefix(protocol, "PROTOCOL_")),
	}
	return &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Status{Status: v}}, nil
}

func commandType(s eventv1.CommandType) commandv1.Command_Type {
	name := strings.TrimPrefix(eventv1.CommandType_name[int32(s)], "COMMAND_")
	return commandv1.Command_Type(commandv1.Command_Type_value[name])
}

func commandState(s eventv1.CommandState) commandv1.Command_State {
	name := strings.TrimPrefix(eventv1.CommandState_name[int32(s)], "COMMAND_")
	return commandv1.Command_State(commandv1.Command_State_value[name])
}

func commandUpdate(e *eventv1.DeviceEvent) (*pushv1.ServerFrame, error) {
	c := e.GetCommand()
	typ, state := commandType(c.GetType()), commandState(c.GetState())
	if typ == 0 || state == 0 || !e.GetEventTime().IsValid() || c.GetCommandMid() == "" || c.GetRevision() <= 0 {
		return nil, errors.New("push: 无效的指令状态")
	}
	v := &pushv1.CommandUpdate{
		Command: "commands/" + c.GetCommandMid(), Device: "devices/" + e.GetDeviceId(), Revision: c.GetRevision(),
		Type: typ, State: state, Method: c.GetMethod(), ReplyCode: c.GetReplyCode(), ReplyMessage: c.GetReplyMessage(),
		OutputJson: c.GetOutputJson(), ErrorReason: c.GetErrorReason(), UpdateTime: e.GetEventTime(),
	}
	return &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Command{Command: v}}, nil
}

func taskFrame(e *eventv1.TaskUpdate) (biz.Frame, error) {
	v := &pushv1.TaskUpdate{
		Task: e.GetName(), Service: e.GetService(), Kind: e.GetKind(), State: e.GetState(),
		ProgressPercent: e.GetProgressPercent(), ErrorReason: e.GetErrorReason(), UpdateTime: e.GetUpdateTime(),
	}
	return encode(biz.Task, &pushv1.ServerFrame{Frame: &pushv1.ServerFrame_Task{Task: v}})
}
