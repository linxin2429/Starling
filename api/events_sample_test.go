package api_test

import (
	"errors"
	"flag"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
)

// updateSamples 为 true 时重新生成样例文件。只在新增事件类型时使用：已提交的历史样例不得被改写（TEST-37）。
var updateSamples = flag.Bool("update-event-samples", false, "生成缺失的事件样例（不覆盖已有文件）")

// sampleDir 是事件二进制样例目录（TEST-37）。
const sampleDir = "testdata/events"

// 样例中使用的固定值，保证生成结果确定。
const (
	sampleTenantID   = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	samplePlatformID = "00000000-0000-7000-8000-000000000001"
	sampleUserID     = "0190f3c2-7a4b-7c3d-8e5f-0123456789ac"
	sampleEventID    = "0190f3c2-7a4b-7c3d-8e5f-0123456789ad"

	sampleTraceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
)

var sampleTime = time.Date(2026, 11, 9, 8, 0, 0, 0, time.UTC)

// eventSample 描述一种 ce-type 的样例：如何构造（只在生成时使用）以及如何解码校验。
type eventSample struct {
	// build 构造样例消息。
	build func() (proto.Message, error)
	// decode 解码样例并校验关键字段。
	decode func(data []byte) error
}

// sampleTelemetryRecord 返回遥测帧中的一条记录。event 只需是任意字节，编码由事件自身的样例覆盖。
func sampleTelemetryRecord() *eventv1.TelemetryRecord {
	return &eventv1.TelemetryRecord{
		Event: []byte{0x0a, 0x01, 0x31}, Traceparent: sampleTraceparent, Sequence: 42, Index: 0,
	}
}

func checkTelemetryRecord(records []*eventv1.TelemetryRecord) error {
	if len(records) != 1 || records[0].GetSequence() != 42 {
		return fmt.Errorf("records = %v，期望一条序号 42 的记录", records)
	}
	return requireNonEmpty("event 与 traceparent", string(records[0].GetEvent()), records[0].GetTraceparent())
}

// domainSample 构造领域事件样例：DomainEvent 外壳 + 指定载荷；source 取事件类型的第一段（MQ-29）。
func domainSample(eventType, aggregateType string, version int64, payload proto.Message) eventSample {
	source, _, _ := strings.Cut(eventType, ".")
	return eventSample{
		build: func() (proto.Message, error) {
			body, err := anypb.New(payload)
			if err != nil {
				return nil, fmt.Errorf("打包载荷: %w", err)
			}
			return &eventv1.DomainEvent{
				Id:               sampleEventID,
				Type:             eventType,
				Source:           source,
				TenantId:         sampleTenantID,
				AggregateType:    aggregateType,
				AggregateId:      sampleTenantID,
				AggregateVersion: version,
				OccurTime:        timestamppb.New(sampleTime),
				Actor: &eventv1.Actor{
					Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: sampleUserID, DisplayName: "admin",
				},
				Payload: body,
			}, nil
		},
		decode: func(data []byte) error {
			var ev eventv1.DomainEvent
			if err := proto.Unmarshal(data, &ev); err != nil {
				return fmt.Errorf("解码 DomainEvent: %w", err)
			}
			if ev.GetType() != eventType {
				return fmt.Errorf("type = %q，期望 %q", ev.GetType(), eventType)
			}
			target := payload.ProtoReflect().New().Interface()
			if err := ev.GetPayload().UnmarshalTo(target); err != nil {
				return fmt.Errorf("解码载荷 %T: %w", payload, err)
			}
			return nil
		},
	}
}

// taskStepSample 构造 TASKS 流上的任务步骤样例（ADR-0036，全平台共用 TaskStep）。
func taskStepSample(kind string) eventSample {
	return eventSample{
		build: func() (proto.Message, error) {
			return &eventv1.TaskStep{TenantId: sampleTenantID, TaskId: sampleEventID, Kind: kind, Step: 1}, nil
		},
		decode: func(data []byte) error {
			var step eventv1.TaskStep
			if err := proto.Unmarshal(data, &step); err != nil {
				return fmt.Errorf("解码 TaskStep: %w", err)
			}
			if step.GetKind() != kind {
				return fmt.Errorf("kind = %q，期望 %q", step.GetKind(), kind)
			}
			if step.GetTenantId() == "" || step.GetTaskId() == "" {
				return errors.New("tenant_id 与 task_id 必须非空")
			}
			return nil
		},
	}
}

// deviceEventSample 构造 EVENTS 流上的标准化设备事件样例（DeviceEvent，type 与 payload 一一对应）。
func deviceEventSample(typ eventv1.DeviceEventType, build func(*eventv1.DeviceEvent)) eventSample {
	return eventSample{
		build: func() (proto.Message, error) {
			ev := &eventv1.DeviceEvent{
				Mid:         sampleEventID,
				Type:        typ,
				TenantId:    sampleTenantID,
				ProductId:   sampleUserID,
				DeviceId:    samplePlatformID,
				EventTime:   timestamppb.New(sampleTime),
				ReceiveTime: timestamppb.New(sampleTime),
			}
			build(ev)
			return ev, nil
		},
		decode: func(data []byte) error {
			var ev eventv1.DeviceEvent
			if err := proto.Unmarshal(data, &ev); err != nil {
				return fmt.Errorf("解码 DeviceEvent: %w", err)
			}
			if ev.GetType() != typ {
				return fmt.Errorf("type = %v，期望 %v", ev.GetType(), typ)
			}
			if ev.GetTenantId() == "" || ev.GetDeviceId() == "" || ev.GetPayload() == nil {
				return errors.New("tenant_id、device_id 与 payload 必须非空")
			}
			return nil
		},
	}
}

// auditSample 构造全平台共用的审计记录样例。
func auditSample() eventSample {
	return eventSample{
		build: func() (proto.Message, error) {
			newValue, err := structpb.NewStruct(map[string]any{"display_name": "张三", "email": "z***@example.com"})
			if err != nil {
				return nil, fmt.Errorf("构造 new_value: %w", err)
			}
			return &eventv1.AuditRecord{
				Id:            sampleEventID,
				Source:        "iam",
				TenantId:      sampleTenantID,
				Actor:         &eventv1.Actor{Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: sampleUserID},
				ActorTenantId: samplePlatformID,
				Method:        "/iot.iam.v1.UserService/UpdateUser",
				Permission:    "iam:user:update",
				Action:        "updated",
				ResourceType:  "iam.iot/User",
				ResourceName:  "users/" + sampleUserID,
				NewValue:      newValue,
				ChangedFields: []string{"display_name"},
				Result:        eventv1.AuditRecord_RESULT_SUCCEEDED,
				OccurTime:     timestamppb.New(sampleTime),
			}, nil
		},
		decode: func(data []byte) error {
			var rec eventv1.AuditRecord
			if err := proto.Unmarshal(data, &rec); err != nil {
				return fmt.Errorf("解码 AuditRecord: %w", err)
			}
			if rec.GetTenantId() == "" || rec.GetId() == "" {
				return errors.New("tenant_id 与 id 必须非空")
			}
			return nil
		},
	}
}

// messageSample 构造不带外壳、直接以消息体发布的样例（信封、下行、追踪、定时器、节点控制等）；
// check 校验解码结果的关键字段。
func messageSample[T proto.Message](msg T, check func(T) error) eventSample {
	return eventSample{
		build: func() (proto.Message, error) { return msg, nil },
		decode: func(data []byte) error {
			got, ok := msg.ProtoReflect().New().Interface().(T)
			if !ok {
				return fmt.Errorf("无法构造 %T", msg)
			}
			if err := proto.Unmarshal(data, got); err != nil {
				return fmt.Errorf("解码 %T: %w", msg, err)
			}
			return check(got)
		},
	}
}

// requireNonEmpty 校验关键字符串字段非空；names 是这些字段的名称列表，用于错误信息。
func requireNonEmpty(names string, values ...string) error {
	for _, v := range values {
		if v == "" {
			return fmt.Errorf("%s 必须非空", names)
		}
	}
	return nil
}

// taskUpdateSample 构造 rt.{tenant}.task 上的长任务状态推送样例（pkg/lro）；collection 为任务资源的集合名。
func taskUpdateSample(service, kind, collection string) eventSample {
	return messageSample(&eventv1.TaskUpdate{
		TenantId: sampleTenantID, Name: collection + "/" + sampleEventID,
		Service: service, Kind: kind, State: eventv1.TaskUpdate_STATE_RUNNING, ProgressPercent: 40,
		CreatedBy: "user:" + sampleUserID, UpdateTime: timestamppb.New(sampleTime),
	}, func(m *eventv1.TaskUpdate) error {
		if m.GetKind() != kind {
			return fmt.Errorf("kind = %q，期望 %q", m.GetKind(), kind)
		}
		return requireNonEmpty("tenant_id、name 与 service", m.GetTenantId(), m.GetName(), m.GetService())
	})
}

func messageTrace(sysTopic, node string) *eventv1.MessageTrace {
	return &eventv1.MessageTrace{
		Mid: sampleEventID, TenantId: sampleTenantID, ProductId: sampleUserID, DeviceId: samplePlatformID,
		ReceiveTime: timestamppb.New(sampleTime), Topic: sysTopic + "/thing/property/post",
		Method: "thing.property.post", DeviceMessageId: "1", Code: 200, PayloadSize: 56, EventCount: 1,
		ProcessLatency: durationpb.New(3 * time.Millisecond), Node: node, Qos: 1,
		Protocol: eventv1.Protocol_PROTOCOL_MQTT, Dropped: []string{"unknownProp"},
	}
}

func checkMessageTrace(m *eventv1.MessageTrace) error {
	if m.GetCode() == 0 {
		return errors.New("code 必须大于 0")
	}
	if len(m.GetDropped()) == 0 {
		return errors.New("样例应带 dropped")
	}
	return requireNonEmpty("mid、tenant_id 与 device_id", m.GetMid(), m.GetTenantId(), m.GetDeviceId())
}

// dataPlaneSamples 登记 P2 数据面的 ce-type 样例（docs/design/data-plane.md 第 6.3 节）。
func dataPlaneSamples() map[string]eventSample {
	const (
		productKey = "a1B2c3D4e5F"
		deviceName = "sensor-001"
		node       = "mqtt-0"
		connID     = productKey + "." + deviceName + "#1"
		commandMid = "0190f3c2-7a4b-7c3d-8e5f-0123456789ae"
	)
	sysTopic := "/sys/" + productKey + "/" + deviceName
	return map[string]eventSample{
		"iot.connector.uplink.received.v1": messageSample(&eventv1.UplinkEnvelope{
			Mid: sampleEventID, Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH,
			TenantId: sampleTenantID, ProductId: sampleUserID, DeviceId: samplePlatformID,
			ProductKey: productKey, DeviceName: deviceName, Protocol: eventv1.Protocol_PROTOCOL_MQTT,
			Node: node, ConnectionId: connID, Epoch: 1, Topic: sysTopic + "/thing/property/post",
			Payload:     []byte(`{"id":"1","version":"1.0","params":{"temperature":23.5}}`),
			Qos:         1,
			ReceiveTime: timestamppb.New(sampleTime), RemoteAddr: "192.0.2.10:52044",
			Properties: map[string]string{"mqtt.version": "5", "mqtt.dup": "0", "mqtt.will": "0"},
		}, func(m *eventv1.UplinkEnvelope) error {
			if m.GetKind() != eventv1.UplinkKind_UPLINK_KIND_PUBLISH {
				return fmt.Errorf("kind = %v，期望 PUBLISH", m.GetKind())
			}
			return requireNonEmpty("mid、tenant_id、device_id 与 topic", m.GetMid(), m.GetTenantId(), m.GetDeviceId(), m.GetTopic())
		}),
		"iot.connector.uplink.framed.v1": messageSample(&eventv1.UplinkFrame{
			Entries: []*eventv1.UplinkFrameEntry{{Envelope: []byte{0x0a, 0x01, 0x31}, Traceparent: sampleTraceparent}},
		}, func(m *eventv1.UplinkFrame) error {
			if len(m.GetEntries()) != 1 {
				return fmt.Errorf("entries = %d，期望 1", len(m.GetEntries()))
			}
			return requireNonEmpty("envelope 与 traceparent",
				string(m.GetEntries()[0].GetEnvelope()), m.GetEntries()[0].GetTraceparent())
		}),
		"iot.device.telemetry.framed.v1": messageSample(&eventv1.TelemetryFrame{
			SourceEpoch: sampleEventID, Partition: 3,
			Start:   &eventv1.TelemetrySource{Sequence: 41, Index: 7, Last: true},
			Through: &eventv1.TelemetrySource{Sequence: 42, Index: 1, Last: true},
			Records: []*eventv1.TelemetryRecord{sampleTelemetryRecord()},
			Outcomes: []*eventv1.TelemetryOutcome{{
				Sequence: 42, Index: 1, Conclusion: eventv1.TelemetryOutcome_CONCLUSION_REJECTED,
				Mid: sampleEventID, TenantId: sampleTenantID, ProductId: sampleUserID, Code: 6250,
				Reason: "TSL_MISMATCH", Field: "temperature", Dropped: []string{"temperature"},
			}},
			Writer: "processor-0",
		}, func(m *eventv1.TelemetryFrame) error {
			if m.GetThrough().GetSequence() != 42 || !m.GetThrough().GetLast() || len(m.GetOutcomes()) != 1 {
				return fmt.Errorf("来源终点或结论不符：%v", m.GetThrough())
			}
			return checkTelemetryRecord(m.GetRecords())
		}),
		"iot.device.telemetry.diverted.v1": messageSample(&eventv1.TelemetryRetry{
			Reader: "rule-eval", SourceEpoch: sampleEventID, Partition: 3, FrameSequence: 9,
			Items: []*eventv1.TelemetryRetryItem{{Index: 5, Record: sampleTelemetryRecord()}},
		}, func(m *eventv1.TelemetryRetry) error {
			if m.GetFrameSequence() != 9 || len(m.GetItems()) != 1 || m.GetItems()[0].GetIndex() != 5 {
				return fmt.Errorf("帧序号或下标不符：%d", m.GetFrameSequence())
			}
			return errors.Join(requireNonEmpty("reader", m.GetReader()),
				checkTelemetryRecord([]*eventv1.TelemetryRecord{m.GetItems()[0].GetRecord()}))
		}),
		"iot.device.property.reported.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
			func(ev *eventv1.DeviceEvent) {
				ev.Payload = &eventv1.DeviceEvent_Property{Property: &eventv1.PropertyReport{
					Points: []*eventv1.PropertyPoint{{
						PropertyId: "temperature",
						Value:      &eventv1.PropertyValue{Value: &eventv1.PropertyValue_DoubleValue{DoubleValue: 23.5}},
						SampleTime: timestamppb.New(sampleTime),
					}},
					ThingModelVersion: 1,
				}}
			}),
		"iot.device.event.reported.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT,
			func(ev *eventv1.DeviceEvent) {
				ev.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{
					EventId: "overheat", Level: "alert", ParamsJson: `{"temperature":85.2}`,
				}}
			}),
		"iot.device.service.replied.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY,
			func(ev *eventv1.DeviceEvent) {
				ev.Payload = &eventv1.DeviceEvent_Reply{Reply: &eventv1.CommandReply{
					CommandMid: commandMid, DeviceMessageId: commandMid, Method: "thing.service.reboot",
					Code: 200, DataJson: `{"result":"ok"}`,
				}}
			}),
		"iot.device.raw.reported.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_RAW,
			func(ev *eventv1.DeviceEvent) {
				ev.Payload = &eventv1.DeviceEvent_Raw{Raw: &eventv1.RawMessage{
					Topic: "/" + productKey + "/" + deviceName + "/user/update", Payload: []byte{0x01, 0x00, 0xeb},
					ContentJson: `{"temperature":23.5}`, ScriptCode: 200,
				}}
			}),
		"iot.device.command.delivered.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY,
			func(ev *eventv1.DeviceEvent) {
				ev.Payload = &eventv1.DeviceEvent_Delivery{Delivery: &eventv1.CommandDelivery{
					CommandMid: commandMid, Node: node, ConnectionId: connID, Epoch: 1, Qos: 1,
				}}
			}),
		"iot.command.command.state_changed.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND,
			func(ev *eventv1.DeviceEvent) {
				ev.Mid = commandMid
				ev.Payload = &eventv1.DeviceEvent_Command{Command: &eventv1.CommandRecord{
					CommandMid: commandMid, Revision: 3,
					Type: eventv1.CommandType_COMMAND_TYPE_SERVICE_INVOKE, Mode: eventv1.CommandMode_COMMAND_MODE_SYNC,
					State: eventv1.CommandState_COMMAND_STATE_SUCCEEDED, Method: "thing.service.reboot",
					Topic: sysTopic + "/thing/service/reboot", Qos: 1, DeviceMessageId: commandMid,
					ParamsJson: `{"delay":5}`, ReplyCode: 200, OutputJson: `{"result":"ok"}`,
					CreatedBy: "user:" + sampleUserID, CreateTime: timestamppb.New(sampleTime),
					SentTime: timestamppb.New(sampleTime), DeliveredTime: timestamppb.New(sampleTime),
					FinishTime: timestamppb.New(sampleTime), ExpireTime: timestamppb.New(sampleTime.Add(time.Minute)),
					Attempts: 1,
				}}
			}),
		// v1 只有历史样例，消息体是单条追踪，当前不再发布。
		"iot.device.message.traced.v1": messageSample(messageTrace(sysTopic, node), checkMessageTrace),
		"iot.device.message.traced.v2": messageSample(
			&eventv1.MessageTraceBatch{Traces: []*eventv1.MessageTrace{messageTrace(sysTopic, node)}},
			func(batch *eventv1.MessageTraceBatch) error {
				if len(batch.GetTraces()) != 1 {
					return errors.New("样例应恰好含一条追踪")
				}
				return checkMessageTrace(batch.GetTraces()[0])
			}),
		"iot.device.connection.traced.v1": messageSample(&eventv1.ConnectionTrace{
			Id: sampleEventID, Kind: eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_DISCONNECTED,
			TenantId: sampleTenantID, ProductId: sampleUserID, DeviceId: samplePlatformID,
			OccurTime: timestamppb.New(sampleTime), Node: node, Epoch: 1, RemoteAddr: "192.0.2.10:52044",
			Protocol: eventv1.Protocol_PROTOCOL_MQTT, MqttVersion: "5", ReasonCode: 0x8D,
			Reason: "keepalive_timeout", Count: 1, AuthMethod: "secret", Keepalive: durationpb.New(60 * time.Second),
		}, func(m *eventv1.ConnectionTrace) error {
			if m.GetKind() == eventv1.ConnectionTraceKind_CONNECTION_TRACE_KIND_UNSPECIFIED {
				return errors.New("kind 必须有效")
			}
			return requireNonEmpty("id、tenant_id 与 device_id", m.GetId(), m.GetTenantId(), m.GetDeviceId())
		}),
		"iot.scheduler.timer.fired.v1": messageSample(&eventv1.TimerFired{
			FireId: sampleEventID, TenantId: sampleTenantID, Owner: "processor", Kind: "debounce",
			Key: samplePlatformID, Version: 1, FireTime: timestamppb.New(sampleTime.Add(30 * time.Second)),
			ScheduleTime: timestamppb.New(sampleTime),
		}, func(m *eventv1.TimerFired) error {
			return requireNonEmpty("fire_id、tenant_id、owner、kind 与 key",
				m.GetFireId(), m.GetTenantId(), m.GetOwner(), m.GetKind(), m.GetKey())
		}),
		"iot.connector.downlink.requested.v1": messageSample(&eventv1.DownlinkMessage{
			Mid: commandMid, Kind: eventv1.DownlinkKind_DOWNLINK_KIND_SERVICE_INVOKE,
			TenantId: sampleTenantID, DeviceId: samplePlatformID, ProductKey: productKey, DeviceName: deviceName,
			Topic:   sysTopic + "/thing/service/reboot",
			Payload: []byte(`{"id":"` + commandMid + `","version":"1.0","params":{"delay":5}}`),
			Qos:     1, ExpireTime: timestamppb.New(sampleTime.Add(30 * time.Second)),
		}, func(m *eventv1.DownlinkMessage) error {
			if m.GetKind() == eventv1.DownlinkKind_DOWNLINK_KIND_UNSPECIFIED {
				return errors.New("kind 必须有效")
			}
			return requireNonEmpty("mid、tenant_id 与 topic", m.GetMid(), m.GetTenantId(), m.GetTopic())
		}),
		"iot.connector.downlink.acknowledged.v1": messageSample(&eventv1.DeliveryAck{
			Mid: commandMid, Result: eventv1.DeliveryResult_DELIVERY_RESULT_WRITTEN, Node: node, RecipientCount: 1,
		}, func(m *eventv1.DeliveryAck) error {
			if m.GetResult() == eventv1.DeliveryResult_DELIVERY_RESULT_UNSPECIFIED {
				return errors.New("result 必须有效")
			}
			return requireNonEmpty("mid 与 node", m.GetMid(), m.GetNode())
		}),
		"iot.connector.node.control_requested.v1": messageSample(&eventv1.NodeControl{
			Id: sampleEventID, Action: eventv1.NodeControlAction_NODE_CONTROL_ACTION_KICK_SESSION,
			ClientId: productKey + "." + deviceName, Epoch: 2, TenantId: sampleTenantID, DeviceId: samplePlatformID,
			Reason: "session_taken_over", FromNode: "mqtt-1",
		}, func(m *eventv1.NodeControl) error {
			if m.GetAction() == eventv1.NodeControlAction_NODE_CONTROL_ACTION_UNSPECIFIED {
				return errors.New("action 必须有效")
			}
			return requireNonEmpty("id 与 from_node", m.GetId(), m.GetFromNode())
		}),
		"iot.connector.node.control_completed.v1": messageSample(&eventv1.NodeControlResult{
			Id: sampleEventID, Outcome: eventv1.NodeControlOutcome_NODE_CONTROL_OUTCOME_DONE, Node: node, Affected: 1,
		}, func(m *eventv1.NodeControlResult) error {
			if m.GetOutcome() == eventv1.NodeControlOutcome_NODE_CONTROL_OUTCOME_UNSPECIFIED {
				return errors.New("outcome 必须有效")
			}
			return requireNonEmpty("id 与 node", m.GetId(), m.GetNode())
		}),
		"iot.device.import.task_updated.v1":     taskUpdateSample("device", "import", "deviceImportTasks"),
		"iot.device.export.task_updated.v1":     taskUpdateSample("device", "export", "deviceExportTasks"),
		"iot.data.dlq_replay.task_updated.v1":   taskUpdateSample("data", "dlq_replay", "dlqReplayTasks"),
		"iot.data.dlq_replay.step_scheduled.v1": taskStepSample("dlq_replay"),
	}
}

// eventSamples 按 ce-type 登记全部事件样例。新增事件类型时在此登记并以 -update-event-samples 生成样例文件。
func eventSamples() map[string]eventSample {
	samples := map[string]eventSample{
		"iot.audit.record.created.v1": auditSample(),
		"iot.iam.tenant.created.v1": domainSample("iam.tenant.created", "tenant", 1,
			&iamv1.TenantCreatedPayload{Code: "acme", Plan: "standard", StorageTier: iamv1.StorageTier_STORAGE_TIER_D90}),
		"iot.iam.tenant.updated.v1": domainSample("iam.tenant.updated", "tenant", 2,
			&iamv1.TenantUpdatedPayload{Plan: "enterprise", ChangedFields: []string{"plan"}}),
		"iot.iam.tenant.disabled.v1": domainSample("iam.tenant.disabled", "tenant", 3,
			&iamv1.TenantStateChangedPayload{Disabled: true, ChangeTime: timestamppb.New(sampleTime)}),
		"iot.iam.tenant.enabled.v1": domainSample("iam.tenant.enabled", "tenant", 4,
			&iamv1.TenantStateChangedPayload{ChangeTime: timestamppb.New(sampleTime)}),
		"iot.iam.permission.changed.v1": domainSample("iam.permission.changed", "tenant_authz", 0,
			&iamv1.PermissionChangedPayload{
				PermVersion: 7, OrgTreeVersion: 3, RoleCodes: []string{"operator"},
				Reason: iamv1.PermissionChangedPayload_REASON_ROLE_PERMISSIONS_CHANGED,
			}),
		"iot.iam.token.revoked.v1": domainSample("iam.token.revoked", "user", 0,
			&iamv1.TokenRevokedPayload{
				UserId: sampleUserID, SessionIds: []string{sampleEventID},
				Reason: iamv1.TokenRevokedPayload_REASON_FORCE_LOGOUT,
			}),
		"iot.iam.user.created.v1": domainSample("iam.user.created", "user", 1,
			&iamv1.UserCreatedPayload{UserId: sampleUserID, Username: "zhangsan"}),
		"iot.iam.user.deleted.v1": domainSample("iam.user.deleted", "user", 5,
			&iamv1.UserDeletedPayload{UserId: sampleUserID, Username: "zhangsan"}),
		"iot.iam.department.deleted.v1": domainSample("iam.department.deleted", "department", 2,
			&iamv1.DepartmentDeletedPayload{DepartmentId: sampleEventID}),
		"iot.iam.app.changed.v1": domainSample("iam.app.changed", "app", 0,
			&iamv1.AppChangedPayload{
				AppId: sampleEventID, AccessKeyIds: []string{"ak1-0190f3c27a4b7c3d8e5f0123456789ab-abcdefghijklmnopqrstuvwxyz"},
				Change: iamv1.AppChangedPayload_CHANGE_DISABLED,
			}),
		"iot.product.product.changed.v1": domainSample("product.product.changed", "product", 3,
			&productv1.ProductChangedPayload{
				ProductKey: "a1B2c3D4e5F", Revision: 3, ThingModelVersion: 1,
				Change: productv1.ProductChangedPayload_CHANGE_THING_MODEL_PUBLISHED,
			}),
		"iot.product.product.deleted.v1": domainSample("product.product.deleted", "product", 4,
			&productv1.ProductDeletedPayload{ProductKey: "a1B2c3D4e5F", DeleteTime: timestamppb.New(sampleTime)}),
		"iot.product.tsl.published.v1": domainSample("product.tsl.published", "product_tsl", 1,
			&productv1.TslPublishedPayload{
				ProductKey: "a1B2c3D4e5F", Version: 1, PublishTime: timestamppb.New(sampleTime),
				ContentSha256: "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08",
				StorageSchema: &productv1.StorageSchema{
					Version: 1, RowBytes: 86,
					ExtProperties: []*productv1.ExtProperty{
						{Identifier: "history", Encoding: productv1.ExtProperty_ENCODING_JSON},
					},
					Columns: []*productv1.StorageColumn{
						{ColumnName: "c_label", Type: productv1.StorageColumn_COLUMN_TYPE_VARCHAR, LengthBytes: 64, FirstVersion: 1},
						{ColumnName: "c_pump__speed", Type: productv1.StorageColumn_COLUMN_TYPE_INT, FirstVersion: 1},
						{ColumnName: "c_temperature", Type: productv1.StorageColumn_COLUMN_TYPE_DOUBLE, FirstVersion: 1},
					},
				},
			}),
		"iot.pki.tenant_ca.changed.v1": serviceSample("pki.tenant_ca.changed", "tenant_ca", sampleTenantCAID, 3,
			&pkiv1.TenantCaChangedPayload{
				TenantCaId: sampleTenantCAID, Revision: 3, Change: pkiv1.TenantCaChangedPayload_CHANGE_PRODUCTS_CHANGED,
			}),
		"iot.pki.certificate.revoked.v1": domainSample("pki.certificate.revoked", "certificate", 2,
			&pkiv1.CertificateRevokedPayload{
				CertificateId: sampleTenantID, DeviceId: sampleUserID, IssuerId: samplePlatformID,
				FingerprintSha256: strings.Repeat("a1", 32), RevokeTime: timestamppb.New(sampleTime),
			}),
		"iot.device.device.changed.v1": domainSample("device.device.changed", "device", 2,
			&devicev1.DeviceChangedPayload{
				DeviceId: samplePlatformID, ProductId: sampleUserID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
				Revision: 2, Change: devicev1.DeviceChangedPayload_CHANGE_SECRET_RESET, CredentialRevision: 2,
			}),
		"iot.device.device.access_revoked.v1": domainSample("device.device.access_revoked", "device", 2,
			&devicev1.DeviceAccessRevokedPayload{
				DeviceId: samplePlatformID, ProductId: sampleUserID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
				Reason: devicev1.DeviceAccessRevokedPayload_REASON_CREDENTIAL_RESET, Revision: 2, CredentialRevision: 2,
			}),
		"iot.device.device.deleted.v1": domainSample("device.device.deleted", "device", 3,
			&devicev1.DeviceDeletedPayload{
				DeviceId: samplePlatformID, ProductId: sampleUserID, ProductKey: "a1B2c3D4e5F", DeviceName: "sensor-001",
				DeleteTime: timestamppb.New(sampleTime), Cause: devicev1.DeviceDeletedPayload_CAUSE_USER,
			}),
		"iot.device.import.step_scheduled.v1": taskStepSample("import"),
		"iot.device.export.step_scheduled.v1": taskStepSample("export"),
		"iot.ota.verify.step_scheduled.v1":    taskStepSample("verify"),
		"iot.data.security.sampled.v1": serviceSample("data.security.sampled", "security", sampleTenantID, 0,
			&eventv1.SecuritySample{
				Kind: eventv1.SecuritySample_KIND_QUOTA_NEAR_LIMIT, Scope: eventv1.SecuritySample_SCOPE_QUOTA_PRODUCTS,
				SubjectId: sampleTenantID, WindowStart: timestamppb.New(sampleTime.Add(-5 * time.Minute)),
				WindowEnd: timestamppb.New(sampleTime), Complete: true, Value: new(int64(90)), Limit: new(int64(100)),
			}),
		"iot.device.status.changed.v1": deviceEventSample(eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS,
			func(ev *eventv1.DeviceEvent) {
				ev.Payload = &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
					State: eventv1.ConnectivityState_CONNECTIVITY_STATE_ONLINE, Epoch: 1, Node: "mqtt-0",
					Reason: "connect", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
				}}
			}),
	}
	maps.Copy(samples, dataPlaneSamples())
	maps.Copy(samples, p3EventSamples())
	maps.Copy(samples, p4DataPlaneSamples())
	maps.Copy(samples, jobEventSamples())
	maps.Copy(samples, purgeEventSamples())
	maps.Copy(samples, p4IAMEventSamples())
	return samples
}

// TestEventSamples 逐个解码 testdata/events 下的历史样例（TEST-37、MQ-68）：
// 每个样例都必须有登记的解码方式，每个登记的 ce-type 都必须有样例。
func TestEventSamples(t *testing.T) {
	samples := eventSamples()
	if *updateSamples {
		writeMissingSamples(t, samples)
	}
	entries, err := os.ReadDir(sampleDir)
	if err != nil {
		t.Fatalf("读取样例目录: %v", err)
	}
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		ceType, ok := strings.CutSuffix(e.Name(), ".binpb")
		if e.IsDir() || !ok {
			t.Errorf("样例目录中有无法识别的文件 %s", e.Name())
			continue
		}
		seen[ceType] = true
		s, ok := samples[ceType]
		if !ok {
			t.Errorf("样例 %s 没有登记解码方式", e.Name())
			continue
		}
		data, err := os.ReadFile(filepath.Join(sampleDir, e.Name()))
		if err != nil {
			t.Fatalf("读取样例 %s: %v", e.Name(), err)
		}
		if err := s.decode(data); err != nil {
			t.Errorf("样例 %s 无法解码: %v", e.Name(), err)
		}
	}
	missing := make([]string, 0)
	for ceType := range samples {
		if !seen[ceType] {
			missing = append(missing, ceType)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("以下 ce-type 缺少样例（执行 go test -run TestEventSamples -update-event-samples 生成）：%v", missing)
	}
}

// writeMissingSamples 为尚无样例文件的 ce-type 生成样例；已有文件一律不覆盖。
func writeMissingSamples(t *testing.T, samples map[string]eventSample) {
	t.Helper()
	if err := os.MkdirAll(sampleDir, 0o750); err != nil {
		t.Fatalf("创建样例目录: %v", err)
	}
	for ceType, s := range samples {
		path := filepath.Join(sampleDir, ceType+".binpb")
		if _, err := os.Stat(path); err == nil {
			continue
		}
		msg, err := s.build()
		if err != nil {
			t.Fatalf("构造样例 %s: %v", ceType, err)
		}
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
		if err != nil {
			t.Fatalf("编码样例 %s: %v", ceType, err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("写入样例 %s: %v", ceType, err)
		}
	}
}
