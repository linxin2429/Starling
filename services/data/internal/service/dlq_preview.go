package service

import (
	"encoding/json/v2"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

// 只允许 P2 已登记入口沿用旧版缺损正文查看逻辑。P3 类型即使伪装成旧消费者也不能回显正文。
func dlqContent(m *dlq.Message) (string, []byte) {
	if requestSubject(m.Subject) || operationEvent(m.EventType) {
		return preview(m, new(eventv1.DeviceEvent), false), nil
	}
	msg, domain := previewType(m.EventType)
	if msg != nil || m.Private || m.Consumer.Restricted() || extendedWriter(m) {
		return preview(m, msg, domain), nil
	}
	body := dlqPayload(m.EventType, m.Body)
	if body == "" {
		return "", m.Body[:min(len(m.Body), 64<<10)]
	}
	return body, nil
}

func requestSubject(subject string) bool {
	prefix, ok := strings.CutPrefix(subject, "iot.evt.")
	_, rest, _ := strings.Cut(prefix, ".")
	return ok && strings.HasPrefix(rest, "req.")
}

func extendedWriter(m *dlq.Message) bool {
	if m.Consumer != "data.data-writer-tdengine" {
		return false
	}
	switch m.EventType {
	case mq.CETypePropertyReported, mq.CETypeEventReported, mq.CETypeStatusChanged:
		return false
	}
	return true
}

// previewType 单独登记 P3 的类型，避免以后添加业务字段时随完整消息一并暴露。
func previewType(typ string) (proto.Message, bool) {
	switch typ {
	case mq.CETypeIngestConfirmed:
		return new(eventv1.IngestReceiptBatch), false
	case mq.CETypeRuleExecutionRecorded:
		return new(eventv1.RuleExecutionRecorded), false
	case mq.CETypeNotificationRequested:
		return new(eventv1.NotificationRequested), false
	case mq.CETypeSinkRequested:
		return new(eventv1.SinkDelivery), false
	case mq.CETypeSubscriptionPublished:
		return new(eventv1.SubscriptionMessage), false
	case mq.CETypeAlarmUpdated:
		return new(eventv1.AlarmUpdate), false
	case mq.CETypeInboxUpdated:
		return new(eventv1.InboxUpdate), false
	case "iot.rule.publish.step_scheduled.v1", "iot.rule.recompute.step_scheduled.v1",
		"iot.alarm.export.step_scheduled.v1", "iot.data.export.step_scheduled.v1":
		return new(eventv1.TaskStep), false
	case "iot.rule.publish.task_updated.v1", "iot.rule.recompute.task_updated.v1",
		"iot.alarm.export.task_updated.v1", "iot.data.export.task_updated.v1":
		return new(eventv1.TaskUpdate), false
	case "iot.alarm.instance.changed.v1":
		return new(alarmv1.InstanceChanged), true
	case "iot.notify.delivery.changed.v1":
		return new(notifyv1.DeliveryChanged), true
	case "iot.iam.security.sampled.v1", "iot.device.security.sampled.v1", "iot.pki.security.sampled.v1",
		mq.CETypeDataSecuritySampled:
		return new(eventv1.SecuritySample), true
	case "iot.device.device.updated.v1":
		return new(devicev1.DeviceUpdatedPayload), true
	case "iot.device.group.members_changed.v1":
		return new(devicev1.GroupMembersChangedPayload), true
	}
	return nil, false
}

func preview(m *dlq.Message, msg proto.Message, domain bool) string {
	if msg == nil {
		switch dlqEnvelopeTypes[m.EventType].(type) {
		case *eventv1.TimerFired:
			msg = new(eventv1.TimerFired)
		case *eventv1.DeviceEvent:
			msg = new(eventv1.DeviceEvent)
		case *eventv1.UplinkEnvelope:
			msg = new(eventv1.UplinkEnvelope)
		default:
			return ""
		}
	}
	if domain {
		outer := new(eventv1.DomainEvent)
		if proto.Unmarshal(m.Body, outer) != nil || "iot."+outer.GetType()+".v1" != m.EventType ||
			outer.GetPayload() == nil || outer.GetPayload().UnmarshalTo(msg) != nil {
			return ""
		}
	} else if proto.Unmarshal(m.Body, msg) != nil {
		return ""
	}
	out := make(map[string]any)
	fields := msg.ProtoReflect()
	fields.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		addPreview(out, fd, v)
		return true
	})
	data, err := json.Marshal(out)
	if err != nil {
		return ""
	}
	return string(data)
}

// 限定非列表的叶字段及 protobuf 线型。标识只允许标准 UUID，计数只允许非负整数。
// 不递归访问嵌套数据，不展示收件人、业务键、模板变量、脚本、密文、摘要或设备上报值。
func addPreview(out map[string]any, fd protoreflect.FieldDescriptor, v protoreflect.Value) {
	key := string(fd.Name())
	if fd.IsList() {
		if key == "source_sequences" {
			out["sequence_count"] = v.List().Len()
		}
		return
	}
	switch fd.Kind() {
	case protoreflect.StringKind:
		text := v.String()
		switch key {
		case "mid", "device_id", "product_id", "record_id", "rule_id", "execution_id", "notification_id",
			"action_id", "alarm_id", "dispatch_id", "subscription_id", "inbox_id", "fire_id", "task_id", "source_epoch":
		case "name":
			_, text, _ = strings.Cut(text, "/")
			key = "task_id"
		default:
			return
		}
		if id, err := uuid.Parse(text); err == nil && id != uuid.Nil && id.String() == text {
			out[key] = text
		}
	case protoreflect.Int32Kind, protoreflect.Int64Kind:
		switch key {
		case "step", "revision", "version", "cron_revision", "occurrence_seq", "target_revision", "route_revision",
			"action_count", "failed_count", "scope_seq", "progress_percent":
			if v.Int() >= 0 {
				out[key] = v.Int()
			}
		}
	default:
		return
	}
}
