package service

import (
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pkiv1 "github.com/linxin2429/Starling/api/gen/go/iot/pki/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/mq"
)

// ce-type 与 messaging-nats.md 第 6 节对应。只有登记过的类型参与解码。
var dlqEnvelopeTypes = map[string]proto.Message{
	mq.CETypeUplinkReceived:                 &eventv1.UplinkEnvelope{},
	mq.CETypePropertyReported:               &eventv1.DeviceEvent{},
	mq.CETypeEventReported:                  &eventv1.DeviceEvent{},
	mq.CETypeStatusChanged:                  &eventv1.DeviceEvent{},
	mq.CETypeServiceReplied:                 &eventv1.DeviceEvent{},
	mq.CETypeRawReported:                    &eventv1.DeviceEvent{},
	mq.CETypeCommandDelivered:               &eventv1.DeviceEvent{},
	mq.CETypeCommandStateChanged:            &eventv1.DeviceEvent{},
	mq.CETypeMessageTraced:                  &eventv1.MessageTraceBatch{},
	mq.CETypeConnectionTraced:               &eventv1.ConnectionTrace{},
	mq.CETypeTimerFired:                     &eventv1.TimerFired{},
	mq.CETypeDownlinkRequested:              &eventv1.DownlinkMessage{},
	mq.CETypeDownlinkAcknowledged:           &eventv1.DeliveryAck{},
	mq.CETypeNodeControlRequested:           &eventv1.NodeControl{},
	mq.CETypeNodeControlCompleted:           &eventv1.NodeControlResult{},
	audit.CEType:                            &eventv1.AuditRecord{},
	"iot.device.import.step_scheduled.v1":   &eventv1.TaskStep{},
	"iot.device.export.step_scheduled.v1":   &eventv1.TaskStep{},
	"iot.data.dlq_replay.step_scheduled.v1": &eventv1.TaskStep{},
	"iot.device.import.task_updated.v1":     &eventv1.TaskUpdate{},
	"iot.device.export.task_updated.v1":     &eventv1.TaskUpdate{},
	"iot.data.dlq_replay.task_updated.v1":   &eventv1.TaskUpdate{},
}

var dlqDomainTypes = map[string]proto.Message{
	"iot.product.tsl.published.v1":        &productv1.TslPublishedPayload{},
	"iot.product.product.changed.v1":      &productv1.ProductChangedPayload{},
	"iot.product.product.deleted.v1":      &productv1.ProductDeletedPayload{},
	"iot.device.device.changed.v1":        &devicev1.DeviceChangedPayload{},
	"iot.device.device.access_revoked.v1": &devicev1.DeviceAccessRevokedPayload{},
	"iot.device.device.deleted.v1":        &devicev1.DeviceDeletedPayload{},
	"iot.pki.certificate.revoked.v1":      &pkiv1.CertificateRevokedPayload{},
	"iot.iam.tenant.created.v1":           &iamv1.TenantCreatedPayload{},
	"iot.iam.tenant.updated.v1":           &iamv1.TenantUpdatedPayload{},
	"iot.iam.tenant.disabled.v1":          &iamv1.TenantStateChangedPayload{},
	"iot.iam.tenant.enabled.v1":           &iamv1.TenantStateChangedPayload{},
	"iot.iam.permission.changed.v1":       &iamv1.PermissionChangedPayload{},
	"iot.iam.token.revoked.v1":            &iamv1.TokenRevokedPayload{},
	"iot.iam.user.created.v1":             &iamv1.UserCreatedPayload{},
	"iot.iam.user.deleted.v1":             &iamv1.UserDeletedPayload{},
	"iot.iam.department.deleted.v1":       &iamv1.DepartmentDeletedPayload{},
	"iot.iam.app.changed.v1":              &iamv1.AppChangedPayload{},
}

func dlqPayload(typ string, body []byte) string {
	var value *structpb.Struct
	switch {
	case dlqEnvelopeTypes[typ] != nil:
		message := proto.Clone(dlqEnvelopeTypes[typ])
		if err := proto.Unmarshal(body, message); err != nil {
			return ""
		}
		var err error
		value, err = audit.Redact(message)
		if err != nil {
			return ""
		}
	case dlqDomainTypes[typ] != nil:
		value = dlqDomainPayload(body, proto.Clone(dlqDomainTypes[typ]))
		if value == nil {
			return ""
		}
	default:
		return ""
	}
	data, err := protojson.Marshal(value)
	if err != nil {
		return ""
	}
	return string(data)
}

// Any 内部是独立的 protobuf。把载荷拆出后按字段注解脱敏，避免只处理外层信封。
func dlqDomainPayload(body []byte, inner proto.Message) *structpb.Struct {
	envelope := &eventv1.DomainEvent{}
	if err := proto.Unmarshal(body, envelope); err != nil {
		return nil
	}
	payload := envelope.GetPayload()
	envelope.Payload = nil
	value, err := audit.Redact(envelope)
	if err != nil {
		return nil
	}
	if payload != nil {
		if err := payload.UnmarshalTo(inner); err != nil {
			return nil
		}
		data, err := audit.Redact(inner)
		if err != nil {
			return nil
		}
		if data.Fields == nil {
			data.Fields = make(map[string]*structpb.Value)
		}
		data.Fields["@type"] = structpb.NewStringValue(payload.GetTypeUrl())
		if value.Fields == nil {
			value.Fields = make(map[string]*structpb.Value)
		}
		value.Fields["payload"] = structpb.NewStructValue(data)
	}
	return value
}
