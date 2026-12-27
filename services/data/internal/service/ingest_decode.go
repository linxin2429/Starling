package service

import (
	"encoding/json/jsontext"
	"errors"
	"math"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 写入组及领域事件订阅的 durable。
const (
	WriterTD      = "data-writer-tdengine"
	WriterTrace   = "data-writer-trace"
	WriterCommand = "data-writer-cmdlog"
	WriterLatest  = "data-writer-latest"
	DomainTSL     = "data-dom-tsl"
	DomainTenant  = "data-dom-tenant"
)

// Decoder 在传输边界检查信封、主体、事件类型和设备分区。
type Decoder struct {
	Partitions int
	Validator  protovalidate.Validator
}

var errEnvelope = errors.New("消息信封、主体或分区不一致")

// envelope 核对单条记录的消息：主体的租户与 ce-tenant 一致，mid 与 ce-id 一致。
func envelope(d *mq.Message, mid, tenant, product, device string) (ingest.Message, error) {
	if d.ID() != mid {
		return ingest.Message{}, errEnvelope
	}
	return subject(d, mid, tenant, product, device)
}

// subject 解析记录的主体标识，并核对租户与 ce-tenant 一致。
func subject(d *mq.Message, mid, tenant, product, device string) (ingest.Message, error) {
	var m ingest.Message
	for _, dst := range []struct {
		text string
		into *uuid.UUID
	}{
		{mid, &m.Mid}, {tenant, &m.TenantID}, {product, &m.ProductID}, {device, &m.DeviceID},
	} {
		id, err := uuid.Parse(dst.text)
		if err != nil || id == uuid.Nil || len(dst.text) != 36 {
			return ingest.Message{}, errEnvelope
		}
		*dst.into = id
	}
	if d.Tenant() != m.TenantID {
		return ingest.Message{}, errEnvelope
	}
	return m, nil
}

func eventType(t eventv1.DeviceEventType) (token, name string) {
	switch t {
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY:
		return mq.EventTypeProp, mq.CETypePropertyReported
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT:
		return mq.EventTypeEvent, mq.CETypeEventReported
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS:
		return mq.EventTypeStatus, mq.CETypeStatusChanged
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND:
		return mq.EventTypeCmd, mq.CETypeCommandStateChanged
	default:
		return "", ""
	}
}

// Append 把一次投递含有的记录追加到 dst，至少一条。报文追踪按组投递，其余消息恰好一条记录。
func (c Decoder) Append(dst []ingest.Message, d *mq.Message, durable string) []ingest.Message {
	if durable == WriterTrace && d.Type() == mq.CETypeMessageTraced {
		return c.messageTraces(dst, d)
	}
	m, err := c.Decode(d, durable)
	m.Invalid = err
	return append(dst, m)
}

// Decode 解析只含一条记录的消息，不向错误中拼入敏感原文。
func (c Decoder) Decode(d *mq.Message, durable string) (ingest.Message, error) {
	if durable == WriterTrace {
		return c.connectionTrace(d)
	}
	e := new(eventv1.DeviceEvent)
	if d.Unmarshal(e) != nil || c.Validator.Validate(e) != nil {
		return ingest.Message{}, ingest.ErrInvalid
	}
	m, err := envelope(d, e.GetMid(), e.GetTenantId(), e.GetProductId(), e.GetDeviceId())
	if err != nil {
		return ingest.Message{}, err
	}
	token, ceType := eventType(e.GetType())
	expected := mq.EventSubject(mq.Partition(m.DeviceID, c.Partitions), token, m.TenantID, m.ProductID)
	if token == "" || ceType != d.Type() || d.Subject != expected ||
		(token == mq.EventTypeCmd) != (durable == WriterCommand) ||
		durable == WriterLatest && token != mq.EventTypeProp {
		return ingest.Message{}, errEnvelope
	}
	if e.GetReceiveTime().CheckValid() != nil || e.GetEventTime().CheckValid() != nil {
		return ingest.Message{}, ingest.ErrInvalid
	}
	m.Received, m.At, m.Simulated = e.GetReceiveTime().AsTime(), e.GetEventTime().AsTime(), e.GetSimulated()
	if m.Simulated {
		return m, nil
	}
	if err := payload(&m, e, token); err != nil {
		return ingest.Message{}, err
	}
	return m, nil
}

func payload(m *ingest.Message, e *eventv1.DeviceEvent, token string) error {
	switch token {
	case mq.EventTypeProp:
		report := e.GetProperty()
		if len(report.GetPoints()) == 0 {
			return ingest.ErrInvalid
		}
		m.Version = report.GetThingModelVersion()
		m.Points = make([]ingest.Point, 0, len(report.GetPoints()))
		for _, p := range report.GetPoints() {
			value, err := point(p)
			if err != nil {
				return err
			}
			m.Points = append(m.Points, value)
		}
	case mq.EventTypeEvent:
		ev := e.GetEvent()
		if ev.GetEventId() == "" || !jsontext.Value(ev.GetParamsJson()).IsValid() {
			return ingest.ErrInvalid
		}
		m.Stable = schema.Events
		m.Values = map[string]any{
			"event_id": ev.GetEventId(), "event_type": ev.GetLevel(), "params": ev.GetParamsJson(),
			"receive_time": m.Received, "backfill": e.GetBackfill(), "time_corrected": e.GetEventTimeCorrected(),
		}
	case mq.EventTypeStatus:
		s := e.GetConnectivity()
		state := enum(s.GetState().String(), "CONNECTIVITY_STATE_")
		if s.GetEpoch() < 1 || (state != "online" && state != "offline") {
			return ingest.ErrInvalid
		}
		m.Stable = schema.Status
		m.Values = map[string]any{
			"state": state, "epoch": s.GetEpoch(), "node": s.GetNode(), "reason": s.GetReason(),
			"remote_addr": s.GetRemoteAddr(), "protocol": enum(s.GetProtocol().String(), "PROTOCOL_"),
		}
	case mq.EventTypeCmd:
		return command(m, e.GetCommand())
	}
	return nil
}

func propertyID(id string) bool {
	return id != "" && len(id) <= 64 && !strings.Contains(id, "@")
}

func point(p *eventv1.PropertyPoint) (ingest.Point, error) {
	if p.GetSampleTime().CheckValid() != nil || !propertyID(p.GetPropertyId()) {
		return ingest.Point{}, ingest.ErrInvalid
	}
	result := ingest.Point{ID: p.GetPropertyId(), Time: p.GetSampleTime().AsTime()}
	switch value := p.GetValue().GetValue().(type) {
	case *eventv1.PropertyValue_IntValue:
		result.Value = value.IntValue
	case *eventv1.PropertyValue_DoubleValue:
		if math.IsNaN(value.DoubleValue) || math.IsInf(value.DoubleValue, 0) {
			return ingest.Point{}, ingest.ErrInvalid
		}
		result.Value = value.DoubleValue
	case *eventv1.PropertyValue_StringValue:
		result.Value = value.StringValue
	case *eventv1.PropertyValue_BoolValue:
		result.Value = value.BoolValue
	case *eventv1.PropertyValue_JsonValue:
		raw := jsontext.Value(value.JsonValue)
		if !raw.IsValid() || raw.Kind() != '[' && raw.Kind() != '{' {
			return ingest.Point{}, ingest.ErrInvalid
		}
		result.Value = ingest.JSON(value.JsonValue)
	default:
		return ingest.Point{}, ingest.ErrInvalid
	}
	return result, nil
}

func enum(value, prefix string) string { return strings.ToLower(strings.TrimPrefix(value, prefix)) }

func nullableTime(t *timestamppb.Timestamp) any {
	if t == nil {
		return nil
	}
	return t.AsTime().Truncate(time.Millisecond)
}

func command(m *ingest.Message, c *eventv1.CommandRecord) error {
	mid, err := uuid.Parse(c.GetCommandMid())
	if err != nil || mid == uuid.Nil || c.GetCreateTime().CheckValid() != nil {
		return ingest.ErrInvalid
	}
	m.Mid, m.Stable, m.Revision = mid, schema.Commands, c.GetRevision()
	m.Values = map[string]any{
		"revision": m.Revision, "type": enum(c.GetType().String(), "COMMAND_TYPE_"),
		"mode": enum(c.GetMode().String(), "COMMAND_MODE_"), "state": enum(c.GetState().String(), "COMMAND_STATE_"),
		"method": c.GetMethod(), "topic": c.GetTopic(), "qos": c.GetQos(), "device_message_id": c.GetDeviceMessageId(),
		"params": c.GetParamsJson(), "output": c.GetOutputJson(), "reply_code": c.GetReplyCode(),
		"reply_message": c.GetReplyMessage(), "error_reason": c.GetErrorReason(), "created_by": c.GetCreatedBy(),
		"attempts": c.GetAttempts(), "sent_time": nullableTime(c.GetSentTime()),
		"delivered_time": nullableTime(c.GetDeliveredTime()),
		"finish_time":    nullableTime(c.GetFinishTime()), "expire_time": nullableTime(c.GetExpireTime()),
		"update_time": m.At,
	}
	m.At = c.GetCreateTime().AsTime()
	return nil
}
