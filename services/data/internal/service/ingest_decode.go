package service

import (
	"crypto/sha256"
	"encoding/json/jsontext"
	"errors"
	"math"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 写入组及领域事件订阅的 durable。
const (
	WriterTD       = "data-writer-tdengine"
	WriterTrace    = "data-writer-trace"
	WriterCommand  = "data-writer-cmdlog"
	WriterLatest   = "data-writer-latest"
	WriterRuleExec = "data-rule-exec"
	WriterReceipt  = "data-ingest-receipt"
	DomainTSL      = "data-dom-tsl"
	DomainTenant   = "data-dom-tenant"
)

// Decoder 在传输边界检查信封、主体、事件类型和设备分区。
type Decoder struct {
	Partitions  int
	Validator   protovalidate.Validator
	SourceEpoch uuid.UUID
	UplinkBase  []int64
	// Record 是遥测日志中一条记录的原始来源，属性载荷必须与它一致。为空时按 UPLINK 来源核对。
	Record *ingest.Source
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
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY:
		return mq.EventTypeReply, mq.CETypeServiceReplied
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY:
		return mq.EventTypeDelivery, mq.CETypeCommandDelivered
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_RAW:
		return mq.EventTypeRaw, mq.CETypeRawReported
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND:
		return mq.EventTypeCmd, mq.CETypeCommandStateChanged
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_LOG:
		return mq.EventTypeLog, mq.CETypeLogReported
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_JOB_EXECUTION:
		return mq.EventTypeJob, mq.CETypeJobExecutionRecorded
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_OTA_MODULE:
		return mq.EventTypeOTA, mq.CETypeOTAModuleRecorded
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
	if errors.Is(err, mq.ErrSkip) {
		m.Unproven, m.NoWrite = true, true
	} else {
		m.Invalid = err
	}
	return append(dst, m)
}

// 已知类型但信封不匹配仍走永久错误。未知类型由 MQ-51 跳过，不承认其为已完成的 EVENTS。
func recognized(kind, durable string) bool {
	if kind == "" || durable == WriterTrace {
		return true
	}
	switch kind {
	case mq.CETypePropertyReported, mq.CETypeEventReported, mq.CETypeStatusChanged,
		mq.CETypeServiceReplied, mq.CETypeCommandDelivered, mq.CETypeRawReported,
		mq.CETypeCommandStateChanged, mq.CETypeRuleExecutionRecorded, mq.CETypeRequestReceived,
		mq.CETypeLogReported, mq.CETypeJobExecutionRecorded, mq.CETypeOTAModuleRecorded:
		return true
	default:
		return false
	}
}

// Decode 解析只含一条记录的消息，不向错误中拼入敏感原文。
func (c Decoder) Decode(d *mq.Message, durable string) (ingest.Message, error) {
	if c.SourceEpoch != uuid.Nil && !recognized(d.Type(), durable) {
		return ingest.Message{}, mq.ErrSkip
	}
	switch durable {
	case WriterTrace:
		return c.connectionTrace(d)
	case WriterRuleExec:
		return c.ruleExecution(d)
	}
	e := new(eventv1.DeviceEvent)
	if d.Unmarshal(e) != nil || c.Validator.Validate(e) != nil {
		return ingest.Message{}, ingest.ErrInvalid
	}
	return c.decodeDevice(d, e, durable)
}

func (c Decoder) decodeDevice(d *mq.Message, e *eventv1.DeviceEvent, durable string) (ingest.Message, error) {
	m, err := envelope(d, e.GetMid(), e.GetTenantId(), e.GetProductId(), e.GetDeviceId())
	if err != nil {
		return ingest.Message{}, err
	}
	token, ceType := eventType(e.GetType())
	if e.GetType() == eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REQUEST {
		token, ceType = requestToken(e.GetRequest()), mq.CETypeRequestReceived
	}
	expected := mq.EventSubject(mq.Partition(m.DeviceID, c.Partitions), token, m.TenantID, m.ProductID)
	if token == "" || ceType != d.Type() || d.Subject != expected || !c.accepts(token, durable) {
		return m, errEnvelope
	}
	if e.GetReceiveTime().CheckValid() != nil || e.GetEventTime().CheckValid() != nil {
		return m, ingest.ErrInvalid
	}
	m.Received, m.At = e.GetReceiveTime().AsTime(), e.GetEventTime().AsTime()
	m.Simulated, m.Backfill = e.GetSimulated(), e.GetBackfill()
	if c.SourceEpoch != uuid.Nil {
		if !trustedDevice(d, e, &m, token, durable) {
			return m, errEnvelope
		}
	} else if m.Simulated {
		return m, nil
	}
	err = c.decodePayload(&m, e, token, durable)
	return m, err
}

func (c Decoder) decodePayload(m *ingest.Message, e *eventv1.DeviceEvent, token, durable string) error {
	if err := payload(m, e, token); err != nil {
		return err
	}
	if token == mq.EventTypeProp && c.SourceEpoch != uuid.Nil {
		return c.qualification(m, e.GetProperty())
	}
	if durable == WriterTD && token == mq.EventTypeCmd {
		m.NoWrite = true
	}
	return nil
}

func canonicalV7(id uuid.UUID, text string) bool {
	return id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == text
}

func trustedDevice(d *mq.Message, e *eventv1.DeviceEvent, m *ingest.Message, token, durable string) bool {
	if !canonicalV7(m.DeviceID, e.GetDeviceId()) || !canonicalV7(m.TenantID, e.GetTenantId()) ||
		!canonicalV7(m.ProductID, e.GetProductId()) || !canonicalV7(m.Mid, d.ID()) {
		return false
	}
	src := "processor"
	switch token {
	case mq.EventTypeCmd, mq.EventTypeJob:
		src = "command"
	case mq.EventTypeOTA:
		src = "ota"
	}
	if !trustedEnvelope(d, src, m.At) {
		return false
	}
	if durable == WriterTD || durable == WriterLatest {
		m.WireDigest = sha256.Sum256(d.Data)
	}
	return true
}

func (c Decoder) accepts(token, durable string) bool {
	switch durable {
	case WriterCommand:
		return token == mq.EventTypeCmd
	case WriterLatest:
		return token == mq.EventTypeProp
	case WriterTD:
		return c.SourceEpoch != uuid.Nil || token == mq.EventTypeProp || token == mq.EventTypeStatus ||
			token == mq.EventTypeEvent
	default:
		return false
	}
}

func (c Decoder) qualification(m *ingest.Message, p *eventv1.PropertyReport) error {
	part := p.GetSourcePartition()
	if c.Record != nil {
		return c.recordSource(m, p)
	}
	if p.GetSourceEpoch() != "" && p.GetSourceEpoch() != c.SourceEpoch.String() ||
		part > math.MaxInt32 || int(part) >= c.Partitions || p.GetSourceSeq() < 0 {
		return ingest.ErrInvalid
	}
	if p.GetSourceEpoch() == "" || p.SourcePartition == nil || p.GetSourceSeq() == 0 || m.Version <= 0 {
		m.Unproven = true
		for i := range m.Points {
			m.Points[i].Eligible = nil
		}
		return nil
	}
	if c.UplinkBase != nil {
		if int(part) >= len(c.UplinkBase) || p.GetSourceSeq() <= c.UplinkBase[part] {
			return ingest.ErrInvalid
		}
	}
	m.Source = &ingest.Source{Epoch: c.SourceEpoch, Partition: int32(part), Sequence: p.GetSourceSeq()}
	return validateEligibility(m)
}

// recordSource 核对遥测记录的来源。处理器总会写全来源，缺失或不符都说明内容损坏。
func (c Decoder) recordSource(m *ingest.Message, p *eventv1.PropertyReport) error {
	if p.SourcePartition == nil || int64(p.GetSourcePartition()) != int64(c.Record.Partition) ||
		p.GetSourceEpoch() != c.Record.Epoch.String() || p.GetSourceSeq() != c.Record.Sequence {
		return ingest.ErrInvalid
	}
	m.Source = c.Record
	return validateEligibility(m)
}

func validateEligibility(m *ingest.Message) error {
	for _, pt := range m.Points {
		if pt.Eligible == nil {
			m.Unproven = true
		}
		if m.Simulated && pt.Eligible != nil && *pt.Eligible {
			return ingest.ErrInvalid
		}
	}
	return m.ValidateSource()
}

func payload(m *ingest.Message, e *eventv1.DeviceEvent, token string) error {
	switch token {
	case mq.EventTypeProp:
		return propertyPayload(m, e)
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
		if s.GetEpoch() < 1 || (state != "online" && state != "offline" && state != "sleep") {
			return ingest.ErrInvalid
		}
		m.Stable = schema.Status
		m.Values = map[string]any{
			"state": state, "epoch": s.GetEpoch(), "node": s.GetNode(), "reason": s.GetReason(),
			"remote_addr": s.GetRemoteAddr(), "protocol": enum(s.GetProtocol().String(), "PROTOCOL_"),
		}
	case mq.EventTypeCmd:
		return command(m, e.GetCommand())
	case mq.EventTypeReply, mq.EventTypeDelivery, mq.EventTypeRaw:
		if !completePayload(token, e) {
			return ingest.ErrInvalid
		}
		m.NoWrite = true
	default:
		return operationPayload(m, e, token)
	}
	return nil
}

func propertyPayload(m *ingest.Message, e *eventv1.DeviceEvent) error {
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

	return nil
}

func completePayload(token string, e *eventv1.DeviceEvent) bool {
	return token == mq.EventTypeReply && e.GetReply() != nil ||
		token == mq.EventTypeDelivery && e.GetDelivery() != nil ||
		token == mq.EventTypeRaw && e.GetRaw() != nil
}

func propertyID(id string) bool {
	return id != "" && len(id) <= 64 && !strings.Contains(id, "@")
}

func point(p *eventv1.PropertyPoint) (ingest.Point, error) {
	if p.GetSampleTime().CheckValid() != nil || !propertyID(p.GetPropertyId()) {
		return ingest.Point{}, ingest.ErrInvalid
	}
	result := ingest.Point{ID: p.GetPropertyId(), Time: p.GetSampleTime().AsTime(), Eligible: p.RuleEligible}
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

// command 为指令的每个修订派生固定的行标识，各修订互不覆盖。重投、乱序和迟到的写入只会重写同一修订的相同内容，
// 因此不需要选主，也不需要在写入前查询已存的修订（TD-25）。
func command(m *ingest.Message, c *eventv1.CommandRecord) error {
	mid, err := uuid.Parse(c.GetCommandMid())
	revision := c.GetRevision()
	if err != nil || mid == uuid.Nil || c.GetCreateTime().CheckValid() != nil ||
		revision < 1 || revision > math.MaxUint32 {
		return ingest.ErrInvalid
	}
	m.Mid, m.Stable = idgen.Derive(mid, uint32(revision)), schema.Commands
	m.Values = map[string]any{
		"command_mid": idgen.Compact(mid), "revision": revision,
		"type": enum(c.GetType().String(), "COMMAND_TYPE_"),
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
