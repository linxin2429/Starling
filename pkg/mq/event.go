package mq

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/otelx"
)

// 消息头名称（MQ-26、MQ-30）。NATS 消息头区分大小写，必须按此写法使用。
const (
	HeaderMsgID       = nats.MsgIdHdr // Nats-Msg-Id
	HeaderSpecVersion = "ce-specversion"
	HeaderID          = "ce-id"
	HeaderType        = "ce-type"
	HeaderSource      = "ce-source"
	HeaderTime        = "ce-time"
	HeaderTenant      = "ce-tenant"
	HeaderContentType = "ce-datacontenttype"
	HeaderTraceparent = "traceparent"
	HeaderTracestate  = "tracestate"

	HeaderReplay       = "Iot-Replay"
	HeaderDLQStream    = "Iot-Dlq-Stream"
	HeaderDLQConsumer  = "Iot-Dlq-Consumer"
	HeaderDLQSubject   = "Iot-Dlq-Subject"
	HeaderDLQSequence  = "Iot-Dlq-Sequence"
	HeaderDLQDelivered = "Iot-Dlq-Delivered"
	HeaderDLQReason    = "Iot-Dlq-Reason"
	HeaderDLQTime      = "Iot-Dlq-Time"
	// HeaderDLQIndex 是记录在遥测帧内的下标。同一帧可以有多条死信，流序号不足以区分。
	HeaderDLQIndex = "Iot-Dlq-Index"
)

// 消息头取值。
const (
	SpecVersion      = "1.0"
	ContentTypeProto = "application/protobuf"
	// TimeLayout 是 ce-time 的格式：RFC 3339，UTC，毫秒精度。
	TimeLayout = "2006-01-02T15:04:05.000Z07:00"
)

// 数据面消息的 ce-type（MQ-29、共享契约第 6.3 节）。
const (
	CETypeUplinkReceived        = "iot.connector.uplink.received.v1"
	CETypePropertyReported      = "iot.device.property.reported.v1"
	CETypeEventReported         = "iot.device.event.reported.v1"
	CETypeStatusChanged         = "iot.device.status.changed.v1"
	CETypeServiceReplied        = "iot.device.service.replied.v1"
	CETypeRawReported           = "iot.device.raw.reported.v1"
	CETypeCommandDelivered      = "iot.device.command.delivered.v1"
	CETypeCommandStateChanged   = "iot.command.command.state_changed.v1"
	CETypeRequestReceived       = "iot.device.request.received.v1"
	CETypeLogReported           = "iot.device.log.reported.v1"
	CETypeJobExecutionRecorded  = "iot.command.job_execution.recorded.v1"
	CETypeOTAModuleRecorded     = "iot.ota.module.recorded.v1"
	CETypeMessageTraced         = "iot.device.message.traced.v2"
	CETypeConnectionTraced      = "iot.device.connection.traced.v1"
	CETypeTimerFired            = "iot.scheduler.timer.fired.v1"
	CETypeIngestConfirmed       = "iot.processor.ingest.confirmed.v1"
	CETypeUplinkFramed          = "iot.connector.uplink.framed.v1"
	CETypeTelemetryFramed       = "iot.device.telemetry.framed.v1"
	CETypeTelemetryDiverted     = "iot.device.telemetry.diverted.v1"
	CETypeRuleExecutionRecorded = "iot.rule.execution.recorded.v1"
	CETypeNotificationRequested = "iot.notify.notification.requested.v1"
	CETypeSinkRequested         = "iot.rule.sink.requested.v1"
	CETypeSubscriptionPublished = "iot.rule.subscription.published.v1"
	CETypeAlarmUpdated          = "iot.alarm.instance.updated.v1"
	CETypeDataSecuritySampled   = "iot.data.security.sampled.v1"
	CETypeInboxUpdated          = "iot.notify.inbox.updated.v1"
	CETypeDownlinkRequested     = "iot.connector.downlink.requested.v1"
	CETypeDownlinkAcknowledged  = "iot.connector.downlink.acknowledged.v1"
	CETypeNodeControlRequested  = "iot.connector.node.control_requested.v1"
	CETypeNodeControlCompleted  = "iot.connector.node.control_completed.v1"
)

// TaskUpdatedType 返回任务状态或进度变化的 ce-type。
func TaskUpdatedType(svc, kind string) string { return "iot." + svc + "." + kind + ".task_updated.v1" }

// ceTypePattern 是 ce-type 命名规则 iot.<domain>.<entity>.<action>.v<N>（MQ-29）。
var ceTypePattern = regexp.MustCompile(`^iot(\.[a-z0-9_]+){3,}\.v[1-9]\d*$`)

// ErrInvalidEvent 表示事件缺少必填字段或字段不合规，发布被拒绝（MQ-26）。
var ErrInvalidEvent = errors.New("mq: 非法的事件")

// Event 是待发布的事件。Payload 与 Data 二选一：Payload 由发布器序列化为 protobuf，
// Data 为已序列化的 protobuf 字节（例如转发、重放场景）。
type Event struct {
	// Subject 为发布目标，必须由本包的构造函数生成（MQ-14）。
	Subject string
	// Type 为 ce-type，如 iot.device.property.reported.v1（MQ-29）。
	Type string
	// ID 为 mid（ce-id），只在源头生成一次（MQ-27）；零值时由发布器生成 UUIDv7。
	ID uuid.UUID
	// Source 覆盖 ce-source；为空时使用发布器的 /iot/<svc>。
	Source string
	// Tenant 为租户 ID（ce-tenant）；零值表示平台级事件，省略该头。
	Tenant uuid.UUID
	// Time 为事件时间（ce-time），不是发布时间；零值时取发布器时钟的当前时间。
	Time time.Time
	// Payload 为消息体。
	Payload proto.Message
	// Data 为已序列化的消息体。
	Data []byte
	// MsgID 覆盖 Nats-Msg-Id（默认等于 ce-id）；仅 DLQ 重放等例外场景使用（MQ-60）。
	MsgID string
	// Header 为附加的自定义头（Iot- 前缀，MQ-30），不得覆盖标准头。
	Header nats.Header
}

// eventDefaults 是构造消息头时使用的发布器默认值。
type eventDefaults struct {
	source string
	now    func() time.Time
	newID  func() uuid.UUID
}

// buildMsg 校验事件（含 subject）并构造带全部标准头的消息；traceparent 从 ctx 中注入。
func buildMsg(ctx context.Context, ev *Event, d eventDefaults) (*nats.Msg, error) {
	if err := ValidateSubject(ev.Subject); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidEvent, err)
	}
	return buildMsgTo(ctx, ev, d, ev.Subject)
}

// buildMsgTo 校验事件的其余字段并构造发往 subject 的消息；subject 由调用方保证合法（如应答 inbox）。
func buildMsgTo(ctx context.Context, ev *Event, d eventDefaults, subject string) (*nats.Msg, error) {
	if !ceTypePattern.MatchString(ev.Type) {
		return nil, fmt.Errorf("%w: ce-type %q 不符合 iot.<domain>.<entity>.<action>.v<N>", ErrInvalidEvent, ev.Type)
	}
	if (ev.Payload == nil) == (ev.Data == nil) {
		return nil, fmt.Errorf("%w: Payload 与 Data 必须且只能设置一个", ErrInvalidEvent)
	}
	source := ev.Source
	if source == "" {
		source = d.source
	}
	if source == "" {
		return nil, fmt.Errorf("%w: ce-source 为空", ErrInvalidEvent)
	}
	data := ev.Data
	if ev.Payload != nil {
		var err error
		if data, err = proto.Marshal(ev.Payload); err != nil {
			return nil, fmt.Errorf("%w: 序列化消息体: %w", ErrInvalidEvent, err)
		}
	}
	if ev.ID == uuid.Nil {
		ev.ID = d.newID()
	}
	if ev.Time.IsZero() {
		ev.Time = d.now()
	}
	h := make(nats.Header, len(ev.Header)+9)
	for k, v := range ev.Header {
		h[k] = append([]string(nil), v...)
	}
	id := ev.ID.String()
	msgID := ev.MsgID
	if msgID == "" {
		msgID = id
	}
	// 标准头共用一次分配。每个切片的容量固定为 1，追加值不能改写相邻的头。
	values := make([]string, 8)
	put := func(key, value string) {
		values[0] = value
		h[key] = values[:1:1]
		values = values[1:]
	}
	put(HeaderMsgID, msgID)
	put(HeaderSpecVersion, SpecVersion)
	put(HeaderID, id)
	put(HeaderType, ev.Type)
	put(HeaderSource, source)
	put(HeaderTime, ev.Time.UTC().Format(TimeLayout))
	delete(h, HeaderTenant)
	if ev.Tenant != uuid.Nil {
		put(HeaderTenant, ev.Tenant.String())
	}
	put(HeaderContentType, ContentTypeProto)
	delete(h, HeaderTraceparent)
	delete(h, HeaderTracestate)
	InjectTrace(ctx, h)
	return &nats.Msg{Subject: subject, Header: h, Data: data}, nil
}

// set 按原样（不做大小写规范化）设置单值头。
func set(h nats.Header, k, v string) { h[k] = []string{v} }

// headerCarrier 让 OTel 传播器直接读写 NATS 消息头（区分大小写，不做规范化）。
type headerCarrier nats.Header

func (c headerCarrier) Get(key string) string {
	if v := c[key]; len(v) > 0 {
		return v[0]
	}
	return ""
}

func (c headerCarrier) Set(key, value string) { c[key] = []string{value} }

func (c headerCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	return keys
}

var _ propagation.TextMapCarrier = headerCarrier{}

// InjectTrace 把 ctx 中的追踪上下文（traceparent / tracestate / baggage）写入消息头。
func InjectTrace(ctx context.Context, h nats.Header) {
	otelx.Propagator().Inject(ctx, headerCarrier(h))
}

// ExtractTrace 从消息头续接追踪上下文。
func ExtractTrace(ctx context.Context, h nats.Header) context.Context {
	return otelx.Propagator().Extract(ctx, headerCarrier(h))
}

// Message 是收到的消息（core 订阅、Request 应答，以及 JetStream 投递的公共部分）。
type Message struct {
	// Subject 为消息 subject。
	Subject string
	// Reply 为应答 subject（Request/Reply 场景）。
	Reply string
	// Header 为消息头。
	Header nats.Header
	// Data 为消息体（protobuf）。
	Data []byte
}

func messageFrom(m *nats.Msg) *Message {
	return &Message{Subject: m.Subject, Reply: m.Reply, Header: m.Header, Data: m.Data}
}

func (m *Message) header(k string) string {
	if v := m.Header[k]; len(v) > 0 {
		return v[0]
	}
	return ""
}

// ID 返回 ce-id（mid），即消费端的幂等键（MQ-33）。
func (m *Message) ID() string { return m.header(HeaderID) }

// Type 返回 ce-type。
func (m *Message) Type() string { return m.header(HeaderType) }

// Source 返回 ce-source。
func (m *Message) Source() string { return m.header(HeaderSource) }

// Tenant 返回唯一且为标准格式的 ce-tenant。平台级事件、重复头和非法值均返回 uuid.Nil。
func (m *Message) Tenant() uuid.UUID {
	values := m.Header[HeaderTenant]
	if len(values) != 1 {
		return uuid.Nil
	}
	id, err := uuid.Parse(values[0])
	if err != nil || id.String() != values[0] {
		return uuid.Nil
	}
	return id
}

// Time 返回 ce-time（事件时间）；缺失或格式非法时返回零值。
func (m *Message) Time() time.Time {
	t, err := time.Parse(time.RFC3339Nano, m.header(HeaderTime))
	if err != nil {
		return time.Time{}
	}
	return t
}

// Replay 返回 Iot-Replay 头（DLQ 重放次数），未重放为 0。
func (m *Message) Replay() int {
	n, err := strconv.Atoi(m.header(HeaderReplay))
	if err != nil {
		return 0
	}
	return n
}

// Unmarshal 把消息体解码到 v。解码失败应以 Permanent 包装返回（MQ-49）。
func (m *Message) Unmarshal(v proto.Message) error {
	if err := proto.Unmarshal(m.Data, v); err != nil {
		return fmt.Errorf("mq: 解码 %s: %w", m.Type(), err)
	}
	return nil
}
