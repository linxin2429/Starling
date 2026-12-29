package service

import (
	"encoding/json/v2"
	"fmt"
	"time"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// messageTraces 逐条展开一组报文追踪。无效的记录带 Invalid，不影响同组的其他记录。
func (c Decoder) messageTraces(dst []ingest.Message, d *mq.Message) []ingest.Message {
	batch := new(eventv1.MessageTraceBatch)
	if d.Unmarshal(batch) != nil || len(batch.GetTraces()) == 0 {
		return append(dst, ingest.Message{Invalid: ingest.ErrInvalid})
	}
	for _, tr := range batch.GetTraces() {
		m, err := c.messageTrace(d, tr)
		m.Invalid = err
		dst = append(dst, m)
	}
	return dst
}

func (c Decoder) messageTrace(d *mq.Message, tr *eventv1.MessageTrace) (ingest.Message, error) {
	if c.Validator.Validate(tr) != nil {
		return ingest.Message{}, ingest.ErrInvalid
	}
	m, err := subject(d, tr.GetMid(), tr.GetTenantId(), tr.GetProductId(), tr.GetDeviceId())
	if err != nil {
		return ingest.Message{}, err
	}
	if d.Subject != mq.TraceSubject(mq.Partition(m.DeviceID, c.Partitions)) {
		return ingest.Message{}, errEnvelope
	}
	dropped, err := encodeDropped(tr.GetDropped())
	if err != nil {
		return ingest.Message{}, err
	}
	m.Stable, m.At, m.Received = schema.Messages, tr.GetReceiveTime().AsTime(), tr.GetReceiveTime().AsTime()
	m.Simulated = tr.GetSimulated()
	m.Values = map[string]any{
		"topic": tr.GetTopic(), "method": tr.GetMethod(), "device_message_id": tr.GetDeviceMessageId(),
		"code": tr.GetCode(), "reason": tr.GetReason(), "payload_size": tr.GetPayloadSize(),
		"event_count": tr.GetEventCount(), "process_latency_ms": tr.GetProcessLatency().AsDuration().Milliseconds(),
		"node": tr.GetNode(), "protocol": enum(tr.GetProtocol().String(), "PROTOCOL_"), "qos": tr.GetQos(),
		"simulated": m.Simulated, "duplicate": tr.GetDuplicate(), "dropped": dropped,
	}
	if len(tr.GetPayload()) > 0 {
		m.Values["payload"] = tr.GetPayload()
	}
	return m, traceGateway(m.Values, tr.GetGatewayId())
}

func (c Decoder) connectionTrace(d *mq.Message) (ingest.Message, error) {
	if d.Type() != mq.CETypeConnectionTraced {
		return ingest.Message{}, errEnvelope
	}
	tr := new(eventv1.ConnectionTrace)
	if d.Unmarshal(tr) != nil || c.Validator.Validate(tr) != nil {
		return ingest.Message{}, ingest.ErrInvalid
	}
	m, err := envelope(d, tr.GetId(), tr.GetTenantId(), tr.GetProductId(), tr.GetDeviceId())
	if err != nil {
		return ingest.Message{}, err
	}
	if d.Subject != mq.TraceSubject(mq.Partition(m.DeviceID, c.Partitions)) {
		return ingest.Message{}, errEnvelope
	}
	m.Stable, m.At, m.Received = schema.Connections, tr.GetOccurTime().AsTime(), tr.GetOccurTime().AsTime()
	m.Values = map[string]any{
		"kind": enum(tr.GetKind().String(), "CONNECTION_TRACE_KIND_"), "epoch": tr.GetEpoch(), "node": tr.GetNode(),
		"remote_addr": tr.GetRemoteAddr(), "protocol": enum(tr.GetProtocol().String(), "PROTOCOL_"),
		"mqtt_version": tr.GetMqttVersion(), "reason_code": tr.GetReasonCode(), "reason": tr.GetReason(),
		"detail": tr.GetDetail(), "occur_count": tr.GetCount(), "auth_method": tr.GetAuthMethod(),
		"keepalive_s": int64(tr.GetKeepalive().AsDuration() / time.Second),
	}
	return m, traceGateway(m.Values, tr.GetGatewayId())
}

func traceGateway(values map[string]any, raw string) error {
	if raw == "" {
		return nil
	}
	_, err := operationID(values, "gateway_id", raw)
	return err
}

type truncated struct {
	Truncated bool     `json:"truncated"`
	Count     int      `json:"count"`
	Items     []string `json:"items"`
}

// encodeDropped 只在元素边界截断，并保留未截断时的总数。
func encodeDropped(items []string) (any, error) {
	const limit = 16000
	if len(items) == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(items)
	if err != nil {
		return nil, fmt.Errorf("编码丢弃属性: %w", err)
	}
	if len(raw) <= limit {
		return string(raw), nil
	}
	var best []byte
	lo, hi := 0, len(items)
	for lo <= hi {
		mid := lo + (hi-lo)/2
		encoded, err := json.Marshal(truncated{Truncated: true, Count: len(items), Items: items[:mid]})
		if err != nil {
			return nil, fmt.Errorf("截断丢弃属性: %w", err)
		}
		if len(encoded) <= limit {
			best = encoded
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return string(best), nil
}
