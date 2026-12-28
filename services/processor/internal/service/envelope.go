package service

import (
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// decoder 复用启动时预编译的校验器，普通上行与防抖载荷采用相同的结构校验。
type decoder struct {
	validate    protovalidate.Validator
	partitions  int
	sourceEpoch string
}

func newDecoder(partitions int) (decoder, error) {
	v, err := protovalidate.New(protovalidate.WithMessages(new(eventv1.UplinkEnvelope), new(eventv1.TimerFired)))
	if err != nil {
		return decoder{}, err
	}
	return decoder{validate: v, partitions: partitions}, nil
}

func (d decoder) payload(b []byte) (biz.Envelope, error) {
	var src eventv1.UplinkEnvelope
	if err := proto.Unmarshal(b, &src); err != nil {
		return biz.Envelope{}, biz.ErrEnvelopeInvalid
	}
	if err := d.validate.Validate(&src); err != nil || src.ReceiveTime.CheckValid() != nil {
		return biz.Envelope{}, biz.ErrEnvelopeInvalid
	}
	e := biz.Envelope{
		Kind: biz.Kind(src.Kind), ProductKey: src.ProductKey, DeviceName: src.DeviceName,
		Protocol: int32(src.Protocol), QoS: src.Qos, Node: src.Node,
		ConnectionID: src.ConnectionId, RemoteAddr: src.RemoteAddr,
		Epoch: src.Epoch, ReceiveTime: src.ReceiveTime.AsTime(), Topic: src.Topic, Reason: src.Reason,
		DownlinkMID: src.DownlinkMid, Payload: src.Payload, Will: src.Properties["mqtt.will"] == "1",
		Simulated: src.Simulated, Bytes: b,
	}
	if !identifiers(&e, &src) || (e.Kind == biz.Publish && e.Topic == "") ||
		d.sourceEpoch != "" && !e.ValidIngestIdentity() {
		return biz.Envelope{}, biz.ErrEnvelopeInvalid
	}
	if len(b) > 4096 && (e.Kind == biz.Disconnect || e.Kind == biz.SubLogout) {
		src.Properties = nil
		body, err := proto.Marshal(&src)
		if err != nil || len(body) > 4096 {
			return biz.Envelope{}, biz.ErrEnvelopeInvalid
		}
		e.Bytes = body
	}
	return e, nil
}

func identifiers(e *biz.Envelope, src *eventv1.UplinkEnvelope) bool {
	for _, p := range []struct {
		dst *uuid.UUID
		src string
	}{
		{&e.MID, src.Mid},
		{&e.TenantID, src.TenantId},
		{&e.ProductID, src.ProductId},
		{&e.DeviceID, src.DeviceId},
		{&e.GatewayID, src.GatewayId},
	} {
		if p.dst == &e.GatewayID && p.src == "" {
			continue
		}
		id, err := uuid.Parse(p.src)
		if err != nil || id == uuid.Nil || id.String() != p.src {
			return false
		}
		*p.dst = id
	}
	return true
}

func (d decoder) uplink(m *mq.Message, pool string) (biz.Envelope, error) {
	e, err := d.payload(m.Data)
	if err != nil {
		return biz.Envelope{}, err
	}
	if m.Type() != mq.CETypeUplinkReceived || m.ID() != e.MID.String() || m.Tenant() != e.TenantID {
		return biz.Envelope{}, biz.ErrEnvelopeInvalid
	}
	part := mq.Partition(e.DeviceID, d.partitions)
	normal, sim := mq.UplinkSubject(part), mq.UplinkSimSubject(part)
	if pool != "" {
		normal, sim = mq.ScriptRetrySubject(pool, false), mq.ScriptRetrySubject(pool, true)
		e.Retry = true
	}
	switch m.Subject {
	case normal:
		e.InvalidSource = e.Simulated
	case sim:
		if d.sourceEpoch != "" && !e.Simulated {
			return biz.Envelope{}, biz.ErrEnvelopeInvalid
		}
		e.Simulated = true
	default:
		return biz.Envelope{}, biz.ErrEnvelopeInvalid
	}
	e.Headers = m.Header
	return e, nil
}

func (d decoder) timer(m *mq.Message) (biz.Envelope, time.Time, error) {
	var fired eventv1.TimerFired
	if err := m.Unmarshal(&fired); err != nil {
		return biz.Envelope{}, time.Time{}, biz.ErrEnvelopeInvalid
	}
	if err := d.validate.Validate(&fired); err != nil || fired.FireTime.CheckValid() != nil {
		return biz.Envelope{}, time.Time{}, biz.ErrEnvelopeInvalid
	}
	if !timerHeaders(m, &fired) {
		return biz.Envelope{}, time.Time{}, biz.ErrEnvelopeInvalid
	}
	e, err := d.payload(fired.Payload)
	if err != nil || (e.Kind != biz.Disconnect && e.Kind != biz.SubLogout) || e.Simulated ||
		e.TenantID.String() != fired.TenantId || e.DeviceID.String() != fired.Key || e.Epoch != fired.Version {
		return biz.Envelope{}, time.Time{}, biz.ErrEnvelopeInvalid
	}
	return e, fired.FireTime.AsTime(), nil
}

func timerHeaders(m *mq.Message, fired *eventv1.TimerFired) bool {
	return m.Subject == mq.TimerSubject("processor", "debounce") &&
		fired.Owner == "processor" && fired.Kind == "debounce" &&
		m.Type() == mq.CETypeTimerFired && m.ID() == fired.FireId && m.Header.Get(mq.HeaderTenant) == fired.TenantId
}
