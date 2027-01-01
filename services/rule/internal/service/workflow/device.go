package workflow

import (
	"context"
	"crypto/sha256"
	"strings"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/topic"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	wire "github.com/linxin2429/Starling/services/rule/internal/workflowwire"
)

func eventRoute(typ string) (eventv1.DeviceEventType, string) {
	switch typ {
	case mq.CETypePropertyReported:
		return eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY, mq.EventTypeProp
	case mq.CETypeEventReported:
		return eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT, mq.EventTypeEvent
	case mq.CETypeStatusChanged:
		return eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS, mq.EventTypeStatus
	case mq.CETypeRawReported:
		return eventv1.DeviceEventType_DEVICE_EVENT_TYPE_RAW, mq.EventTypeRaw
	case mq.CETypeCommandStateChanged:
		return eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND, mq.EventTypeCmd
	case mq.CETypeCommandDelivered:
		return eventv1.DeviceEventType_DEVICE_EVENT_TYPE_DELIVERY, mq.EventTypeDelivery
	case mq.CETypeServiceReplied:
		return eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY, mq.EventTypeReply
	default:
		return 0, ""
	}
}

func (s *Ingress) device(ctx context.Context, d *mq.Delivery) error {
	return s.deviceAt(ctx, d, d.Sequence())
}

func (s *Ingress) deviceAt(ctx context.Context, d *mq.Delivery, first uint64) error {
	at := wf.SourcePosition{Stream: d.Stream(), First: first, Sequence: d.Sequence()}
	return s.observe(ctx, &d.Message, at, d.Replay() > 0 || d.Sequence() > 0 && d.NumDelivered() > 1)
}

// observe 核对并处理一条设备事件。EVENTS 与遥测日志共用它，来源由 at 区分。
func (s *Ingress) observe(ctx context.Context, d *mq.Message, at wf.SourcePosition, redelivered bool) error {
	kind, token := eventRoute(d.Type())
	if token == "" {
		return s.skip(ctx)
	}
	var msg eventv1.DeviceEvent
	if d.Unmarshal(&msg) != nil || msg.GetType() != kind || protovalidate.Validate(&msg) != nil || !s.validDevice(d,
		&msg, token, at.Stream) {
		return invalid()
	}
	// 原始 REPLY 和 DELIVERY 无终态证明，只允许进入诊断计数。
	if token == mq.EventTypeReply || token == mq.EventTypeDelivery {
		s.Metrics.EngineDecision(ctx, token, "diagnostics")
		return nil
	}
	in := wf.Input{
		Position: at,
		Consumer: "rule-eval", ObjectType: "DEVICE", Digest: sha256.Sum256(d.Data),
		Redelivered: redelivered,
		Envelope: ruleengine.Envelope{
			TenantID: msg.GetTenantId(), ProductID: msg.GetProductId(), DeviceID: msg.GetDeviceId(),
			ObjectID: msg.GetDeviceId(),
			MID:      msg.GetMid(), RootMID: msg.GetRootMid(), CausationMID: msg.GetCausationMid(),
			Hop:       int(msg.GetHop()),
			Simulated: msg.GetSimulated(), Backfill: msg.GetBackfill(), EventTime: msg.GetEventTime().AsTime(),
			ReceiveTime: msg.GetReceiveTime().AsTime(),
		},
	}
	if err := deviceInput(&in, &msg); err != nil {
		return err
	}
	_, err := s.Engine.Process(ctx, in)
	return err
}

func (s *Ingress) validDevice(d *mq.Message, m *eventv1.DeviceEvent, token, stream string) bool {
	source := "processor"
	if token == mq.EventTypeCmd {
		source = "command"
	}
	if !m.GetReceiveTime().IsValid() || !m.GetEventTime().IsValid() || !wire.ID(m.GetDeviceId()) ||
		!wire.ID(m.GetProductId()) ||
		!envelope(d, source, m.GetTenantId(), m.GetMid(), m.GetEventTime().AsTime()) {
		return false
	}
	device, err := idgen.Parse(m.GetDeviceId())
	if err != nil {
		return false
	}
	product, err := idgen.Parse(m.GetProductId())
	if err != nil {
		return false
	}
	p := mq.Partition(device, s.Partitions)
	return s.validStream(m, stream, p) && d.Subject == mq.EventSubject(p, token, d.Tenant(), product)
}

// owner 返回一条丢失的上报所属的设备。只要求身份通过核对，正文的其他部分可以有误。核对不通过时返回零值，
// 缺口按整个分区登记：登记到错误的设备，会让真正丢数据的设备误报。
func (s *Ingress) owner(d *mq.Message, stream string) wf.SourceOwner {
	_, token := eventRoute(d.Type())
	var msg eventv1.DeviceEvent
	if token == "" || d.Unmarshal(&msg) != nil || !s.validDevice(d, &msg, token, stream) {
		return wf.SourceOwner{}
	}
	return wf.SourceOwner{TenantID: msg.GetTenantId(), DeviceID: msg.GetDeviceId()}
}

// validStream 核对事件确实来自设备所在分区的流。遥测日志的属性还须标明原始日志的来源分区 P+p，
// 两条链路的来源序号各自独立，混用会使截点判断失去依据。
func (s *Ingress) validStream(m *eventv1.DeviceEvent, stream string, p int) bool {
	kind, at, ok := mq.ParseTelemetryStream(stream)
	if !ok {
		return stream == "" || stream == mq.EventsStreamNames(s.Partitions)[p]
	}
	if kind != mq.StreamTelemetry || at != p {
		return false
	}
	report := m.GetProperty()
	return report == nil || report.SourcePartition != nil && int(report.GetSourcePartition()) == s.Partitions+p
}

func deviceInput(in *wf.Input, m *eventv1.DeviceEvent) error {
	ev := &in.Envelope
	switch m.GetType() {
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY:
		return properties(in, m.GetProperty())
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT:
		src := m.GetEvent()
		if src.GetEventId() == "" {
			return invalid()
		}
		ev.Source, ev.EventID = ruleengine.Event, src.GetEventId()
		if src.GetParamsJson() != "" {
			fields, err := wf.ParseFields("", []byte(src.GetParamsJson()))
			if err != nil {
				return err
			}
			ev.Fields = fields
		}
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS:
		c := m.GetConnectivity()
		if c.GetEpoch() < 1 || c.GetState() == eventv1.ConnectivityState_CONNECTIVITY_STATE_UNSPECIFIED {
			return invalid()
		}
		ev.Source, ev.Epoch = ruleengine.Status, c.GetEpoch()
		ev.State = strings.TrimPrefix(c.GetState().String(), "CONNECTIVITY_STATE_")
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_RAW:
		return rawInput(in, m.GetRaw())
	case eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND:
		return commandInput(in, m.GetCommand())
	default:
		return invalid()
	}
	return nil
}

func properties(in *wf.Input, p *eventv1.PropertyReport) error {
	if len(p.GetPoints()) == 0 {
		return invalid()
	}
	ev := &in.Envelope
	ev.Source = ruleengine.Property
	if ev.Backfill && repeatedProperty(p.GetPoints()) {
		return historyProperties(in, p)
	}
	ev.Fields = make(map[string]ruleengine.Reading, len(p.GetPoints()))
	proof := provenReport(p)
	for _, point := range p.GetPoints() {
		key := point.GetPropertyId()
		base, valid := propertyReading(ev, p.GetThingModelVersion(), point, proof)
		if _, dup := ev.Fields[key]; !valid || dup || !wire.Fields(ev.Fields, key, base, point.GetValue()) {
			return invalid()
		}
	}
	return nil
}

func propertyReading(
	ev *ruleengine.Envelope, version int64, point *eventv1.PropertyPoint, proof bool,
) (ruleengine.Reading, bool) {
	key := point.GetPropertyId()
	if key == "" || strings.ContainsAny(key, ".[]") || !point.GetSampleTime().IsValid() || point.GetValue() == nil {
		return ruleengine.Reading{}, false
	}
	at := point.GetSampleTime().AsTime()
	proven := point.RuleEligible != nil && proof
	return ruleengine.Reading{
		SampleTime: at, ModelVersion: version, Complete: true, Proven: proven,
		Eligible: proven && point.GetRuleEligible() && !ev.Simulated && !ev.Backfill &&
			at.UnixMilli() <= ev.ReceiveTime.UnixMilli(),
	}, true
}

// 末点也可能是第一次重复。展开结构字段之前就要确定预算按整条还是按采样组核算。
func repeatedProperty(points []*eventv1.PropertyPoint) bool {
	seen := make(map[string]bool)
	for _, p := range points {
		if seen[p.GetPropertyId()] {
			return true
		}
		seen[p.GetPropertyId()] = true
	}
	return false
}

type sampleKey struct {
	property string
	ms       int64
}

func historyProperties(in *wf.Input, p *eventv1.PropertyReport) error {
	n := len(p.GetPoints())
	if n > wf.MaxHistoryPoints || in.Envelope.Hop != 0 || !provenReport(p) {
		return invalid()
	}
	seen := make(map[sampleKey]bool, n)
	width := make(map[int64]int, n)
	fields := make(map[string]ruleengine.Reading)
	in.Envelope.Fields = fields
	in.ExtraSamples = make([]wf.Sample, 0, n-1)
	for _, pt := range p.GetPoints() {
		r, valid := propertyReading(&in.Envelope, p.GetThingModelVersion(), pt, true)
		if !valid || !r.Proven || pt.GetRuleEligible() {
			return invalid()
		}
		key := sampleKey{pt.GetPropertyId(), r.SampleTime.UnixMilli()}
		if seen[key] {
			return invalid()
		}
		seen[key] = true
		ok := wire.VisitFields(key.property, r, pt.GetValue(), func(path string, reading ruleengine.Reading) {
			width[key.ms]++
			if _, exists := fields[path]; exists {
				in.ExtraSamples = append(in.ExtraSamples, wf.Sample{Path: path, Reading: reading})
			} else {
				fields[path] = reading
			}
		})
		if !ok || width[key.ms] > wf.MaxInputFields {
			return invalid()
		}
	}
	return nil
}

func provenReport(p *eventv1.PropertyReport) bool {
	return p.GetSourceSeq() > 0 && p.SourcePartition != nil && wire.ID(p.GetSourceEpoch()) &&
		p.GetThingModelVersion() > 0
}

func rawInput(in *wf.Input, v *eventv1.RawMessage) error {
	parsed, err := topic.Classify(v.GetTopic())
	if err != nil || parsed.Kind != topic.KindUser || parsed.Path == "" || len(v.GetPayload()) > 256<<10 {
		return invalid()
	}
	in.Envelope.Source, in.Envelope.Topic = ruleengine.Raw, parsed.Path
	in.Raw = v.GetPayload()
	if v.GetContentJson() != "" {
		fields, err := wf.ParseObject([]byte(v.GetContentJson()))
		if err == nil {
			in.Envelope.Fields = fields
		}
	}
	return nil
}

func commandInput(in *wf.Input, c *eventv1.CommandRecord) error {
	if c == nil || !wire.ID(c.GetCommandMid()) || c.GetType() == eventv1.CommandType_COMMAND_TYPE_UNSPECIFIED {
		return invalid()
	}
	ev := &in.Envelope
	ev.Source, ev.Method = ruleengine.Command, c.GetMethod()
	ev.Revision, ev.TerminalRevision = c.GetRevision(), c.GetTerminalRevision()
	ev.State = strings.TrimPrefix(c.GetState().String(), "COMMAND_STATE_")
	ev.DeliveryUnconfirmed = c.DeliveryUnconfirmed
	in.Command = &wf.CommandFact{
		ID: c.GetCommandMid(), ActionID: c.GetActionId(), Creator: c.GetCreatedBy(), Kind: c.GetType().String(),
		CreatedAt: wire.Optional(c.GetCreateTime()), FinishedAt: wire.Optional(c.GetFinishTime()),
		SentAt: wire.Optional(c.GetSentTime()), DeliveredAt: wire.Optional(c.GetDeliveredTime()),
		ErrorReason: c.GetErrorReason(), Answered: c.GetReplyCode() > 0, Attempts: c.GetAttempts(),
	}
	if !in.Command.FinishedAt.IsZero() {
		ev.EventTime = in.Command.FinishedAt
	}
	return nil
}
