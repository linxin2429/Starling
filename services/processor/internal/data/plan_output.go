package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"strings"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// output 只构造头、估算精确长度。主体和摘要稍后逐条写入唯一的预留缓冲。
func (s *planSession) output(ctx context.Context, e *biz.Event) (*eventv1.ProcessingPlan_Output, error) {
	cfg := s.owner.cfg
	ev, err := eventPayload(e, mq.Partition(e.DeviceID, cfg.Partitions))
	if err != nil {
		return nil, err
	}
	n := proto.Size(ev.Payload)
	if n < 1 || n > len(s.owner.placeholder) {
		return nil, biz.ErrEventInvalid
	}
	ev.Payload, ev.Data = nil, s.owner.placeholder[:n]
	msg, err := s.owner.builder.Build(messageContext(ctx, e.TraceParent), &ev)
	if err != nil || msg.Size() > maxEventBytes {
		return nil, biz.ErrEventInvalid
	}
	headers := make(map[string]string, len(msg.Header))
	for k, v := range msg.Header {
		if len(v) != 1 {
			return nil, biz.ErrEventInvalid
		}
		headers[k] = v[0]
	}
	return &eventv1.ProcessingPlan_Output{
		Subject: msg.Subject, Body: msg.Data, Digest: s.owner.placeholder[:sha256.Size], Headers: headers,
	}, nil
}

func (s *planSession) readEvent(out *eventv1.ProcessingPlan_Output, index int,
	cfg *biz.ProductConfig,
) (biz.Event, error) {
	var body eventv1.DeviceEvent
	var ev biz.Event
	sum := sha256.Sum256(out.GetBody())
	if index < 0 || index >= maxOutputs || out == nil || len(out.ProtoReflect().GetUnknown()) != 0 ||
		!bytes.Equal(sum[:], out.Digest) ||
		proto.Unmarshal(out.Body, &body) != nil || !s.validEvent(&body, uint32(index)) {
		return ev, ingest.ErrCorrupt
	}
	ev = biz.Event{
		Identity: s.env.Identity, MID: idgen.Derive(s.env.MID, uint32(index)), Source: s.env.Delivery.SourcePosition,
		EventTime: body.EventTime.AsTime(), ReceiveTime: s.env.ReceiveTime, TraceParent: s.env.TraceParent,
		Backfill: body.Backfill, Corrected: body.EventTimeCorrected,
	}
	kind, typ := restorePayload(&ev, &body, cfg)
	part := mq.Partition(ev.DeviceID, s.owner.cfg.Partitions)
	if kind == "" || out.Subject != mq.EventSubject(part, kind, ev.TenantID, ev.ProductID) {
		return biz.Event{}, ingest.ErrCorrupt
	}
	headers, err := frozenHeaders(out.Headers, &ev, typ)
	if err != nil {
		return biz.Event{}, err
	}
	msg := nats.Msg{Subject: out.Subject, Header: headers, Data: out.Body}
	if msg.Size() > maxEventBytes {
		return biz.Event{}, ingest.ErrCorrupt
	}
	ev.Frozen = &biz.FrozenEvent{Subject: out.Subject, Headers: headers, Body: out.Body, Retain: s.buffer.retain}
	return ev, nil
}

func (s *planSession) validEvent(b *eventv1.DeviceEvent, index uint32) bool {
	if len(b.ProtoReflect().GetUnknown()) != 0 {
		return false
	}
	e := &s.env
	return b.Mid == idgen.Derive(e.MID, index).String() &&
		b.TenantId == e.TenantID.String() && b.ProductId == e.ProductID.String() &&
		b.DeviceId == e.DeviceID.String() && b.GatewayId == optionalID(e.GatewayID) &&
		b.EventTime.CheckValid() == nil && b.ReceiveTime.CheckValid() == nil &&
		b.ReceiveTime.AsTime().Equal(e.ReceiveTime) && !b.Simulated && !e.Simulated &&
		b.Hop == 0 && b.RootMid == "" && b.CausationMid == ""
}

// restorePayload 只提取重发时的路由、推送和计数所需信息。值和脚本输出一律使用已选字节。
func restorePayload(ev *biz.Event, b *eventv1.DeviceEvent, cfg *biz.ProductConfig) (string, string) {
	switch {
	case b.Type == eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY && b.GetProperty() != nil:
		if !restorePoints(ev, b.GetProperty(), cfg) {
			return "", ""
		}
		return mq.EventTypeProp, mq.CETypePropertyReported
	case b.Type == eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT && b.GetEvent() != nil:
		ev.Report = &biz.Report{ID: b.GetEvent().EventId}
		return mq.EventTypeEvent, mq.CETypeEventReported
	case b.Type == eventv1.DeviceEventType_DEVICE_EVENT_TYPE_REPLY && b.GetReply() != nil:
		ev.Command = &biz.CommandReply{ID: b.GetReply().DeviceMessageId}
		return mq.EventTypeReply, mq.CETypeServiceReplied
	case b.Type == eventv1.DeviceEventType_DEVICE_EVENT_TYPE_RAW && b.GetRaw() != nil:
		ev.Raw = &biz.Raw{Topic: b.GetRaw().Topic}
		return mq.EventTypeRaw, mq.CETypeRawReported
	default:
		return "", ""
	}
}

func restorePoints(ev *biz.Event, report *eventv1.PropertyReport, cfg *biz.ProductConfig) bool {
	src := &ev.Source
	threshold := cfg.EffectiveThreshold()
	if ev.Backfill != (ev.ReceiveTime.Sub(ev.EventTime) > threshold) || !matchesReport(report, src, cfg) {
		return false
	}
	ev.ModelVersion = report.ThingModelVersion
	ev.Points = make([]biz.Point, len(report.Points))
	for i, pt := range report.Points {
		if pt.GetSampleTime().CheckValid() != nil || pt.GetPropertyId() == "" || pt.GetValue().GetValue() == nil ||
			pt.RuleEligible == nil || len(pt.ProtoReflect().GetUnknown()) != 0 {
			return false
		}
		at := pt.SampleTime.AsTime()
		if *pt.RuleEligible != biz.Eligible(ev.Simulated, ev.Backfill, ev.ReceiveTime, at, threshold) {
			return false
		}
		ev.Points[i] = biz.Point{Identifier: pt.PropertyId, Time: at, RuleEligible: *pt.RuleEligible}
	}
	return true
}

func matchesReport(r *eventv1.PropertyReport, src *biz.SourcePosition, cfg *biz.ProductConfig) bool {
	return len(r.ProtoReflect().GetUnknown()) == 0 &&
		r.SourcePartition != nil && int(*r.SourcePartition) == src.Partition &&
		r.SourceEpoch == src.Epoch && r.SourceSeq == src.Sequence &&
		r.ThingModelVersion == cfg.ModelVersion && cfg.ModelVersion > 0 && len(r.Points) > 0
}

func frozenHeaders(raw map[string]string, ev *biz.Event, typ string) (nats.Header, error) {
	mid := ev.MID.String()
	values := map[string]string{
		mq.HeaderSource: mq.SourceOf("processor"), mq.HeaderSpecVersion: mq.SpecVersion,
		mq.HeaderTenant: ev.TenantID.String(), mq.HeaderID: mid, mq.HeaderMsgID: mid,
		mq.HeaderType: typ, mq.HeaderTime: ev.EventTime.UTC().Format(mq.TimeLayout),
		mq.HeaderContentType: mq.ContentTypeProto,
	}
	h := make(nats.Header, len(raw))
	for k, v := range values {
		if raw[k] != v {
			return nil, ingest.ErrCorrupt
		}
		h.Set(k, v)
	}
	for k, v := range raw {
		if _, ok := values[k]; ok {
			continue
		}
		if (k != mq.HeaderTraceparent && k != mq.HeaderTracestate) || strings.ContainsAny(v, "\r\n") {
			return nil, ingest.ErrCorrupt
		}
		h.Set(k, v)
	}
	return h, nil
}
