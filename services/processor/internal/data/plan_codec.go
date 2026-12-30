package data

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const (
	phaseIngress = "ingress"
	phaseDecode  = "decode"
	phaseReply   = "reply"
	planVersion  = 1
	maxOutputs   = 500
)

func (s *planSession) metadata(phase string, d *biz.Decision) *eventv1.ProcessingPlan {
	e := &s.env
	p := &eventv1.ProcessingPlan{
		FormatVersion: planVersion, Phase: phase, Mid: e.MID.String(), EnvelopeDigest: s.envelopeDigest[:],
		SourceEpoch: s.guard.Epoch, SourcePartition: new(wireCount(s.guard.Partition)), SourceSeq: e.Delivery.Sequence,
		TenantId: e.TenantID.String(), ProductId: e.ProductID.String(), ProductRevision: d.Config.Revision,
		ModelVersion: d.Config.ModelVersion, ScriptVersion: d.Config.ScriptVersion,
		LateThreshold: durationpb.New(d.Config.EffectiveThreshold()),
		Disposition:   eventv1.ProcessingPlan_Disposition(d.Kind), ScriptPool: d.Pool,
		Reason: d.Reason, ReplyTopic: d.Reply.Topic, ReplyBody: d.Reply.Payload, EncodeReply: d.EncodeReply,
		Code: int32(d.Code), ReplyCode: int32(d.ReplyCode), DeviceMessageId: d.ID, Method: d.Method,
		Duplicate: d.Duplicate, Redelivered: d.Own, RecordDedup: d.RecordDedup, Dropped: d.Dropped,
		Debug:             d.Config.Debug,
		DroppedProperties: wireCount(d.DroppedProperties), DroppedEvents: wireCount(d.DroppedEvents),
	}
	if phase != phaseIngress {
		p.PredecessorDigest = s.digest[:]
	}
	if phase == phaseReply {
		p.MaxEventSeq = make([]int64, s.owner.cfg.Partitions)
		copy(p.MaxEventSeq, d.MaxEventSeq)
	}
	if len(d.Events) == 0 && d.Kind == biz.Decided {
		switch {
		case d.Own:
			p.Reason = cmp.Or(d.Reason, "redelivered")
		case d.Duplicate:
			p.Reason = cmp.Or(d.Reason, "duplicate")
		default:
			p.Reason = cmp.Or(d.Reason, "empty")
		}
	}
	return p
}

// prepare 从最终字节恢复一次，按与重投相同的规则校验后才允许竞争头。
func (s *planSession) prepare(ctx context.Context, phase string, d *biz.Decision) (ingest.Plan, *biz.Decision, error) {
	data, err := s.encodeBytes(ctx, phase, d)
	if err != nil {
		return ingest.Plan{}, nil, err
	}
	p := ingest.Plan{Data: data, Phase: phase, Sequence: s.env.Delivery.Sequence, Digest: sha256.Sum256(data)}
	checked, err := s.decodeBytes(data, phase)
	return p, checked, err
}

func (s *planSession) encodeBytes(ctx context.Context, phase string, d *biz.Decision) ([]byte, error) {
	if len(d.Events) > maxOutputs || len(d.MaxEventSeq) > s.owner.cfg.Partitions {
		return nil, ingest.ErrCorrupt
	}
	if s.env.Simulated && len(d.Subjects) > 0 {
		return nil, ingest.ErrCorrupt
	}
	// 模拟调试的真实效果仅为跳过；调试输出沿用 P2 尽力展示，不持久化为业务决定。
	if s.env.Simulated && d.Kind == biz.Decided {
		if !s.validSimulation(d) {
			return nil, biz.ErrEventInvalid
		}
		d = &biz.Decision{Kind: biz.Finished, Reason: "simulated", Config: d.Config}
	} else if d.Kind == biz.Finished {
		return nil, biz.ErrEventInvalid
	}
	return s.packOutputs(ctx, phase, d)
}

func (s *planSession) packOutputs(ctx context.Context, phase string, d *biz.Decision) ([]byte, error) {
	p := s.metadata(phase, d)
	p.Outputs = make([]*eventv1.ProcessingPlan_Output, len(d.Events))
	var single proto.Message
	for i := range d.Events {
		out, body, err := s.output(ctx, &d.Events[i])
		if err != nil {
			return nil, err
		}
		p.Outputs[i] = out
		if len(d.Events) == 1 {
			single = body
		}
	}
	if err := indexSubjects(p, d); err != nil {
		return nil, err
	}
	n := proto.Size(p)
	// 大计划仍须在独占预算和逐项编码前筛掉无效清单。
	if n > planBatchBytes {
		if _, err := s.checkPlan(p, phase); err != nil {
			return nil, err
		}
	}
	if err := s.buffer.reserve(n); err != nil {
		return nil, err
	}
	if single != nil {
		return marshalSingle(ctx, p, single, n)
	}
	return s.marshalPlan(ctx, p, d, n)
}

func (s *planSession) validSimulation(d *biz.Decision) bool {
	if d.RecordDedup || d.EncodeReply || len(d.Reply.Payload) != 0 {
		return false
	}
	for index := range d.Events {
		e := &d.Events[index]
		if !e.Simulated || e.Identity != s.env.Identity || e.Source != s.env.Delivery.SourcePosition ||
			e.Command != nil || e.State != nil || e.Delivery != nil {
			return false
		}
		for i := range e.Points {
			if e.Points[i].RuleEligible {
				return false
			}
		}
	}
	return true
}

// valid 核对位置、业务身份、原始信封、前驱链和版本。校验错误仅暴露故障分类。
func (s *planSession) valid(p *eventv1.ProcessingPlan, phase string) bool {
	e := &s.env
	if !s.validFormat(p) {
		return false
	}
	if p.Phase != phase || p.SourceEpoch != s.guard.Epoch ||
		p.SourcePartition == nil || int(*p.SourcePartition) != s.guard.Partition ||
		p.SourceSeq != e.Delivery.Sequence || p.Mid != e.MID.String() ||
		p.TenantId != e.TenantID.String() || p.ProductId != e.ProductID.String() ||
		!bytes.Equal(p.EnvelopeDigest, s.envelopeDigest[:]) {
		return false
	}
	var prev []byte
	if phase != phaseIngress {
		prev = s.digest[:]
	}
	return bytes.Equal(p.PredecessorDigest, prev) && s.validStep(p) && s.validReply(p)
}

func (s *planSession) validFormat(p *eventv1.ProcessingPlan) bool {
	return len(p.ProtoReflect().GetUnknown()) == 0 && s.owner.validate.Validate(p) == nil
}

func (s *planSession) validStep(p *eventv1.ProcessingPlan) bool {
	reply := p.Phase == phaseReply
	if reply && len(p.MaxEventSeq) != s.owner.cfg.Partitions || !reply && len(p.MaxEventSeq) != 0 {
		return false
	}
	if p.Disposition != eventv1.ProcessingPlan_DISPOSITION_DEFERRED && p.ScriptPool != "" {
		return false
	}
	if p.Disposition == eventv1.ProcessingPlan_DISPOSITION_DECIDED {
		return !s.env.Simulated && !reply && validBusiness(p)
	}
	return len(p.Outputs) == 0 && !p.RecordDedup && !p.Duplicate && !p.Redelivered && s.validNonBusiness(p)
}

func validBusiness(p *eventv1.ProcessingPlan) bool {
	if p.Code <= 0 || len(p.Outputs) == 0 && p.Reason == "" {
		return false
	}
	if p.Duplicate || p.Redelivered {
		return p.Duplicate != p.Redelivered && len(p.Outputs) == 0 && !p.RecordDedup
	}
	return !p.RecordDedup || p.DeviceMessageId != "" && p.ReplyCode > 0
}

func (s *planSession) validNonBusiness(p *eventv1.ProcessingPlan) bool {
	reply := p.Phase == phaseReply
	switch p.Disposition {
	case eventv1.ProcessingPlan_DISPOSITION_DEFERRED:
		return s.validTransfer(p, reply)
	case eventv1.ProcessingPlan_DISPOSITION_REPLIED:
		return reply && !p.EncodeReply
	case eventv1.ProcessingPlan_DISPOSITION_ENCODING:
		return reply && p.EncodeReply && s.env.Retry
	case eventv1.ProcessingPlan_DISPOSITION_SIMULATED:
		return s.env.Simulated && p.Reason == "simulated" && !reply
	default:
		return false
	}
}

func (s *planSession) validTransfer(p *eventv1.ProcessingPlan, reply bool) bool {
	return p.Phase != phaseDecode && slices.Contains(s.owner.cfg.ScriptPools, p.ScriptPool) &&
		(p.Reason == "tenant_overload" || p.Reason == "platform") && p.EncodeReply == reply &&
		(reply || len(p.ReplyBody) == 0)
}

func (s *planSession) validReply(p *eventv1.ProcessingPlan) bool {
	d := p.GetLateThreshold()
	if d.CheckValid() != nil || d.AsDuration() < time.Minute || d.AsDuration() > 7*24*time.Hour {
		return false
	}
	if len(p.ReplyBody) == 0 {
		return p.ReplyTopic == "" && !p.EncodeReply && p.Phase != phaseReply
	}
	return s.validTarget(p)
}

func (s *planSession) validTarget(p *eventv1.ProcessingPlan) bool {
	if s.env.Simulated || s.env.Will || s.env.Node == "" || s.env.ConnectionID == "" || p.ReplyTopic == "" {
		return false
	}
	info, err := topic.Classify(s.env.Topic)
	return err == nil && info.ReplyTopic() == p.ReplyTopic &&
		(!p.EncodeReply || info.Kind == topic.KindUpRaw && p.ScriptVersion > 0)
}

func (s *planSession) decode(selected ingest.Plan, phase string) (*biz.Decision, error) {
	if selected.Phase != phase || selected.Sequence != s.env.Delivery.Sequence ||
		sha256.Sum256(selected.Data) != selected.Digest {
		return nil, ingest.ErrCorrupt
	}
	return s.decodeBytes(selected.Data, phase)
}

func (s *planSession) decodeBytes(data []byte, phase string) (*biz.Decision, error) {
	p, err := decodePlan(data)
	if err != nil {
		return nil, err
	}
	check, err := s.checkPlan(p, phase)
	if err != nil {
		return nil, err
	}
	d := &biz.Decision{
		Kind: biz.Disposition(p.Disposition), Code: alink.Code(p.Code), ReplyCode: alink.Code(p.ReplyCode),
		Subjects: check.subjects,
		ID:       p.DeviceMessageId, Method: p.Method, Pool: p.ScriptPool, Reason: p.Reason, Duplicate: p.Duplicate,
		Own: p.Redelivered, RecordDedup: p.RecordDedup, MaxEventSeq: p.MaxEventSeq, EncodeReply: p.EncodeReply,
		Dropped: p.Dropped, DroppedProperties: int(p.DroppedProperties), DroppedEvents: int(p.DroppedEvents),
		Config: biz.ProductConfig{
			TenantID: s.env.TenantID, ProductID: s.env.ProductID, Revision: p.ProductRevision,
			ModelVersion: p.ModelVersion, ScriptVersion: p.ScriptVersion,
			LateThreshold: p.LateThreshold.AsDuration(), Debug: p.Debug,
		},
	}
	if len(p.ReplyBody) > 0 {
		d.Reply = biz.Reply{
			Identity: s.env.Identity, Node: s.env.Node, ConnectionID: s.env.ConnectionID,
			TraceParent: s.env.TraceParent, Topic: p.ReplyTopic, Payload: p.ReplyBody,
		}
	}
	d.Events = make([]biz.Event, len(p.Outputs))
	for i, out := range p.Outputs {
		ev, err := s.readEvent(out, i, &check)
		if err != nil {
			return nil, err
		}
		d.Events[i] = ev
	}
	return d, nil
}
