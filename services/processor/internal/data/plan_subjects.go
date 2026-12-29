package data

import (
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/topic"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const (
	splitVersion = 2
	maxSubjects  = 51
)

// indexSubjects 从事件设备生成下标，调用方无需同时维护身份和下标两份信息。
func indexSubjects(p *eventv1.ProcessingPlan, d *biz.Decision) error {
	if len(d.Subjects) == 0 {
		return nil
	}
	if len(d.Subjects) > maxSubjects {
		return ingest.ErrCorrupt
	}
	p.FormatVersion = splitVersion
	p.Subjects = make([]*eventv1.ProcessingPlan_Subject, len(d.Subjects))
	indices := make(map[uuid.UUID]int32, len(d.Subjects))
	for i, x := range d.Subjects {
		indices[x.DeviceID] = wireCount(i)
		p.Subjects[i] = &eventv1.ProcessingPlan_Subject{
			DeviceId: x.DeviceID.String(), ProductId: x.ProductID.String(), ProductRevision: x.ProductRevision,
			ModelVersion: x.ModelVersion, LateThreshold: durationpb.New(x.LateThreshold),
		}
	}
	for i := range d.Events {
		index, found := indices[d.Events[i].DeviceID]
		if !found {
			return ingest.ErrCorrupt
		}
		p.Outputs[i].SubjectIndex = index
	}
	return nil
}

// planCheck 只在一次完整计划校验期间存活。写入和读回按同一次序检查每个输出。
type planCheck struct {
	publisher biz.PlanSubject
	subjects  []biz.PlanSubject
	history   bool
	reported  uint64
	points    int
}

func (s *planSession) checkPlan(p *eventv1.ProcessingPlan, phase string) (planCheck, error) {
	var v planCheck
	if !s.valid(p, phase) {
		return v, ingest.ErrCorrupt
	}
	e := &s.env
	v.publisher = biz.PlanSubject{
		DeviceID: e.DeviceID, ProductID: e.ProductID, ProductRevision: p.ProductRevision,
		ModelVersion: p.ModelVersion, LateThreshold: p.LateThreshold.AsDuration(),
	}
	// DP-1 的字段约束核对格式 1 没有身份及非零下标，以及格式 2 的阶段、结论和身份唯一性。
	if p.FormatVersion == planVersion {
		if len(p.Outputs) > 0 && splitTopic(e.Topic).Kind != 0 {
			return v, ingest.ErrCorrupt
		}
		return v, nil
	}
	info := splitTopic(e.Topic)
	if p.FormatVersion != splitVersion || !validSplitSource(e, info) || !successfulSplit(p) || !orderedSubjects(p) {
		return v, ingest.ErrCorrupt
	}
	v.history = info.Kind == topic.KindHistoryPost
	err := v.loadSubjects(e, p.Subjects)
	return v, err
}

// 接管跳过首次路由，必须重新核实能否由这个信封代表其他设备上报。
func validSplitSource(e *biz.Envelope, info topic.Info) bool {
	return e.Kind == biz.Publish && !e.Simulated && !e.InvalidSource &&
		info.ProductKey == e.ProductKey && info.DeviceName == e.DeviceName &&
		(info.Kind == topic.KindHistoryPost || info.Kind == topic.KindPackPost && e.GatewayID == uuid.Nil)
}

// 拒绝结论只能使用无输出的格式 1。恢复时直接发送保存的应答，也要核对其结果码。
func successfulSplit(p *eventv1.ProcessingPlan) bool {
	if p.Code != int32(alink.CodeOK) || p.ReplyCode != 0 && p.ReplyCode != p.Code {
		return false
	}
	if len(p.ReplyBody) == 0 {
		return true
	}
	reply, err := alink.ParseReply(p.ReplyBody)
	return err == nil && reply.Code == alink.CodeOK && (p.DeviceMessageId == "" || reply.ID == p.DeviceMessageId)
}

func (v *planCheck) loadSubjects(e *biz.Envelope, subjects []*eventv1.ProcessingPlan_Subject) error {
	v.subjects = make([]biz.PlanSubject, len(subjects))
	for i, subject := range subjects {
		x, ok := parseSubject(subject)
		if !ok || x.DeviceID == e.DeviceID && x != v.publisher {
			return ingest.ErrCorrupt
		}
		v.subjects[i] = x
	}
	if v.history && e.GatewayID != uuid.Nil && (len(v.subjects) != 1 || v.subjects[0] != v.publisher) {
		return ingest.ErrCorrupt
	}
	if len(v.subjects) == maxSubjects && (v.history || !slices.Contains(v.subjects, v.publisher)) {
		return ingest.ErrCorrupt
	}
	return nil
}

func splitTopic(raw string) topic.Info {
	if !strings.HasSuffix(raw, "/history/post") && !strings.HasSuffix(raw, "/pack/post") {
		return topic.Info{}
	}
	info, err := topic.Classify(raw)
	if err != nil || info.Reply || info.Kind != topic.KindHistoryPost && info.Kind != topic.KindPackPost {
		return topic.Info{}
	}
	return info
}

// 每个新下标必须紧接已经出现的下标集合，终值须覆盖全部身份。
func orderedSubjects(p *eventv1.ProcessingPlan) bool {
	var next int32
	for _, out := range p.Outputs {
		if out.SubjectIndex < 0 || out.SubjectIndex > next {
			return false
		}
		if out.SubjectIndex == next {
			next++
		}
	}
	return next > 0 && int(next) == len(p.Subjects)
}

func parseSubject(s *eventv1.ProcessingPlan_Subject) (biz.PlanSubject, bool) {
	var x biz.PlanSubject
	if s == nil || len(s.ProtoReflect().GetUnknown()) > 0 || s.LateThreshold.CheckValid() != nil ||
		len(s.LateThreshold.ProtoReflect().GetUnknown()) > 0 {
		return x, false
	}
	var ok bool
	if x.DeviceID, ok = subjectID(s.DeviceId); !ok {
		return x, false
	}
	if x.ProductID, ok = subjectID(s.ProductId); !ok {
		return x, false
	}
	x.ProductRevision, x.ModelVersion = s.ProductRevision, s.ModelVersion
	x.LateThreshold = s.LateThreshold.AsDuration()
	return x, x.LateThreshold >= time.Minute && x.LateThreshold <= 7*24*time.Hour
}

func subjectID(text string) (uuid.UUID, bool) {
	id, err := uuid.Parse(text)
	return id, err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == text
}

func (v *planCheck) identity(env biz.Identity, index int32) (biz.Identity, biz.PlanSubject) {
	if len(v.subjects) == 0 {
		return env, v.publisher
	}
	subject := v.subjects[index]
	if subject.DeviceID == env.DeviceID {
		return env, subject
	}
	return biz.Identity{
		TenantID: env.TenantID, GatewayID: env.DeviceID, DeviceID: subject.DeviceID, ProductID: subject.ProductID,
	}, subject
}

func (v *planCheck) splitOutput(ev *biz.Event, index int32, basis biz.PlanSubject) bool {
	if ev.Backfill != (v.history || ev.ReceiveTime.Sub(ev.EventTime) > basis.LateThreshold) {
		return false
	}
	if ev.Report != nil {
		v.points++
		return ev.Report.ID != "" && v.points <= maxOutputs
	}
	v.points += len(ev.Points)
	if len(ev.Points) == 0 || v.points > maxOutputs {
		return false
	}
	if v.history {
		mask := uint64(1) << index
		if v.reported&mask != 0 {
			return false
		}
		v.reported |= mask
	}
	return validTimes(ev, v.history)
}

func validTimes(ev *biz.Event, history bool) bool {
	type key struct {
		id string
		ms int64
	}
	seen := make(map[key]struct{}, len(ev.Points))
	first := ev.Points[0].Time
	for i := range ev.Points {
		pt := &ev.Points[i]
		k := key{pt.Identifier, pt.Time.UnixMilli()}
		if _, dup := seen[k]; dup || !history && !first.Equal(pt.Time) {
			return false
		}
		seen[k] = struct{}{}
		if pt.Time.Before(first) {
			first = pt.Time
		}
	}
	return first.Equal(ev.EventTime)
}
