package data

import (
	"crypto/sha256"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func splitFixture(t testing.TB, history bool) *ingestFixture {
	t.Helper()
	h := newPlanFixture(t)
	h.e.ProductKey, h.e.DeviceName = "Product1", "meter1"
	h.e.Topic = "/sys/Product1/meter1/thing/pack/post"
	if history {
		h.e.Topic = "/sys/Product1/meter1/thing/history/post"
	}
	h.d = h.splitDecision(history)
	return h
}

// 子设备与发布者使用不同版本及阈值。相同的两分钟前采样对发布者迟到，对子设备可用。
func (h *ingestFixture) splitDecision(history bool) biz.Decision {
	d := h.d
	pub := biz.PlanSubject{
		DeviceID: h.e.DeviceID, ProductID: h.e.ProductID, ProductRevision: d.Config.Revision,
		ModelVersion: d.Config.ModelVersion, LateThreshold: d.Config.LateThreshold,
	}
	child := biz.PlanSubject{
		DeviceID: idgen.New(), ProductID: idgen.New(), ProductRevision: 9, ModelVersion: 7, LateThreshold: 3 * time.Minute,
	}
	for mq.Partition(child.DeviceID, 2) != 1 {
		child.DeviceID = idgen.New()
	}
	d.Subjects = []biz.PlanSubject{pub, child}
	at := h.e.ReceiveTime.Add(-2 * time.Minute)
	first := h.d.Events[0].Points[0]
	first.Time, first.RuleEligible = at, false
	own := biz.Event{
		Identity: h.e.Identity, MID: h.e.MID, ReceiveTime: h.e.ReceiveTime, EventTime: at, Backfill: true,
		ModelVersion: pub.ModelVersion, Source: h.e.Delivery.SourcePosition, Points: []biz.Point{first},
	}
	sub := own
	sub.Identity = biz.Identity{
		TenantID: h.e.TenantID, ProductID: child.ProductID, DeviceID: child.DeviceID, GatewayID: h.e.DeviceID,
	}
	sub.ModelVersion, sub.Backfill, sub.MID = child.ModelVersion, history, idgen.Derive(own.MID, 1)
	sub.Points = []biz.Point{first, first}
	if history {
		sub.Points[0].Time = h.e.ReceiveTime
	} else {
		sub.Points[0].RuleEligible, sub.Points[1].RuleEligible = true, true
		sub.Points[1].Identifier = "voltage"
	}
	event := sub
	event.MID, event.Points = idgen.Derive(own.MID, 2), nil
	event.Report = &biz.Report{ID: "alarm", Level: "info", ParamsJSON: "{}"}
	d.Events = []biz.Event{own, sub, event}
	return d
}

func TestSplitPlans(t *testing.T) {
	t.Parallel()
	for _, history := range []bool{false, true} {
		h := splitFixture(t, history)
		s, _ := h.open(t, h.e)
		plan := planFor(t, s, &h.d)
		wire, err := decodePlan(plan.Data)
		require.NoError(t, err)
		require.EqualValues(t, 2, wire.FormatVersion)
		require.Len(t, wire.Subjects, 2)
		canonical, err := proto.MarshalOptions{Deterministic: true}.Marshal(wire)
		require.NoError(t, err)
		require.Equal(t, canonical, plan.Data)
		got, err := s.decode(plan, phaseIngress)
		require.NoError(t, err)
		require.Equal(t, h.d.Subjects, got.Subjects)
		require.Len(t, got.Events, 3)
		for i := range got.Events {
			e := &got.Events[i]
			require.EqualValues(t, min(i, 1), wire.Outputs[i].SubjectIndex)
			require.Equal(t, h.d.Events[i].Identity, e.Identity)
			require.Equal(t, idgen.Derive(h.e.MID, uint32(i)), e.MID)
			require.Equal(t, h.e.Delivery.SourcePosition, e.Source)
			require.Equal(t, history || i == 0, e.Backfill)
			require.Same(t, &wire.Outputs[i].Body[0], &e.Frozen.Body[0])
		}
		require.Equal(t, mq.EventSubject(1, "prop", h.e.TenantID, got.Subjects[1].ProductID), got.Events[1].Frozen.Subject)
		require.EqualValues(t, 7, got.Events[1].ModelVersion)
		require.Equal(t, !history, got.Events[1].Points[1].RuleEligible)
		s.Release()
	}
}

func TestRejectedSubjects(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*ingestFixture){
		"V2 ordinary":    func(h *ingestFixture) { h.e.Topic = "/sys/Product1/meter1/thing/event/property/post" },
		"V2 simulated":   func(h *ingestFixture) { h.e.Simulated = true },
		"V2 non-publish": func(h *ingestFixture) { h.e.Kind, h.e.Epoch = biz.Connect, 1 },
		"V2 no outputs":  func(h *ingestFixture) { h.d.Events = nil },
		"V2 rejected": func(h *ingestFixture) {
			h.d.Code, h.d.ReplyCode = alink.CodeTopoNotFound, alink.CodeTopoNotFound
		},
		"V2 reply status": func(h *ingestFixture) { h.d.ReplyCode = alink.CodeTooManyRequests },
		"V2 product key":  func(h *ingestFixture) { h.e.ProductKey = "Product2" },
		"V2 device name":  func(h *ingestFixture) { h.e.DeviceName = "meter2" },
		"V2 bad origin":   func(h *ingestFixture) { h.e.InvalidSource = true },
		"V2 rejected reply": func(h *ingestFixture) {
			h.d.Reply.Topic = h.e.Topic + "_reply"
			h.d.Reply.Payload = []byte(`{"id":"h1","code":429}`)
		},
		"V3 missing":   func(h *ingestFixture) { h.d.Subjects = nil },
		"V3 unknown":   func(h *ingestFixture) { h.d.Subjects = h.d.Subjects[:1] },
		"V3 order":     func(h *ingestFixture) { slices.Reverse(h.d.Subjects) },
		"V3 unused":    func(h *ingestFixture) { h.d.Events = h.d.Events[:1] },
		"V4 revision":  func(h *ingestFixture) { h.d.Subjects[0].ProductRevision++ },
		"V4 product":   func(h *ingestFixture) { h.d.Subjects[0].ProductID = idgen.New() },
		"V4 model":     func(h *ingestFixture) { h.d.Subjects[0].ModelVersion++ },
		"V4 threshold": func(h *ingestFixture) { h.d.Subjects[0].LateThreshold += time.Minute },
		"V5 proxy":     func(h *ingestFixture) { h.e.GatewayID = idgen.New() },
		"V6 mid":       func(h *ingestFixture) { h.d.Events[1].MID = idgen.New() },
		"V6 tenant":    func(h *ingestFixture) { h.d.Events[1].TenantID = idgen.New() },
		"V6 receive":   func(h *ingestFixture) { h.d.Events[1].ReceiveTime = h.d.Events[1].EventTime },
		"V7 gateway":   func(h *ingestFixture) { h.d.Events[2].GatewayID = idgen.New() },
		"V7 product":   func(h *ingestFixture) { h.d.Events[2].ProductID = h.e.ProductID },
		"V8 raw": func(h *ingestFixture) {
			h.d.Events[2].Report, h.d.Events[2].Raw = nil, &biz.Raw{Topic: "test"}
		},
		"V9 source":     func(h *ingestFixture) { h.d.Events[1].Source.Partition++ },
		"V9 model":      func(h *ingestFixture) { h.d.Events[1].ModelVersion++ },
		"V10 eligible":  func(h *ingestFixture) { h.d.Events[1].Points[0].RuleEligible = true },
		"V10 backfill":  func(h *ingestFixture) { h.d.Events[2].Backfill = false },
		"V10 latest":    func(h *ingestFixture) { h.d.Events[1].EventTime = h.e.ReceiveTime },
		"V10 duplicate": func(h *ingestFixture) { h.d.Events[1].Points[0].Time = h.d.Events[1].EventTime },
		"V10 two reports": func(h *ingestFixture) {
			h.d.Events[2].Report = nil
			h.d.Events[2].Points = h.d.Events[1].Points
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := splitFixture(t, true)
			s, _ := h.open(t, h.e)
			defer s.Release()
			change(h)
			s.env = h.e
			_, err := s.encode(t.Context(), phaseIngress, &h.d)
			require.ErrorIs(t, err, ingest.ErrCorrupt)
			_, err = s.Select(t.Context(), h.d, false)
			require.ErrorIs(t, err, biz.ErrEventInvalid)
			require.Empty(t, h.mem.selected)
		})
	}
}

func TestFrozenSubjects(t *testing.T) {
	t.Parallel()
	h := splitFixture(t, false)
	s, _ := h.open(t, h.e)
	defer s.Release()
	valid := planFor(t, s, &h.d)
	for name, mutate := range map[string]func(*eventv1.ProcessingPlan){
		"V1 subjects":     func(p *eventv1.ProcessingPlan) { p.FormatVersion = 1 },
		"V1 index":        func(p *eventv1.ProcessingPlan) { p.FormatVersion, p.Subjects = 1, nil },
		"V2 phase":        func(p *eventv1.ProcessingPlan) { p.Phase = phaseDecode },
		"V2 denied":       func(p *eventv1.ProcessingPlan) { p.Code, p.ReplyCode = 429, 429 },
		"V2 reply status": func(p *eventv1.ProcessingPlan) { p.ReplyCode = 6202 },
		"V2 rejected reply": func(p *eventv1.ProcessingPlan) {
			p.ReplyTopic = h.e.Topic + "_reply"
			p.ReplyBody = []byte(`{"id":"h1","code":6202}`)
		},
		"V2 disposition": func(p *eventv1.ProcessingPlan) { p.Disposition = eventv1.ProcessingPlan_DISPOSITION_REPLIED },
		"V3 duplicate":   func(p *eventv1.ProcessingPlan) { p.Subjects[1].DeviceId = p.Subjects[0].DeviceId },
		"V3 range":       func(p *eventv1.ProcessingPlan) { p.Outputs[1].SubjectIndex = 2 },
		"V3 negative":    func(p *eventv1.ProcessingPlan) { p.Outputs[0].SubjectIndex = -1 },
		"V3 unknown fields": func(p *eventv1.ProcessingPlan) {
			p.Subjects[0].ProtoReflect().SetUnknown([]byte{0x98, 0x06, 1})
		},
		"V3 late":           func(p *eventv1.ProcessingPlan) { p.Subjects[1].LateThreshold = durationpb.New(time.Second) },
		"V3 empty duration": func(p *eventv1.ProcessingPlan) { p.Subjects[1].LateThreshold = nil },
		"V7 reference":      func(p *eventv1.ProcessingPlan) { p.Outputs[2].SubjectIndex = 0 },
		"V8 subject":        func(p *eventv1.ProcessingPlan) { p.Outputs[1].Subject = p.Outputs[0].Subject },
		"V11 threshold":     func(p *eventv1.ProcessingPlan) { p.Subjects[1].LateThreshold = durationpb.New(time.Minute) },
	} {
		t.Run(name, func(t *testing.T) {
			p, err := decodePlan(valid.Data)
			require.NoError(t, err)
			mutate(p)
			rejectFrozen(t, s, valid, p)
		})
	}
	for name, mutate := range map[string]func(*eventv1.DeviceEvent){
		"V6 simulated":  func(e *eventv1.DeviceEvent) { e.Simulated = true },
		"V7 device":     func(e *eventv1.DeviceEvent) { e.DeviceId = h.e.DeviceID.String() },
		"V9 epoch":      func(e *eventv1.DeviceEvent) { e.GetProperty().SourceEpoch = idgen.NewString() },
		"V11 missing":   func(e *eventv1.DeviceEvent) { e.GetProperty().Points[1].RuleEligible = nil },
		"V11 duplicate": func(e *eventv1.DeviceEvent) { e.GetProperty().Points[1].PropertyId = "power" },
		"V11 mixed": func(e *eventv1.DeviceEvent) {
			e.GetProperty().Points[1].SampleTime = timestamppb.New(h.e.ReceiveTime)
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, err := decodePlan(valid.Data)
			require.NoError(t, err)
			changeBody(t, p.Outputs[1], mutate)
			rejectFrozen(t, s, valid, p)
		})
	}
}

func changeBody(t *testing.T, out *eventv1.ProcessingPlan_Output, mutate func(*eventv1.DeviceEvent)) {
	t.Helper()
	b := new(eventv1.DeviceEvent)
	require.NoError(t, proto.Unmarshal(out.Body, b))
	mutate(b)
	var err error
	out.Body, err = proto.Marshal(b)
	require.NoError(t, err)
	sum := sha256.Sum256(out.Body)
	out.Digest = sum[:]
}

func TestSplitEnvelope(t *testing.T) {
	t.Parallel()
	h := splitFixture(t, false)
	s, _ := h.open(t, h.e)
	defer s.Release()
	plan := planFor(t, s, &h.d)
	for _, name := range []string{"product key", "device name", "invalid source", "proxy pack"} {
		t.Run(name, func(t *testing.T) {
			s.env = h.e
			p, err := decodePlan(plan.Data)
			require.NoError(t, err)
			switch name {
			case "product key":
				s.env.ProductKey = "Product2"
			case "device name":
				s.env.DeviceName = "meter2"
			case "invalid source":
				s.env.InvalidSource = true
			case "proxy pack":
				s.env.GatewayID = idgen.New()
				changeBody(t, p.Outputs[0], func(e *eventv1.DeviceEvent) { e.GatewayId = s.env.GatewayID.String() })
			}
			rejectFrozen(t, s, plan, p)
		})
	}
	s.env = h.e
	h.d.Events[1].Points[1].Identifier = h.d.Events[1].Points[0].Identifier
	_, err := s.encode(t.Context(), phaseIngress, &h.d)
	require.ErrorIs(t, err, ingest.ErrCorrupt, "V11")
	h.d.Events[1].Points[1].Identifier = "voltage"
	s.env.GatewayID = idgen.New()
	h.d.Events[0].GatewayID = s.env.GatewayID
	_, err = s.encode(t.Context(), phaseIngress, &h.d)
	require.ErrorIs(t, err, ingest.ErrCorrupt, "V2 代理打包")
}

func rejectFrozen(t *testing.T, s *planSession, selected ingest.Plan, p *eventv1.ProcessingPlan) {
	t.Helper()
	var err error
	selected.Data, err = proto.Marshal(p)
	require.NoError(t, err)
	selected.Digest = sha256.Sum256(selected.Data)
	got, err := s.decode(selected, phaseIngress)
	require.ErrorIs(t, err, ingest.ErrCorrupt)
	require.Nil(t, got)
}

func TestSplitPointBudget(t *testing.T) {
	t.Parallel()
	h := splitFixture(t, true)
	s, _ := h.open(t, h.e)
	defer s.Release()
	sub := &h.d.Events[1]
	for i := 1; i <= 496; i++ {
		p := sub.Points[1]
		p.Time = p.Time.Add(time.Duration(i) * time.Millisecond)
		sub.Points = append(sub.Points, p)
	}
	plan := planFor(t, s, &h.d)
	got, err := s.decode(plan, phaseIngress)
	require.NoError(t, err)
	require.Len(t, got.Events[1].Points, 498)
	for _, name := range []string{"V10 eligible", "V12 total"} {
		t.Run(name, func(t *testing.T) {
			p, err := decodePlan(plan.Data)
			require.NoError(t, err)
			changeBody(t, p.Outputs[1], func(e *eventv1.DeviceEvent) {
				props := e.GetProperty()
				if name == "V10 eligible" {
					props.Points[0].RuleEligible = new(true)
					return
				}
				extra := proto.CloneOf(props.Points[1])
				extra.SampleTime = timestamppb.New(extra.SampleTime.AsTime().Add(time.Second))
				props.Points = append(props.Points, extra)
			})
			rejectFrozen(t, s, plan, p)
		})
	}
	// V12 只多一个采样，属性与事件合计 501 个点。
	point := sub.Points[1]
	point.Time = point.Time.Add(time.Second)
	sub.Points = append(sub.Points, point)
	_, err = s.encode(t.Context(), phaseIngress, &h.d)
	require.ErrorIs(t, err, ingest.ErrCorrupt)
}

func (h *ingestFixture) growSubjects(total int) {
	for len(h.d.Subjects) < total {
		x := h.d.Subjects[1]
		x.DeviceID, x.ProductID = idgen.New(), idgen.New()
		ev := h.d.Events[2]
		ev.DeviceID, ev.ProductID = x.DeviceID, x.ProductID
		ev.MID = idgen.Derive(h.e.MID, uint32(len(h.d.Events)))
		h.d.Subjects = append(h.d.Subjects, x)
		h.d.Events = append(h.d.Events, ev)
	}
}

func TestSubjectCapacity(t *testing.T) {
	t.Parallel()
	h := splitFixture(t, false)
	s, _ := h.open(t, h.e)
	defer s.Release()
	h.growSubjects(51)
	selected := planFor(t, s, &h.d)
	p, err := decodePlan(selected.Data)
	require.NoError(t, err)
	require.EqualValues(t, 50, p.Outputs[len(p.Outputs)-1].SubjectIndex)
	p.Outputs = nil
	require.Greater(t, proto.Size(p), 4096)
	require.LessOrEqual(t, proto.Size(p), 12288)
	got, err := s.decode(selected, phaseIngress)
	require.NoError(t, err)
	require.Equal(t, h.d.Subjects, got.Subjects)
	h.growSubjects(52)
	_, err = s.encode(t.Context(), phaseIngress, &h.d)
	require.ErrorIs(t, err, ingest.ErrCorrupt)
	// 51 个身份中必须包含发布者，且只能是打包上报。
	h.d.Events = h.d.Events[1:]
	h.d.Subjects = h.d.Subjects[1:]
	for i := range h.d.Events {
		h.d.Events[i].MID = idgen.Derive(h.e.MID, uint32(i))
	}
	_, err = s.encode(t.Context(), phaseIngress, &h.d)
	require.ErrorIs(t, err, ingest.ErrCorrupt, "51 个子设备")
}

func TestHistorySubjectLimit(t *testing.T) {
	t.Parallel()
	h := splitFixture(t, true)
	s, _ := h.open(t, h.e)
	defer s.Release()
	h.growSubjects(50)
	_, err := s.encode(t.Context(), phaseIngress, &h.d)
	require.NoError(t, err)
	h.growSubjects(51)
	_, err = s.encode(t.Context(), phaseIngress, &h.d)
	require.ErrorIs(t, err, ingest.ErrCorrupt)
}

func TestProxyHistoryAndRefusal(t *testing.T) {
	t.Parallel()
	h := splitFixture(t, true)
	h.e.GatewayID = idgen.New()
	h.d.Subjects = h.d.Subjects[:1]
	h.d.Events = h.d.Events[:1]
	h.d.Events[0].GatewayID = h.e.GatewayID
	s, _ := h.open(t, h.e)
	defer s.Release()
	d, err := s.decode(planFor(t, s, &h.d), phaseIngress)
	require.NoError(t, err)
	require.Equal(t, h.e.GatewayID, d.Events[0].GatewayID)
	h.d.Subjects, h.d.Events, h.d.Code = nil, nil, 501
	p, err := decodePlan(planFor(t, s, &h.d).Data)
	require.NoError(t, err)
	require.EqualValues(t, 1, p.FormatVersion)
	require.Empty(t, p.Subjects)
}
