package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

func TestPlanWireIsCanonical(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	extra := h.d.Events[0]
	extra.Points = nil
	add := func(ev biz.Event) {
		ev.MID = idgen.Derive(h.e.MID, uint32(len(h.d.Events)))
		h.d.Events = append(h.d.Events, ev)
	}
	ev := extra
	ev.Report = &biz.Report{ID: "alarm", Level: "error", ParamsJSON: "{}"}
	add(ev)
	ev = extra
	ev.Command = &biz.CommandReply{ID: "c1", Code: 200}
	add(ev)
	ev = extra
	ev.Raw = &biz.Raw{Topic: "/Product1/meter1/user/temp", Payload: bytes.Repeat([]byte("x"), planChunkBytes)}
	add(ev)
	h.d.Method, h.d.ID, h.d.RecordDedup = "thing.property.post", "1", true
	h.d.Dropped = []string{"bad"}
	s, _ := h.open(t, h.e)
	defer s.Release()
	ctx := t.Context()
	data, err := s.encode(ctx, phaseIngress, &h.d)
	require.NoError(t, err)
	require.Greater(t, len(data), planChunkBytes)
	var standard eventv1.ProcessingPlan
	require.NoError(t, proto.Unmarshal(data, &standard))
	deterministic, err := proto.MarshalOptions{Deterministic: true}.Marshal(&standard)
	require.NoError(t, err)
	require.Equal(t, deterministic, data)
	p, err := decodePlan(data)
	require.NoError(t, err)
	require.True(t, proto.Equal(&standard, p))
	require.Len(t, p.Outputs, 4)
	d, err := s.decode(ingest.Plan{Phase: phaseIngress, Sequence: 8, Data: data, Digest: sha256.Sum256(data)}, phaseIngress)
	require.NoError(t, err)
	require.Equal(t, "alarm", d.Events[1].Report.ID)
	require.Equal(t, "c1", d.Events[2].Command.ID)
	require.Equal(t, ev.Raw.Topic, d.Events[3].Raw.Topic)
	for i, out := range p.Outputs {
		require.Same(t, &out.Body[0], &d.Events[i].Frozen.Body[0])
		ev, err := encodeDeviceEvent(&h.d.Events[i], mq.Partition(h.e.DeviceID, h.cfg.Partitions))
		require.NoError(t, err)
		require.Equal(t, ev.Data, out.Body)
		require.Equal(t, ev.Subject, out.Subject)
	}
}

func TestBatchFieldBudgetResumesSelectedPlan(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		h := newPlanFixture(t)
		h.e.Topic = "/sys/Product1/meter1/thing/batch/post"
		h.d.Method, h.d.ID = "thing.batch.post", "1"
		// 旧版已经选定的 8208 字段计划必须按原字节恢复，不能再按新上限判定。
		raw := "[" + strings.Repeat("0,", 511) + "0]"
		ev := &h.d.Events[0]
		ev.Points = make([]biz.Point, 16)
		for i := range ev.Points {
			ev.Points[i] = biz.Point{
				Identifier: "a" + strconv.Itoa(i), Value: tsl.Value{Type: tsl.TypeArray, JSON: []byte(raw)},
				Time: ev.ReceiveTime, RuleEligible: true,
			}
		}
		s, _ := h.open(t, h.e)
		first, err := s.Select(t.Context(), h.d, false)
		require.NoError(t, err)
		require.NotNil(t, first)
		require.Len(t, first.Events, 1)
		require.NotNil(t, first.Events[0].Frozen)
		want := bytes.Clone(first.Events[0].Frozen.Body)
		s.Release()
		reader, got := h.open(t, h.e)
		defer reader.Release()
		require.NotNil(t, got)
		require.Equal(t, h.d.Code, got.Code)
		require.Equal(t, h.d.ReplyCode, got.ReplyCode)
		require.Len(t, got.Events, 1)
		require.NotNil(t, got.Events[0].Frozen)
		require.Equal(t, want, got.Events[0].Frozen.Body)
		var body eventv1.DeviceEvent
		require.NoError(t, proto.Unmarshal(want, &body))
		points := body.GetProperty().GetPoints()
		require.Len(t, points, 16)
		for i, point := range points {
			require.Equal(t, "a"+strconv.Itoa(i), point.GetPropertyId())
			require.Equal(t, raw, point.GetValue().GetJsonValue())
		}
	})
}

func TestPropertyFieldBudgetPlans(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		// 旧版已选定的 8208 字段 property/post 计划按原字节恢复。
		h := newPlanFixture(t)
		h.e.Topic = "/sys/Product1/meter1/thing/property/post"
		h.d.Method, h.d.ID = "thing.property.post", "1"
		raw := "[" + strings.Repeat("0,", 511) + "0]"
		ev := &h.d.Events[0]
		ev.Points = make([]biz.Point, 16)
		for i := range ev.Points {
			ev.Points[i] = biz.Point{
				Identifier: "a" + strconv.Itoa(i), Value: tsl.Value{Type: tsl.TypeArray, JSON: []byte(raw)},
				Time: ev.ReceiveTime, RuleEligible: true,
			}
		}
		s, _ := h.open(t, h.e)
		first, err := s.Select(t.Context(), h.d, false)
		require.NoError(t, err)
		require.Len(t, first.Events, 1)
		want := bytes.Clone(first.Events[0].Frozen.Body)
		s.Release()
		reader, got := h.open(t, h.e)
		require.NotNil(t, got)
		require.Equal(t, want, got.Events[0].Frozen.Body)
		reader.Release()

		// 新版 property/get_reply 超限时保留 REPLY、记 413 与丢弃计数，无设备应答。
		h2 := newPlanFixture(t)
		h2.e.Topic = "/sys/Product1/meter1/thing/property/get_reply"
		replyEvent := h2.d.Events[0]
		replyEvent.Points = nil
		replyEvent.Command = &biz.CommandReply{
			ID: "cmd-1", CommandMID: "cmd-1", Method: "thing.property.get", Code: 200, Message: "ok", DataJSON: "{}",
		}
		h2.d.Method, h2.d.ID = "thing.property.get", "cmd-1"
		h2.d.Code, h2.d.ReplyCode, h2.d.Reason = alink.CodeTooLarge, alink.CodeTooLarge, "too_large"
		h2.d.Dropped, h2.d.DroppedProperties = nil, 16
		h2.d.RecordDedup = true
		h2.d.Reply = biz.Reply{}
		h2.d.Events = []biz.Event{replyEvent}
		s2, _ := h2.open(t, h2.e)
		sel, err := s2.Select(t.Context(), h2.d, false)
		require.NoError(t, err)
		require.Equal(t, alink.CodeTooLarge, sel.Code)
		require.Equal(t, "too_large", sel.Reason)
		require.Equal(t, 16, sel.DroppedProperties)
		require.Len(t, sel.Events, 1)
		require.NotNil(t, sel.Events[0].Command)
		s2.Release()
		r2, got2 := h2.open(t, h2.e)
		defer r2.Release()
		require.NotNil(t, got2)
		require.Equal(t, alink.CodeTooLarge, got2.Code)
		require.Equal(t, alink.CodeTooLarge, got2.ReplyCode)
		require.Equal(t, "too_large", got2.Reason)
		require.Equal(t, 16, got2.DroppedProperties)
		require.Empty(t, got2.Reply.Payload)
		require.Len(t, got2.Events, 1)
		require.Equal(t, "cmd-1", got2.Events[0].Command.ID)
	})
}

func TestInvalidCandidateNeverSelected(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	s, _ := h.open(t, h.e)
	defer s.Release()
	for _, bad := range []func(*biz.Decision){
		func(d *biz.Decision) { d.Kind = biz.Finished },
		func(d *biz.Decision) { d.Events = make([]biz.Event, maxOutputs+1) },
		func(d *biz.Decision) { d.MaxEventSeq = make([]int64, h.cfg.Partitions+1) },
		func(d *biz.Decision) { d.Kind = biz.Transfer },
		func(d *biz.Decision) { d.Pool = "p0" },
		func(d *biz.Decision) { d.Duplicate = true },
		func(d *biz.Decision) { d.Code = 0 },
		func(d *biz.Decision) { d.Config.LateThreshold = 30 * time.Second },
		func(d *biz.Decision) { d.Events[0].DeviceID = idgen.New() },
		func(d *biz.Decision) { d.Events[0].MID = idgen.New() },
		func(d *biz.Decision) { d.Events[0].Points[0].RuleEligible = false },
		func(d *biz.Decision) { d.Events[0].Source.Sequence++ },
		func(d *biz.Decision) { d.Events[0].Points = nil },
		func(d *biz.Decision) { d.EncodeReply = true },
		func(d *biz.Decision) { d.Reply = biz.Reply{Topic: "/sys/other", Payload: []byte("bad")} },
		func(d *biz.Decision) {
			d.Events[0].Points = nil
			d.Events[0].Raw = &biz.Raw{Payload: make([]byte, 1<<20)}
		},
	} {
		d := h.d
		event := h.d.Events[0]
		event.Points = append([]biz.Point(nil), event.Points...)
		d.Events = []biz.Event{event}
		bad(&d)
		_, err := s.Select(t.Context(), d, false)
		require.ErrorIs(t, err, biz.ErrEventInvalid)
		require.Empty(t, h.mem.selected)
	}
}

func (s *planSession) encode(ctx context.Context, phase string, d *biz.Decision) ([]byte, error) {
	p, _, err := s.prepare(ctx, phase, d)
	return p.Data, err
}

func planFor(t testing.TB, s *planSession, d *biz.Decision) ingest.Plan {
	t.Helper()
	data, err := s.encode(t.Context(), phaseIngress, d)
	require.NoError(t, err)
	return ingest.Plan{Sequence: s.env.Delivery.Sequence, Phase: phaseIngress, Data: data, Digest: sha256.Sum256(data)}
}

func BenchmarkSinglePlan(b *testing.B) {
	h := newPlanFixture(b)
	s, _ := h.open(b, h.e)
	defer s.Release()
	p := planFor(b, s, &h.d)
	b.ReportAllocs()
	b.SetBytes(int64(len(p.Data)))
	for b.Loop() {
		if _, err := s.decode(p, phaseIngress); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCorruptSelectedPlan(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	s, _ := h.open(t, h.e)
	defer s.Release()
	valid := planFor(t, s, &h.d)
	for _, bad := range []func(p *eventv1.ProcessingPlan){
		func(p *eventv1.ProcessingPlan) { p.FormatVersion = 2 },
		func(p *eventv1.ProcessingPlan) { p.SourcePartition = nil },
		func(p *eventv1.ProcessingPlan) { p.SourceSeq++ },
		func(p *eventv1.ProcessingPlan) { p.SourceEpoch = idgen.NewString() },
		func(p *eventv1.ProcessingPlan) { p.TenantId = idgen.NewString() },
		func(p *eventv1.ProcessingPlan) { p.ProductId = idgen.NewString() },
		func(p *eventv1.ProcessingPlan) { p.EnvelopeDigest[0]++ },
		func(p *eventv1.ProcessingPlan) { p.PredecessorDigest = []byte{1} },
		func(p *eventv1.ProcessingPlan) { p.Outputs[0].Digest[1]++ },
		func(p *eventv1.ProcessingPlan) { p.Outputs[0].Subject = "iot.evt.0.invalid" },
		func(p *eventv1.ProcessingPlan) { p.Outputs[0].Headers[mq.HeaderTenant] = idgen.NewString() },
		func(p *eventv1.ProcessingPlan) { p.Outputs[0].Headers["Iot-Unknown"] = "bad" },
		func(p *eventv1.ProcessingPlan) { p.Outputs[0].Headers[mq.HeaderTracestate] = "s=x\n" },
		func(p *eventv1.ProcessingPlan) { p.LateThreshold = durationpb.New(8 * 24 * time.Hour) },
		func(p *eventv1.ProcessingPlan) { p.MaxEventSeq = []int64{0, 1} },
		func(p *eventv1.ProcessingPlan) { p.Disposition = eventv1.ProcessingPlan_DISPOSITION_SIMULATED },
		func(p *eventv1.ProcessingPlan) { p.ScriptPool = "unknown" },
		func(p *eventv1.ProcessingPlan) { p.ModelVersion = 9 },
		func(p *eventv1.ProcessingPlan) { p.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 1}) },
	} {
		p, err := decodePlan(valid.Data)
		require.NoError(t, err)
		bad(p)
		raw, err := proto.Marshal(p)
		require.NoError(t, err)
		plan := valid
		plan.Data, plan.Digest = raw, sha256.Sum256(raw)
		_, err = s.decode(plan, phaseIngress)
		require.ErrorIs(t, err, ingest.ErrCorrupt)
	}
	valid.Digest[0]++
	_, err := s.decode(valid, phaseIngress)
	require.ErrorIs(t, err, ingest.ErrCorrupt)
}

func TestCorruptFrozenEvent(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	s, _ := h.open(t, h.e)
	defer s.Release()
	plan := planFor(t, s, &h.d)
	p, err := decodePlan(plan.Data)
	require.NoError(t, err)
	for _, change := range []func(*eventv1.DeviceEvent){
		func(ev *eventv1.DeviceEvent) { ev.Mid = idgen.NewString() },
		func(ev *eventv1.DeviceEvent) { ev.Simulated = true },
		func(ev *eventv1.DeviceEvent) { ev.Hop = 1 },
		func(ev *eventv1.DeviceEvent) { ev.ReceiveTime = nil },
		func(ev *eventv1.DeviceEvent) { ev.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS },
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().SourcePartition = nil },
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().SourceSeq++ },
		func(ev *eventv1.DeviceEvent) {
			ev.Backfill = true
			ev.GetProperty().Points[0].RuleEligible = new(false)
		},
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().ProtoReflect().SetUnknown([]byte{0x98, 0x06, 1}) },
		func(ev *eventv1.DeviceEvent) {
			ev.GetProperty().Points[0].ProtoReflect().SetUnknown([]byte{0x98, 0x06, 1})
		},
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().Points[0].RuleEligible = nil },
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().Points[0].RuleEligible = new(false) },
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().Points[0].Value = nil },
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().Points[0].SampleTime = nil },
		func(ev *eventv1.DeviceEvent) { ev.GetProperty().Points = nil },
	} {
		out := proto.CloneOf(p.Outputs[0])
		body := new(eventv1.DeviceEvent)
		require.NoError(t, proto.Unmarshal(out.Body, body))
		change(body)
		out.Body, err = proto.Marshal(body)
		require.NoError(t, err)
		sum := sha256.Sum256(out.Body)
		out.Digest = sum[:]
		check, err := s.checkPlan(p, phaseIngress)
		require.NoError(t, err)
		_, err = s.readEvent(out, 0, &check)
		require.ErrorIs(t, err, ingest.ErrCorrupt)
	}
}

func TestSourcePresence(t *testing.T) {
	t.Parallel()
	h := newPlanFixture(t)
	ev := h.d.Events[0]
	p, err := properties(&ev)
	require.NoError(t, err)
	require.Equal(t, new(uint32(0)), p.Property.SourcePartition)
	require.Equal(t, new(true), p.Property.Points[0].RuleEligible)
	require.Equal(t, new(false), p.Property.Points[1].RuleEligible)
	ev.Source.Partition = -1
	_, err = properties(&ev)
	require.ErrorIs(t, err, biz.ErrEventInvalid)
	ev.Source = biz.SourcePosition{}
	p, err = properties(&ev)
	require.NoError(t, err)
	require.Nil(t, p.Property.SourcePartition)
	require.Nil(t, p.Property.Points[0].RuleEligible)
	require.Nil(t, p.Property.Points[1].RuleEligible)
}

func FuzzProcessingPlan(f *testing.F) {
	for _, history := range []bool{true, false} {
		h := splitFixture(f, history)
		s, _ := h.open(f, h.e)
		f.Add(planFor(f, s, &h.d).Data)
		s.Release()
	}
	marker := protowire.AppendTag(nil, subjectsField, protowire.BytesType)
	f.Add(bytes.Repeat(protowire.AppendBytes(marker, nil), maxSubjects+1))
	f.Add([]byte{0x08, 0x01})
	f.Add([]byte{0x82, 0x01, 0x03, 0x1a, 1, 7})
	f.Add([]byte{0x82, 0x01, 0x06, 0x1a, 1, 7, 0x1a, 1, 8})
	f.Add([]byte{0x82, 0x01, 0x01, 0x1f})
	f.Add(protowire.AppendTag(nil, outputsField, protowire.VarintType))
	f.Add(bytes.Repeat([]byte{0x82, 0x01, 0}, maxOutputs+1))
	f.Add([]byte{0xff})
	f.Fuzz(func(t *testing.T, raw []byte) {
		p, err := decodePlan(raw)
		if err != nil {
			require.ErrorIs(t, err, ingest.ErrCorrupt)
			return
		}
		decoded := new(eventv1.ProcessingPlan)
		require.NoError(t, proto.Unmarshal(raw, decoded))
		require.True(t, proto.Equal(p, decoded))
	})
}
