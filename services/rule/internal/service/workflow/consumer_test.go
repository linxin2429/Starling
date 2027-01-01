package workflow

import (
	"context"
	"crypto/sha256"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	alarmv1 "github.com/linxin2429/Starling/api/gen/go/iot/alarm/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/topic"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type capture struct {
	in       wf.Input
	feedback wf.Feedback
	proof    wf.TimerProof
}

func (c *capture) Process(_ context.Context, in wf.Input) (wf.CommitResult, error) {
	c.in = in
	return wf.CommitResult{}, nil
}
func (c *capture) AcceptChange(_ context.Context, in wf.Input) error     { c.in = in; return nil }
func (c *capture) Receive(_ context.Context, f wf.Feedback) error        { c.feedback = f; return nil }
func (c *capture) ObserveTimer(_ context.Context, p wf.TimerProof) error { c.proof = p; return nil }

func uid() string                   { return idgen.New().String() }
func now() time.Time                { return time.Date(2026, time.December, 13, 12, 10, 23, 0, time.UTC) }
func stamp() *timestamppb.Timestamp { return timestamppb.New(now()) }

func delivery(t *testing.T, source string, event mq.Event, replay bool) *mq.Delivery {
	t.Helper()
	b := mq.NewBuilder(source, clock.NewFake(now()), idgen.V7{})
	m, err := b.Build(t.Context(), &event)
	require.NoError(t, err)
	if replay {
		m, err = mq.ReplayMessage(m, 1)
		require.NoError(t, err)
	}
	return &mq.Delivery{Message: mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data}}
}

func propertyEvent() mq.Event {
	m, tenant, device, product := idgen.New(), idgen.New(), idgen.New(), idgen.New()
	value := &eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: `[{"temp":3}]`}}
	p := &eventv1.PropertyReport{
		ThingModelVersion: 2, SourceEpoch: uid(), SourcePartition: new(uint32(0)), SourceSeq: 1,
		Points: []*eventv1.PropertyPoint{{
			PropertyId: "sensor", Value: value, SampleTime: stamp(),
			RuleEligible: new(true),
		}},
	}
	return mq.Event{
		ID: m, Tenant: tenant, Time: now(), Type: mq.CETypePropertyReported,
		Subject: mq.EventSubject(mq.Partition(device, 8), mq.EventTypeProp, tenant, product),
		Payload: &eventv1.DeviceEvent{
			Mid: m.String(), TenantId: tenant.String(), DeviceId: device.String(),
			ProductId: product.String(),
			EventTime: stamp(), ReceiveTime: stamp(), Type: eventv1.DeviceEventType_DEVICE_EVENT_TYPE_PROPERTY,
			Payload: &eventv1.DeviceEvent_Property{Property: p},
		},
	}
}

func TestSecurityConsumerFilters(t *testing.T) {
	for _, spec := range (&Ingress{Partitions: 1}).Specs() {
		if spec.Durable != "rule-security" {
			continue
		}
		require.Equal(t, []string{mq.StreamDomain}, spec.Streams)
		require.ElementsMatch(t, []string{
			"dom.iam.security.sampled", "dom.device.security.sampled",
			"dom.pki.security.sampled", "dom.data.security.sampled",
		}, spec.FilterSubjects)
		return
	}
	t.Fatal("未登记 rule-security")
}

// 丢失的上报只有身份全部核对一致才归到设备，否则按整个分区登记。正文有误但身份可信时仍能归到设备。
func TestLostOwner(t *testing.T) {
	s := &Ingress{Partitions: 8}
	event := propertyEvent()
	msg := event.Payload.(*eventv1.DeviceEvent)
	device := uuid.MustParse(msg.GetDeviceId())
	p := mq.Partition(device, 8)
	stream := mq.EventsStreamNames(8)[p]
	want := wf.SourceOwner{TenantID: msg.GetTenantId(), DeviceID: msg.GetDeviceId()}
	require.Equal(t, want, s.owner(&delivery(t, "processor", event, false).Message, stream))
	msg.GetProperty().Points = nil
	require.Equal(t, want, s.owner(&delivery(t, "processor", event, false).Message, stream), "正文不合法不影响身份")

	unknown := func(name string, d *mq.Delivery, stream string) {
		t.Helper()
		require.Zero(t, s.owner(&d.Message, stream), name)
	}
	unknown("来源不是处理器", delivery(t, "device", event, false), stream)
	unknown("来自其他分区", delivery(t, "processor", event, false), mq.EventsStreamNames(8)[(p+1)%8])
	broken := delivery(t, "processor", event, false)
	broken.Data = []byte{0xff}
	unknown("无法解码", broken, stream)
	other := delivery(t, "processor", event, false)
	other.Header[mq.HeaderTenant] = []string{uid()}
	unknown("租户与消息头不一致", other, stream)
	typed := delivery(t, "processor", event, false)
	typed.Header[mq.HeaderType] = []string{"iot.device.unknown.v1"}
	unknown("不认识的类型", typed, stream)

	// 消费者登记位置时带上丢失上报的设备，处理成功的不带。
	good, bad := propertyEvent(), propertyEvent()
	lost := bad.Payload.(*eventv1.DeviceEvent)
	journal := &sourceLog{}
	s.Intake = &Intake{Clock: clock.NewFake(now()), Journal: journal, Logger: slog.New(slog.DiscardHandler)}
	s.Engine = &frameEngine{device: map[uuid.UUID]func() error{
		uuid.MustParse(lost.GetDeviceId()): func() error { return re.ErrInvalid },
	}}
	spec := s.Specs()[0]
	s.Intake.Bind(spec, &fakePull{})
	s.Intake.gates[spec.Durable].refresh(now(), false)
	out := spec.BatchHandler(t.Context(), []*mq.Delivery{
		delivery(t, "processor", good, false), delivery(t, "processor", bad, false), delivery(t, "device", good, false),
	})
	require.NoError(t, out[0])
	require.True(t, mq.IsPermanent(out[1]))
	require.Equal(t, []wf.SourceReceipt{
		{}, {Lost: true, Owner: wf.SourceOwner{TenantID: lost.GetTenantId(), DeviceID: lost.GetDeviceId()}}, {Lost: true},
	}, journal.receipts)

	// 死信重放再次失败不是新的丢失，不论认不认得出设备，都只推进位置。
	journal.receipts = nil
	again := []*mq.Delivery{delivery(t, "processor", bad, false), delivery(t, "device", good, false)}
	for _, d := range again {
		d.Header.Set(mq.HeaderReplay, "1")
		d.Header.Set(mq.HeaderMsgID, d.ID()+"-r1")
	}
	out = spec.BatchHandler(t.Context(), again)
	require.True(t, mq.IsPermanent(out[0]))
	require.True(t, mq.IsPermanent(out[1]))
	require.Equal(t, []wf.SourceReceipt{{}, {}}, journal.receipts)
}

func TestDeviceBatch(t *testing.T) {
	c := &capture{}
	s := &Ingress{Engine: c, Partitions: 8}
	specs := s.Specs()
	require.Len(t, specs, 5)
	ctx := t.Context()
	d := delivery(t, "processor", propertyEvent(), true)
	bad := delivery(t, "device", propertyEvent(), false)
	malformed := delivery(t, "processor", propertyEvent(), false)
	malformed.Data = []byte{0xff}
	empty := delivery(t, "processor", propertyEvent(), false)
	empty.Header.Set(mq.HeaderType, "iot.future.unsupported.v1")
	wrong := delivery(t, "processor", propertyEvent(), false)
	wrong.Subject = d.Subject
	errs := specs[0].BatchHandler(ctx, []*mq.Delivery{d, bad, malformed, empty, wrong})
	require.Len(t, errs, 5)
	require.NoError(t, errs[0])
	require.Error(t, errs[1])
	require.Error(t, errs[2])
	require.NoError(t, errs[3])
	require.Error(t, errs[4])
	require.True(t, c.in.Redelivered)
	require.Equal(t, d.ID(), c.in.Envelope.MID)
	field := c.in.Envelope.Fields["sensor[0].temp"]
	require.True(t, field.Eligible)
	require.Equal(t, int64(3), field.Value.Int)
	require.Equal(t, int64(2), field.ModelVersion)
}

func TestHistoryReport(t *testing.T) {
	c := &capture{}
	s := &Ingress{Engine: c, Partitions: 8}
	e := propertyEvent()
	m := e.Payload.(*eventv1.DeviceEvent)
	m.Backfill = true
	p := m.GetProperty()
	p.Points[0].RuleEligible = new(false)
	handle := func() error { return classified(s.device(t.Context(), delivery(t, "processor", e, false))) }
	require.NoError(t, handle())
	require.Equal(t, e.ID.String(), c.in.Envelope.MID)
	require.Empty(t, c.in.Envelope.RootMID)
	point := proto.CloneOf(p.Points[0])
	point.SampleTime = timestamppb.New(now().Add(-time.Millisecond))
	p.Points = append(p.Points, point)
	require.NoError(t, handle())
	require.Len(t, c.in.ExtraSamples, 2)
	values := make(map[string]re.Value)
	for _, sample := range c.in.ExtraSamples {
		values[sample.Path] = sample.Reading.Value
		require.Equal(t, point.GetSampleTime().AsTime(), sample.Reading.SampleTime)
		require.False(t, sample.Reading.Eligible)
		require.True(t, sample.Reading.Proven)
	}
	require.Equal(t, map[string]re.Value{"sensor": {}, "sensor[0].temp": {Type: re.Int, Int: 3}}, values)
	point.Value = &eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: `[{"humidity":50}]`}}
	require.NoError(t, handle())
	require.Len(t, c.in.ExtraSamples, 1)
	require.Equal(t, int64(50), c.in.Envelope.Fields["sensor[0].humidity"].Value.Int)
	require.Equal(t, point.GetSampleTime().AsTime(), c.in.Envelope.Fields["sensor[0].humidity"].SampleTime)
	m.Backfill = false
	require.True(t, mq.IsPermanent(handle()))
	m.Backfill = true
	p.Points = append(p.Points, point)
	require.True(t, mq.IsPermanent(handle()))
	p.Points[2] = proto.CloneOf(point)
	p.Points[2].SampleTime = stamp()
	require.True(t, mq.IsPermanent(handle()))
	p.Points[2].SampleTime = timestamppb.New(now().Add(time.Nanosecond))
	require.True(t, mq.IsPermanent(handle()))
	p.Points[2].SampleTime = timestamppb.New(point.GetSampleTime().AsTime().Add(time.Nanosecond))
	require.True(t, mq.IsPermanent(handle()))
	p.Points[2].SampleTime = timestamppb.New(now().Add(-2 * time.Millisecond))
	p.Points[2].Value = &eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: "{"}}
	require.True(t, mq.IsPermanent(handle()))
	p.Points = p.Points[2:]
	require.True(t, mq.IsPermanent(handle()))
	p.Points[0].PropertyId = "sensor.field"
	require.Error(t, properties(new(wf.Input), p))
}

func TestHistoryEligibility(t *testing.T) {
	for _, eligible := range []*bool{new(true), nil} {
		for i := range 2 {
			ev := propertyEvent().Payload.(*eventv1.DeviceEvent)
			ev.Backfill = true
			p := ev.GetProperty()
			p.Points[0].RuleEligible = new(false)
			next := proto.CloneOf(p.Points[0])
			next.SampleTime = timestamppb.New(now().Add(-time.Second))
			p.Points = append(p.Points, next)
			p.Points[i].RuleEligible = eligible
			in := wf.Input{Envelope: re.Envelope{Backfill: true}}
			require.Error(t, properties(&in, p), "第 %d 个点缺少补传资格证据或与补传冲突", i)
		}
	}
}

func TestHistoryFieldBudget(t *testing.T) {
	p := propertyEvent().Payload.(*eventv1.DeviceEvent).GetProperty()
	p.Points = nil
	body := "[" + strings.Repeat("0,", 511) + "0]"
	for i := range 17 {
		p.Points = append(p.Points, &eventv1.PropertyPoint{
			PropertyId: "sensor" + strconv.Itoa(i%16), RuleEligible: new(false),
			SampleTime: timestamppb.New(now().Add(-time.Duration(i) * time.Second)),
			Value:      &eventv1.PropertyValue{Value: &eventv1.PropertyValue_JsonValue{JsonValue: body}},
		})
	}
	history := func() *wf.Input { return &wf.Input{Envelope: re.Envelope{Backfill: true}} }
	in := history()
	require.NoError(t, properties(in, p))
	require.Len(t, in.Envelope.Fields, 16*513)
	require.Len(t, in.ExtraSamples, 513)
	for _, pt := range p.Points[:16] {
		pt.SampleTime = stamp()
	}
	require.Error(t, properties(history(), p), "单组仍受字段上限约束")
	p.Points = p.Points[:16]
	require.Error(t, properties(history(), p), "单采样仍受字段上限约束")
	// 16 个根属性加上 15 × 512 + 496 个数组元素，恰好等于设备协议的单组上限。
	last := p.Points[15].Value.Value.(*eventv1.PropertyValue_JsonValue)
	last.JsonValue = "[" + strings.Repeat("0,", 495) + "0]"
	in = history()
	require.NoError(t, properties(in, p))
	require.Len(t, in.Envelope.Fields, 8192)
	last.JsonValue = "[" + strings.Repeat("0,", 496) + "0]"
	require.Error(t, properties(history(), p), "8193 个字段")
}

func FuzzHistoryReport(f *testing.F) {
	f.Add([]byte{0, 128, 2, 1}, true)
	f.Add([]byte{130, 1, 128, 2, 129, 0}, true)
	f.Add([]byte{1, 2, 1}, true)
	f.Add([]byte{2, 1}, false)
	f.Add([]byte{0, 128}, false)
	f.Add([]byte{1, 128}, false)
	f.Add([]byte{0, 129}, false)
	epoch := uid()
	// 模拟 processor 按一分钟阈值冻结资格。偏移 0 毫秒已迟到，1 毫秒恰好合格。
	earliest := now().Add(time.Millisecond)
	f.Fuzz(func(t *testing.T, samples []byte, history bool) {
		if len(samples) > wf.MaxHistoryPoints {
			return
		}
		const version = 7
		p := &eventv1.PropertyReport{
			ThingModelVersion: version, SourceEpoch: epoch, SourcePartition: new(uint32(0)), SourceSeq: 1,
			Points: make([]*eventv1.PropertyPoint, len(samples)),
		}
		var seen [256]bool
		first := make(map[string]re.Reading, 2)
		extra := make(map[int64]wf.Sample)
		invalid := len(samples) == 0
		for i, b := range samples {
			// 高位选择属性，低七位选择毫秒。相邻点附加不同纳秒，不能因此绕过同毫秒去重。
			path := [2]string{"temp", "rpm"}[b>>7]
			at := now().Add(time.Duration(b&127)*time.Millisecond + time.Duration(i)*time.Nanosecond)
			eligible := !history && !at.Before(earliest)
			p.Points[i] = &eventv1.PropertyPoint{
				PropertyId: path, SampleTime: timestamppb.New(at),
				RuleEligible: new(eligible),
				Value:        &eventv1.PropertyValue{Value: &eventv1.PropertyValue_IntValue{IntValue: int64(i)}},
			}
			_, repeated := first[path]
			invalid = invalid || seen[b] || !history && repeated
			if invalid {
				continue
			}
			seen[b] = true
			want := re.Reading{
				Value: re.Value{Type: re.Int, Int: int64(i)}, SampleTime: at,
				ModelVersion: version, Complete: true, Proven: true, Eligible: eligible,
			}
			if repeated {
				extra[int64(i)] = wf.Sample{Path: path, Reading: want}
			} else {
				first[path] = want
			}
		}
		in := wf.Input{Envelope: re.Envelope{Backfill: history, ReceiveTime: earliest.Add(time.Minute)}}
		err := properties(&in, p)
		if invalid {
			require.Error(t, err)
			return
		}
		require.NoError(t, err)
		require.Equal(t, len(samples), len(in.Envelope.Fields)+len(in.ExtraSamples))
		require.Equal(t, first, in.Envelope.Fields)
		// 点值就是唯一的输入序号，按它核对其余采样，不约束输出顺序。
		got := make(map[int64]wf.Sample, len(in.ExtraSamples))
		for i := range in.ExtraSamples {
			sample := &in.ExtraSamples[i]
			got[sample.Reading.Value.Int] = *sample
		}
		require.Equal(t, extra, got)
	})
}

func BenchmarkHistoryFields(b *testing.B) {
	p := &eventv1.PropertyReport{ThingModelVersion: 2, SourceEpoch: uid(), SourcePartition: new(uint32(0)), SourceSeq: 1}
	for i := range 500 {
		p.Points = append(p.Points, &eventv1.PropertyPoint{
			PropertyId: "temp", SampleTime: timestamppb.New(now().Add(-time.Duration(i) * time.Millisecond)),
			Value:        &eventv1.PropertyValue{Value: &eventv1.PropertyValue_IntValue{IntValue: int64(i)}},
			RuleEligible: new(false),
		})
	}
	b.ReportAllocs()
	for b.Loop() {
		in := wf.Input{Envelope: re.Envelope{Backfill: true, ReceiveTime: now()}}
		if err := properties(&in, p); err != nil || len(in.ExtraSamples) != 499 {
			b.Fatalf("未保留全部采样，%v", err)
		}
	}
}

func TestDeviceKinds(t *testing.T) {
	var in wf.Input
	base := propertyEvent()
	m, ok := base.Payload.(*eventv1.DeviceEvent)
	require.True(t, ok)
	in.Envelope.ReceiveTime = now()
	p := m.GetProperty()
	p.Points[0].SampleTime = timestamppb.New(now().Add(time.Second))
	require.NoError(t, deviceInput(&in, m))
	require.False(t, in.Envelope.Fields["sensor[0].temp"].Eligible)
	p.Points = append(p.Points, p.Points[0])
	require.Error(t, deviceInput(&in, m))
	m.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_STATUS
	m.Payload = &eventv1.DeviceEvent_Connectivity{Connectivity: &eventv1.ConnectivityChange{
		Epoch: 4, State: eventv1.ConnectivityState_CONNECTIVITY_STATE_OFFLINE,
	}}
	require.NoError(t, deviceInput(&in, m))
	require.Equal(t, "OFFLINE", in.Envelope.State)
	m.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_EVENT
	m.Payload = &eventv1.DeviceEvent_Event{Event: &eventv1.EventReport{EventId: "open", ParamsJson: `{"p":true}`}}
	require.NoError(t, deviceInput(&in, m))
	require.Equal(t, re.Event, in.Envelope.Source)
	require.True(t, in.Envelope.Fields["p"].Value.Bool)
	m.Type = eventv1.DeviceEventType_DEVICE_EVENT_TYPE_COMMAND
	m.Payload = &eventv1.DeviceEvent_Command{Command: &eventv1.CommandRecord{
		CommandMid: uid(),
		Type:       eventv1.CommandType(1), Revision: 2, TerminalRevision: new(int64(2)), FinishTime: stamp(),
	}}
	require.NoError(t, deviceInput(&in, m))
	require.Equal(t, re.Command, in.Envelope.Source)
	require.Equal(t, int64(2), in.Envelope.TerminalRevision)
	require.Equal(t, now(), in.Command.FinishedAt)
}

func TestTimerIdentity(t *testing.T) {
	c := &capture{}
	s := &Ingress{Engine: c}
	fire, tenant := idgen.New(), idgen.New()
	m := &eventv1.TimerFired{
		TenantId: tenant.String(), Owner: "rule", Kind: "wait", Key: uid(),
		FireId: fire.String(), Version: 3, Payload: []byte("proof"), ScheduleTime: stamp(), FireTime: stamp(),
	}
	event := mq.Event{
		ID: fire, Tenant: tenant, Subject: mq.TimerSubject("rule", "wait"), Type: mq.CETypeTimerFired,
		Time: now(), Payload: m,
	}
	ctx := t.Context()
	d := delivery(t, "scheduler", event, false)
	require.NoError(t, s.timer(ctx, d))
	require.Equal(t, m.GetKey(), c.proof.ID)
	require.Equal(t, sha256.Sum256(m.GetPayload()), c.proof.PayloadDigest)
	d.Header.Add(mq.HeaderTenant, uid())
	require.Error(t, s.timer(ctx, d))
	m.OccurrenceId = m.FireId
	require.False(t, validFire(m))
	m.Kind = "cron"
	m.CronRevision = 2
	m.OccurrenceSeq = 3
	event.Subject = mq.TimerSubject("rule", "cron")
	require.NoError(t, s.timer(ctx, delivery(t, "scheduler", event, false)))
	require.Equal(t, int64(2), c.proof.CronRevision)
	m.Version = 0
	require.False(t, validFire(m))
}

func domainEvent(
	t *testing.T, src, kind, action, aggregate, tenant string, rev int64, payload proto.Message,
) *mq.Delivery {
	t.Helper()
	tenantID, err := idgen.Parse(tenant)
	require.NoError(t, err)
	a, err := anypb.New(payload)
	require.NoError(t, err)
	mid := idgen.New()
	m := &eventv1.DomainEvent{
		Id: mid.String(), Type: src + "." + kind + "." + action, Source: src, TenantId: tenant,
		AggregateType: kind, AggregateId: aggregate, AggregateVersion: rev, OccurTime: stamp(),
		Actor: &eventv1.Actor{Id: src, Type: commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE}, Payload: a,
	}
	return delivery(t, src, mq.Event{
		ID: mid, Tenant: tenantID, Time: now(), Subject: mq.DomainSubject(src, kind,
			action),
		Type: "iot." + m.Type + ".v1", Payload: m,
	}, false)
}

func TestDomainContracts(t *testing.T) {
	c := &capture{}
	s := &Ingress{Engine: c}
	specs := s.Specs()
	ctx := t.Context()
	tenant := uid()
	m := &alarmv1.InstanceChanged{
		AlarmId: uid(), Revision: 3, AlarmChangeSeq: 8, Mid: uid(), PolicyId: uid(), PolicyRevision: 2,
		Change: "RAISED",
		Object: &alarmv1.AlarmObject{Target: &alarmv1.AlarmObject_Device{
			Device: &alarmv1.AlarmDevice{ProductId: uid(), DeviceId: uid()},
		}},
	}
	d := domainEvent(t, "alarm", "instance", "changed", m.AlarmId, tenant, 3, m)
	require.NoError(t, specs[2].Handler(ctx, d))
	require.Equal(t, m.AlarmId, c.in.AlarmID)
	require.False(t, c.in.Suppressed)
	m.Disposition = "INHIBITED"
	require.NoError(t, s.alarm(ctx, domainEvent(t, "alarm", "instance", "changed", m.AlarmId, tenant, 3, m)))
	require.True(t, c.in.Suppressed)
	p := &eventv1.SecuritySample{
		Kind: eventv1.SecuritySample_KIND_AUTH_FAILURE, Scope: eventv1.SecuritySample_SCOPE_IAM, SubjectId: tenant,
		WindowStart: timestamppb.New(now().Add(-time.Minute)), WindowEnd: stamp(), Value: new(int64(3)), Complete: true,
	}
	d = domainEvent(t, "iam", "security", "sampled", tenant, tenant, 0, p)
	require.NoError(t, specs[3].Handler(ctx, d))
	require.Equal(t, "IAM", c.in.SecurityScope)
	require.Equal(t, int64(3), c.in.Envelope.Value)
	d = domainEvent(t, "device", "security", "sampled", tenant, tenant, 0, p)
	require.Error(t, s.security(ctx, d))
	n := &notifyv1.DeliveryChanged{
		NotificationId: uid(), Source: eventv1.NotificationSource_NOTIFICATION_SOURCE_RULE,
		ActionId: uid(), RouteId: uid(), RouteRevision: 2, Revision: 3, UpdatedAt: stamp(),
		Counts: &notifyv1.DeliveryCounts{Total: 1, Delivered: 1, EverAccepted: 1},
		State:  notifyv1.NotificationState_NOTIFICATION_STATE_DELIVERED,
	}
	n.BusinessKey = n.ActionId
	d = domainEvent(t, "notify", "delivery", "changed", n.NotificationId, tenant, 3, n)
	require.NoError(t, specs[4].Handler(ctx, d))
	require.Equal(t, n.ActionId, c.feedback.ActionID)
	require.Equal(t, wf.Succeeded, c.feedback.Result.Status)
}

func TestRawTopic(t *testing.T) {
	var in wf.Input
	m := &eventv1.RawMessage{
		Topic: topic.UserTopic("a1B2c3D4e5F", "dev_01", "upload/ts"), Payload: []byte("ts"),
		ContentJson: `{"t":2}`,
	}
	require.NoError(t, rawInput(&in, m))
	require.Equal(t, "upload/ts", in.Envelope.Topic)
	require.Equal(t, []byte("ts"), in.Raw)
	require.Equal(t, int64(2), in.Envelope.Fields["t"].Value.Int)
	m.Topic = "/sys/other"
	require.Error(t, rawInput(&in, m))
}
