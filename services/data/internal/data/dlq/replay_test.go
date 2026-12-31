package dlq

import (
	"bytes"
	"context"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

type replayFixture struct {
	epoch, tenant, product, device, mid uuid.UUID
	at, from                            time.Time
	err                                 error
	s                                   *stream
}

func newReplayFixture() *replayFixture {
	at := time.Date(2026, 1, 1, 1, 5, 0, 0, time.UTC)
	f := &replayFixture{epoch: idgen.New(), tenant: idgen.New(), product: idgen.New(), device: idgen.New(), mid: idgen.New(), at: at, from: at.Add(-time.Hour)}
	f.s = &stream{rules: ReplayOptions{
		Fence: fixtureFence{}, Partitions: 4, ScriptPools: []string{"fast"},
		Activation: func(context.Context) (uuid.UUID, time.Time, error) {
			return f.epoch, f.from, f.err
		},
	}}
	return f
}

func (f *replayFixture) partition() int { return mq.Partition(f.device, f.s.rules.Partitions) }

func (f *replayFixture) letter(c dlq.Consumer, subject, typ, source string, body []byte) *mq.DLQMessage {
	svc, durable := c.Parts()
	stream := c.OriginStream(f.partition())
	stamp := f.at.Format(mq.TimeLayout)
	return &mq.DLQMessage{Sequence: 18, Time: f.at.Add(time.Second), Message: mq.Message{
		Subject: mq.DLQSubject(svc, durable), Data: body,
		Header: nats.Header{
			mq.HeaderID: {f.mid.String()}, mq.HeaderTenant: {f.tenant.String()}, mq.HeaderType: {typ},
			mq.HeaderSource: {mq.SourceOf(source)}, mq.HeaderSpecVersion: {mq.SpecVersion},
			mq.HeaderTime: {stamp}, mq.HeaderContentType: {mq.ContentTypeProto},
			mq.HeaderDLQConsumer: {durable}, mq.HeaderDLQSubject: {subject}, mq.HeaderDLQStream: {stream},
			mq.HeaderDLQDelivered: {"2"}, mq.HeaderDLQSequence: {"7"}, mq.HeaderDLQReason: {"permanent:INVALID"},
			mq.HeaderDLQTime: {stamp}, mq.HeaderMsgID: {"dlq-" + stream + "-7-" + durable},
			jetstream.ExpectedStreamHeader: {mq.StreamDLQ},
		},
	}}
}

func marshalLetter(t testing.TB, msg proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(msg)
	require.NoError(t, err)
	return b
}

func (f *replayFixture) inspect(t testing.TB, raw *mq.DLQMessage) *dlq.Message {
	t.Helper()
	m, err := read(raw, nil)
	require.NoError(t, err)
	m, err = f.s.inspect(t.Context(), m, nil)
	require.NoError(t, err)
	return m
}

func (f *replayFixture) deny(t testing.TB, raw *mq.DLQMessage) {
	t.Helper()
	m := f.inspect(t, raw)
	require.False(t, m.Replayable)
	require.ErrorIs(t, m.CheckReplay(), biz.ErrDLQMessageNotReplayable)
	_, err := f.s.Publish(t.Context(), m, m.ReplayCount+1)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
}

func (f *replayFixture) approve(t testing.TB, raw *mq.DLQMessage) *nats.Msg {
	t.Helper()
	before := maps.Clone(raw.Header)
	body := bytes.Clone(raw.Data)
	m := f.inspect(t, raw)
	require.True(t, m.Replayable)
	require.NoError(t, m.CheckReplay())
	next := m.ReplayCount + 1
	pub, err := f.s.prepare(t.Context(), m, next)
	require.NoError(t, err)
	require.Equal(t, m.Subject, pub.Subject)
	require.Equal(t, m.MID, pub.Header.Get(mq.HeaderID))
	require.Equal(t, m.MID+"-r"+strconv.Itoa(int(next)), pub.Header.Get(mq.HeaderMsgID))
	require.Equal(t, strconv.Itoa(int(next)), pub.Header.Get(mq.HeaderReplay))
	require.Equal(t, raw.Header.Get(mq.HeaderDLQStream), pub.Header.Get(jetstream.ExpectedStreamHeader))
	require.Empty(t, pub.Header.Get(mq.HeaderDLQSubject))
	require.Equal(t, before, raw.Header)
	require.Equal(t, body, pub.Data)
	return pub.Msg
}

func (f *replayFixture) uplink(t testing.TB, sim, script bool) *mq.DLQMessage {
	t.Helper()
	e := &eventv1.UplinkEnvelope{
		Mid: f.mid.String(), TenantId: f.tenant.String(), ProductId: f.product.String(), DeviceId: f.device.String(),
		ProductKey: "testprod", DeviceName: "demo", Protocol: eventv1.Protocol_PROTOCOL_MQTT,
		Kind: eventv1.UplinkKind_UPLINK_KIND_PUBLISH, Simulated: sim, ReceiveTime: timestamppb.New(f.at),
		Topic: "/sensors/report", Payload: []byte("sample"),
	}
	c := dlq.Consumer("processor.processor-uplink")
	target := mq.UplinkSubject(f.partition())
	source := "connector"
	if sim {
		source, target = "device", mq.UplinkSimSubject(f.partition())
	} else {
		e.Node, e.ConnectionId, e.Epoch = "link", "demo#1", 1
	}
	if script {
		c, target = "processor.processor-script-fast", mq.ScriptRetrySubject("fast", sim)
	}
	raw := f.letter(c, target, mq.CETypeUplinkReceived, source, marshalLetter(t, e))
	if script {
		ref := ingest.RetrySource{Epoch: f.epoch.String(), Partition: f.partition(), Sequence: 19, Phase: "decode", Digest: [32]byte{1}}
		h, err := ref.Header()
		require.NoError(t, err)
		maps.Copy(raw.Header, h)
	}
	return raw
}

func TestUplinkProof(t *testing.T) {
	for _, sim := range []bool{false, true} {
		f := newReplayFixture()
		raw := f.uplink(t, sim, false)
		pub := f.approve(t, raw)
		ref, err := ingest.ParseReplaySource(pub.Header)
		require.NoError(t, err)
		require.Equal(t, ingest.RetrySource{Epoch: f.epoch.String(), Partition: f.partition(), Sequence: 7}, ref)
		// 第二轮隔离的新物理位置不能覆盖首次的坐标。
		h, err := ref.ReplayHeader()
		require.NoError(t, err)
		maps.Copy(raw.Header, h)
		f.deny(t, raw)
		raw.Header.Set(mq.HeaderReplay, "1")
		f.deny(t, raw)
		raw.Header.Set(mq.HeaderDLQSequence, "9")
		raw.Header.Set(mq.HeaderMsgID, "dlq-"+raw.Header.Get(mq.HeaderDLQStream)+"-9-processor-uplink")
		pub = f.approve(t, raw)
		again, err := ingest.ParseReplaySource(pub.Header)
		require.NoError(t, err)
		require.Equal(t, ref, again)
		raw.Header.Set(ingest.HeaderSourceEpoch, idgen.NewString())
		f.deny(t, raw)
		raw = f.uplink(t, sim, true)
		for _, phase := range []string{"decode", "reply"} {
			raw.Header.Set(ingest.HeaderPlanPhase, phase)
			expected, err := ingest.ParseRetrySource(raw.Header)
			require.NoError(t, err)
			pub = f.approve(t, raw)
			got, err := ingest.ParseRetrySource(pub.Header)
			require.NoError(t, err)
			require.Equal(t, expected, got)
		}
	}
}

func TestReplayRejectsBrokenEvidence(t *testing.T) {
	f := newReplayFixture()
	for name, change := range map[string]func(*mq.DLQMessage){
		"错代":      func(r *mq.DLQMessage) { r.Header.Set(ingest.HeaderSourceEpoch, idgen.NewString()) },
		"缺少阶段":    func(r *mq.DLQMessage) { r.Header.Del(ingest.HeaderPlanPhase) },
		"摘要损坏":    func(r *mq.DLQMessage) { r.Header.Set(ingest.HeaderPlanDigest, "abc") },
		"分区不符":    func(r *mq.DLQMessage) { r.Header.Set(ingest.HeaderSourcePartition, "9") },
		"原流错误":    func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderDLQStream, "UPLINK_0") },
		"跨池":      func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderDLQSubject, "iot.scriptretry.slow") },
		"模拟":      func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderDLQSubject, "iot.scriptretry.fast.sim") },
		"来源伪造":    func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderSource, "/iot/device") },
		"非上传":     func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderType, mq.CETypeEventReported) },
		"截断":      func(r *mq.DLQMessage) { r.Data = []byte{0x0a, 0x03, 0xff} },
		"错误租户":    func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderTenant, idgen.NewString()) },
		"过时代次":    func(r *mq.DLQMessage) { r.Time = f.from.Add(-time.Second) },
		"零位置":     func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderDLQSequence, "0") },
		"错误去重键":   func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderMsgID, "other") },
		"条件错流":    func(r *mq.DLQMessage) { r.Header.Set(jetstream.ExpectedStreamHeader, mq.StreamTimers) },
		"非规范时间":   func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderTime, f.at.Format(time.RFC3339)) },
		"隔离时间为空":  func(r *mq.DLQMessage) { r.Header.Del(mq.HeaderDLQTime) },
		"重放次数前导零": func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderReplay, "01") },
		"重放次数零":   func(r *mq.DLQMessage) { r.Header.Set(mq.HeaderReplay, "0") },
	} {
		t.Run(name, func(t *testing.T) {
			raw := f.uplink(t, false, true)
			change(raw)
			f.deny(t, raw)
		})
	}
	for name := range f.uplink(t, false, true).Header {
		raw := f.uplink(t, false, true)
		raw.Header.Add(name, raw.Header.Get(name))
		f.deny(t, raw)
		raw = f.uplink(t, false, true)
		raw.Header.Add(strings.ToUpper(name), raw.Header.Get(name))
		f.deny(t, raw)
	}
}

func TestReplayRechecksActivationAndHeaders(t *testing.T) {
	f := newReplayFixture()
	raw := f.uplink(t, false, false)
	m := f.inspect(t, raw)
	require.True(t, m.Replayable)
	_, err := f.s.prepare(t.Context(), m, 2)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	f.epoch = idgen.New()
	_, err = f.s.prepare(t.Context(), m, 1)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	f.epoch = m.OriginEpoch
	f.err = context.DeadlineExceeded
	require.ErrorIs(t, f.inspect(t, raw).CheckReplay(), biz.ErrUnavailable)
	_, err = f.s.prepare(t.Context(), m, 1)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	f.err = nil
	raw.Header.Set(mq.HeaderSource, "/iot/new")
	_, err = f.s.prepare(t.Context(), m, 1)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	f.from = f.at.Add(time.Millisecond)
	f.deny(t, f.uplink(t, false, false))
	f.from = f.at.Add(-time.Minute)
	f.s.rules.ScriptPools = []string{"slow"}
	f.deny(t, f.uplink(t, false, true))
	f.s.rules.Activation = nil
	f.deny(t, f.uplink(t, false, false))
	f.s.rules.AllowLegacy = true
	require.True(t, f.inspect(t, f.uplink(t, false, false)).Replayable)
	f.deny(t, f.uplink(t, false, true))
	_, err = f.s.inspect(t.Context(), nil, biz.ErrDLQMessageNotFound)
	require.ErrorIs(t, err, biz.ErrDLQMessageNotFound)
}

func (f *replayFixture) timer(t testing.TB, owner, kind string, change func(*eventv1.TimerFired)) *mq.DLQMessage {
	t.Helper()
	e := &eventv1.TimerFired{
		FireId: f.mid.String(), TenantId: f.tenant.String(), Owner: owner, Kind: kind, Key: idgen.NewString(),
		Version: 2, FireTime: timestamppb.New(f.at), ScheduleTime: timestamppb.New(f.at.Add(-time.Hour)),
	}
	if kind == "storm" {
		e.Version = 1
	}
	if kind == "cron" {
		e.CronRevision, e.OccurrenceId, e.OccurrenceSeq = 3, e.FireId, e.Version
	}
	if change != nil {
		change(e)
	}
	return f.letter(dlq.Consumer(owner+"."+owner+"-timer"), mq.TimerSubject(owner, kind),
		mq.CETypeTimerFired, "scheduler", marshalLetter(t, e))
}

func TestReplayTimers(t *testing.T) {
	f := newReplayFixture()
	for owner, kinds := range map[string][]string{
		"rule": {"wait", "delay", "cron"}, "alarm": {"escalation", "storm"}, "data": {"cron"}, "notify": {},
	} {
		for _, kind := range kinds {
			f.approve(t, f.timer(t, owner, kind, nil))
		}
		f.deny(t, f.timer(t, owner, "orphan_check", nil))
		f.deny(t, f.timer(t, owner, "unknown", nil))
	}
	f.deny(t, f.timer(t, "rule", "wait", func(e *eventv1.TimerFired) { e.CronRevision = 1 }))
	f.deny(t, f.timer(t, "alarm", "storm", func(e *eventv1.TimerFired) { e.Version = 2 }))
	f.deny(t, f.timer(t, "rule", "delay", func(e *eventv1.TimerFired) { e.ScheduleTime.Nanos = 999 }))
	f.approve(t, f.timer(t, "rule", "delay", func(e *eventv1.TimerFired) { e.FireTime.Nanos = 123000 }))
	for _, change := range []func(*eventv1.TimerFired){
		func(e *eventv1.TimerFired) { e.Version = 0 },
		func(e *eventv1.TimerFired) { e.Owner = "alarm" },
		func(e *eventv1.TimerFired) { e.Kind = "wait" },
		func(e *eventv1.TimerFired) { e.Key = "bad" },
		func(e *eventv1.TimerFired) { e.TenantId = idgen.NewString() },
		func(e *eventv1.TimerFired) { e.FireId = idgen.NewString() },
		func(e *eventv1.TimerFired) { e.ScheduleTime = nil },
		func(e *eventv1.TimerFired) { e.FireTime = nil },
		func(e *eventv1.TimerFired) { e.FireTime.Seconds++ },
		func(e *eventv1.TimerFired) { e.FireTime.Nanos = 1 },
		func(e *eventv1.TimerFired) { e.CronRevision = 0 },
		func(e *eventv1.TimerFired) { e.OccurrenceId = idgen.NewString() },
		func(e *eventv1.TimerFired) { e.OccurrenceSeq++ },
	} {
		f.deny(t, f.timer(t, "rule", "cron", change))
	}
	raw := f.timer(t, "data", "cron", nil)
	raw.Header.Set(mq.HeaderSource, "/iot/data")
	f.deny(t, raw)
}

func TestDeviceReplayUsesOriginal(t *testing.T) {
	f := newReplayFixture()
	target := mq.EventSubject(f.partition(), mq.EventTypeEvent, f.tenant, f.product)
	// 进入新代后，旧 writer 隔离的截断事件也无法证明原始身份。
	truncated := []byte{0x0a, 0x03, 0xff}
	old := f.letter("data.data-writer-tdengine", target, mq.CETypeEventReported, "processor", truncated)
	f.deny(t, old)
	old.Data = []byte{0x08, 1}
	f.deny(t, old)
	old.Data = []byte{0}
	f.deny(t, old)
	raw := f.letter("rule.rule-eval", target, mq.CETypeEventReported, "processor", truncated)
	f.deny(t, raw)
	f.s.rules.ValidateDevice = func(m *mq.Message, epoch uuid.UUID, from time.Time) bool {
		if epoch != f.epoch || !from.Equal(f.from) || m.Subject != target || m.ID() != f.mid.String() {
			return false
		}
		id := f.mid.String()
		if m.Replay() > 0 {
			id += "-r" + strconv.Itoa(m.Replay())
		}
		return m.Header.Get(mq.HeaderMsgID) == id && bytes.Equal(m.Data, []byte("original"))
	}
	raw.Data = []byte("original")
	f.approve(t, raw)
	raw.Header.Set(mq.HeaderReplay, "3")
	f.approve(t, raw)
	for _, subject := range []string{
		"iot.evt.1.event.t", "iot.evt.2.event.t.p",
		mq.EventSubject(9, mq.EventTypeEvent, f.tenant, f.product),
		mq.EventSubject(f.partition(), mq.EventTypeEvent, idgen.New(), f.product),
	} {
		raw.Header.Set(mq.HeaderDLQSubject, subject)
		f.deny(t, raw)
	}
	raw.Header.Set(mq.HeaderDLQSubject, target)
	raw.Header.Set(mq.HeaderDLQStream, "UPLINK_0")
	f.deny(t, raw)
	f.s.rules.Activation = nil
	f.s.rules.AllowLegacy = true
	f.deny(t, raw)
}

// 请求类型占两段，地址正确才进入原始载荷核验。识别地址本身不授权重放。
func TestRequestReplayAddress(t *testing.T) {
	t.Parallel()
	f := newReplayFixture()
	target := mq.EventSubject(f.partition(), mq.RequestEventType("shadow"), f.tenant, f.product)
	raw := f.letter("rule.rule-eval", target, mq.CETypeRequestReceived, "processor", []byte("original"))
	m, err := read(raw, nil)
	require.NoError(t, err)
	var checked []string
	f.s.rules.ValidateDevice = func(m *mq.Message, _ uuid.UUID, _ time.Time) bool {
		checked = append(checked, m.Subject)
		return false
	}
	for _, subject := range []string{
		target, mq.EventSubject(f.partition(), mq.RequestEventType("shadow"), idgen.New(), f.product),
		mq.EventSubject(f.partition(), "req.shadow.extra", f.tenant, f.product),
	} {
		m.Subject = subject
		_, err = f.s.rules.device(t.Context(), m, f.epoch, f.from)
		require.ErrorIs(t, err, biz.ErrDLQMessageNotReplayable)
	}
	require.Equal(t, []string{target}, checked)
}

func FuzzReplayProof(f *testing.F) {
	f.Add(mq.HeaderDLQSequence, "07", []byte{0x0a, 0x03, 0xff})
	f.Add("Ce-Id", "", []byte{0x08, 1})
	f.Add(mq.HeaderReplay, "0", []byte{0xff})
	f.Fuzz(func(t *testing.T, name, value string, body []byte) {
		fixture := newReplayFixture()
		subject := mq.EventSubject(fixture.partition(), mq.EventTypeEvent, fixture.tenant, fixture.product)
		raw := fixture.letter("rule.rule-eval", subject, mq.CETypeEventReported, "processor", body)
		raw.Header.Add(name, value)
		// 不存在核实者时，即便字节或头碰巧可解，规则入口也不能通过。
		fixture.deny(t, raw)
		raw = fixture.letter("data.data-writer-tdengine", subject, mq.CETypeEventReported, "processor", body)
		raw.Header.Add(name, value)
		if m := fixture.inspect(t, raw); m.Replayable {
			pub := fixture.approve(t, raw)
			require.Equal(t, subject, pub.Subject)
			require.Equal(t, body, pub.Data)
		}
	})
}

func TestReplayMalformedHeadersAndSimulation(t *testing.T) {
	f := newReplayFixture()
	for _, tt := range []struct {
		name   string
		values []string
	}{
		{"", []string{"x"}},
		{"No-Value", nil},
		{"bad:name", []string{"x"}},
		{"ce-id ", []string{"x"}},
		{"Note", []string{"line\r\nce-id: forged"}},
	} {
		r := f.uplink(t, false, false)
		r.Header[tt.name] = tt.values
		f.deny(t, r)
	}
	for _, change := range []func(*eventv1.UplinkEnvelope){
		func(e *eventv1.UplinkEnvelope) { e.Node = "connector-1" },
		func(e *eventv1.UplinkEnvelope) { e.Epoch = 1 },
		func(e *eventv1.UplinkEnvelope) { e.Kind = eventv1.UplinkKind_UPLINK_KIND_CONNECT },
	} {
		r := f.uplink(t, true, false)
		e := new(eventv1.UplinkEnvelope)
		require.NoError(t, proto.Unmarshal(r.Data, e))
		change(e)
		r.Data = marshalLetter(t, e)
		f.deny(t, r)
	}
}

type fixtureFence struct{}

func (fixtureFence) CheckEvent(context.Context, uuid.UUID, string, int64, *mq.Message) error {
	return nil
}

func (fixtureFence) CheckPosition(context.Context, uuid.UUID, string, int64) error { return nil }

func (fixtureFence) CheckReplay(_ context.Context, o coverage.ReplayOrigin) (coverage.ReplaySlot, error) {
	return coverage.ReplaySlot{Origin: o, Target: o.Isolated + 1}, nil
}

func (fixtureFence) ReserveReplay(context.Context, coverage.ReplaySlot) (uuid.UUID, error) {
	return idgen.New(), nil
}
func (fixtureFence) WithdrawReplay(context.Context, uuid.UUID) error { return nil }

func TestReplaySignalIdentity(t *testing.T) {
	for _, kind := range []eventv1.UplinkKind{
		eventv1.UplinkKind_UPLINK_KIND_CONNECT, eventv1.UplinkKind_UPLINK_KIND_DISCONNECT,
		eventv1.UplinkKind_UPLINK_KIND_SUB_LOGIN, eventv1.UplinkKind_UPLINK_KIND_SUB_LOGOUT,
	} {
		t.Run(kind.String(), func(t *testing.T) {
			f := newReplayFixture()
			raw := f.uplink(t, false, false)
			e := new(eventv1.UplinkEnvelope)
			require.NoError(t, proto.Unmarshal(raw.Data, e))
			e.Kind, e.Topic, e.Payload, e.Epoch = kind, "", nil, 0
			raw.Data = marshalLetter(t, e)
			f.deny(t, raw)
			e.Epoch = 1
			raw.Data = marshalLetter(t, e)
			f.approve(t, raw)
			e.ProductId = uuid.NewString()
			raw.Data = marshalLetter(t, e)
			f.deny(t, raw)
			e.ProductId, e.DeviceId = f.product.String(), uuid.NewString()
			raw.Data = marshalLetter(t, e)
			f.deny(t, raw)
		})
	}
	f := newReplayFixture()
	f.s.rules.Fence = nil
	f.deny(t, f.uplink(t, false, false))
}
