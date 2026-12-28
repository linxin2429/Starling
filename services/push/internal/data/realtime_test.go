package data

import (
	"context"
	"math"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	googleuuid "github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/push/internal/biz"
)

const sampleTenant = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"

func fixtureScope() route {
	id := uuid.MustParse(sampleTenant)
	prefix := strings.TrimSuffix(mq.RealtimeFilter(googleuuid.UUID(id)), ">")
	return route{prefix: prefix, id: id, tenant: sampleTenant}
}

func sample(t *testing.T, kind, typ string) *mq.Message {
	t.Helper()
	body, err := os.ReadFile("../../../../api/testdata/events/" + typ + ".binpb")
	require.NoError(t, err)
	// 与 api/events_sample_test.go 中的样本时刻一致。按实际发布者构造标准 CloudEvents 头。
	at := time.Date(2026, time.November, 9, 8, 0, 0, 0, time.UTC)
	tenant := googleuuid.MustParse(sampleTenant)
	source, _, _ := strings.Cut(strings.TrimPrefix(typ, "iot."), ".")
	if kind == mq.EventTypeProp || kind == mq.EventTypeStatus {
		source = "processor"
	}
	m, err := mq.NewBuilder(source, clock.NewFake(at), idgen.V7{}).Build(t.Context(), &mq.Event{
		Subject: mq.RealtimeSubject(tenant, kind), Type: typ, Time: at, Tenant: tenant, Data: body,
	})
	require.NoError(t, err)
	return &mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data}
}

func recorder(t *testing.T) *Metrics {
	t.Helper()
	m, err := NewMetrics(prometheus.NewRegistry(), biz.Capacity{})
	require.NoError(t, err)
	return m
}

func marshal(t *testing.T, p proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(p)
	require.NoError(t, err)
	return b
}

func TestGoldenEvents(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ kind, typ, file string }{
		{mq.EventTypeProp, mq.CETypePropertyReported, "property"},
		{mq.EventTypeStatus, mq.CETypeStatusChanged, "status"},
		{mq.EventTypeCmd, mq.CETypeCommandStateChanged, "command"},
		{"task", mq.TaskUpdatedType("device", "import"), "import"},
		{"task", mq.TaskUpdatedType("device", "export"), "export"},
		{"task", mq.TaskUpdatedType("data", "dlq_replay"), "dlq_replay"},
		{"task", mq.TaskUpdatedType("data", "export"), "data_export"},
		{"task", mq.TaskUpdatedType("alarm", "export"), "alarm_export"},
		{"task", mq.TaskUpdatedType("rule", "publish"), "rule_publish"},
		{"task", mq.TaskUpdatedType("rule", "recompute"), "rule_recompute"},
		{"alarm", mq.CETypeAlarmUpdated, "alarm"},
		{"inbox", mq.CETypeInboxUpdated, "inbox"},
	} {
		t.Run(tc.file, func(t *testing.T) {
			r := Realtime{Metrics: recorder(t), Clock: clock.Real()}
			m := sample(t, tc.kind, tc.typ)
			golden, err := os.ReadFile("testdata/" + tc.file + ".golden.json")
			require.NoError(t, err)
			var label string
			r.consume(t.Context(), fixtureScope(), m, func(u *biz.Update) {
				label = u.Kind.String()
				frame, encodeErr := u.Encode()
				require.NoError(t, encodeErr)
				require.Equal(t, label, frame.Event)
				require.JSONEq(t, string(golden), string(frame.Data))
			})
			require.NotEmpty(t, label)
			r.consume(t.Context(), fixtureScope(), m, func(*biz.Update) {})
			for _, result := range []string{matched, unmatched} {
				require.Equal(t, 1.0, testutil.ToFloat64(r.Metrics.messages.WithLabelValues(label, result)))
			}
		})
	}
}

func TestPrecisionAndAllPropertyKinds(t *testing.T) {
	msg := sample(t, mq.EventTypeProp, mq.CETypePropertyReported)
	var e eventv1.DeviceEvent
	require.NoError(t, msg.Unmarshal(&e))
	e.Backfill = true
	e.Simulated = true
	p := e.GetProperty().GetPoints()[0]
	p.SampleTime.Nanos = 123999000
	const raw = "{\"value\":9223372036854775807}"
	for _, v := range []*eventv1.PropertyValue{
		{Value: &eventv1.PropertyValue_IntValue{IntValue: math.MaxInt64}},
		{Value: &eventv1.PropertyValue_JsonValue{JsonValue: raw}},
		{Value: &eventv1.PropertyValue_BoolValue{BoolValue: false}},
		{Value: &eventv1.PropertyValue_StringValue{StringValue: "ok"}},
	} {
		e.GetProperty().Points = append(e.GetProperty().Points, &eventv1.PropertyPoint{
			PropertyId: "point", Value: v, SampleTime: p.GetSampleTime(),
		})
	}
	msg.Data = marshal(t, &e)
	d, result := fixtureScope().decode(biz.Property, msg)
	require.Empty(t, result)
	out, err := d.encode()
	require.NoError(t, err)
	var frame pushv1.ServerFrame
	require.NoError(t, protojson.Unmarshal(out.Data, &frame))
	u := frame.GetProperty()
	require.True(t, u.GetBackfill() && u.GetSimulated())
	s := u.GetSamples()
	require.Equal(t, int64(1794211200123), s[0].GetTs())
	require.Equal(t, int64(math.MaxInt64), s[1].GetValue().GetIntValue())
	require.Equal(t, raw, s[2].GetValue().GetJsonValue())
	require.NotNil(t, s[3].GetValue().GetValue())
	require.Equal(t, "ok", s[4].GetValue().GetStringValue())
}

func TestEnumBijections(t *testing.T) {
	require.Len(t, eventv1.CommandType_name, len(commandv1.Command_Type_name))
	require.Len(t, eventv1.CommandState_name, len(commandv1.Command_State_name))
	require.Len(t, eventv1.ConnectivityState_name, len(devicev1.DeviceConnectivity_State_name))
	for n, name := range eventv1.CommandType_name {
		require.Equal(t, strings.TrimPrefix(name, "COMMAND_"), commandType(eventv1.CommandType(n)).String())
	}
	for n, name := range eventv1.CommandState_name {
		require.Equal(t, strings.TrimPrefix(name, "COMMAND_"), commandState(eventv1.CommandState(n)).String())
	}
	for n, name := range eventv1.ConnectivityState_name {
		want := strings.TrimPrefix(name, "CONNECTIVITY_")
		if want == "STATE_SLEEP" {
			want = "STATE_SLEEPING"
		}
		require.Equal(t, want, stateOf(eventv1.ConnectivityState(n)).String())
	}
	require.Zero(t, commandType(1234))
	require.Zero(t, commandState(-1))
	require.Zero(t, stateOf(1234))
}

func TestRejectMisroutedEvents(t *testing.T) {
	scope := fixtureScope()
	for _, tc := range []struct {
		name    string
		corrupt func(*mq.Message)
	}{
		{"上游租户不匹配", func(m *mq.Message) { m.Header[mq.HeaderTenant] = []string{idgen.NewString()} }},
		{"载荷租户不匹配", func(m *mq.Message) {
			var p eventv1.DeviceEvent
			require.NoError(t, m.Unmarshal(&p))
			p.TenantId = idgen.NewString()
			m.Data = marshal(t, &p)
		}},
		{"主题租户不匹配", func(m *mq.Message) { m.Subject = mq.RealtimeSubject(idgen.New(), mq.EventTypeProp) }},
		{"主题类型不匹配", func(m *mq.Message) { m.Subject = mq.RealtimeSubject(googleuuid.UUID(scope.id), mq.EventTypeStatus) }},
		{"事件类型不匹配", func(m *mq.Message) { m.Header[mq.HeaderType] = []string{mq.CETypeCommandStateChanged} }},
		{"消息损坏", func(m *mq.Message) { m.Data = []byte{0xff} }},
		{"主题含额外段", func(m *mq.Message) { m.Subject += ".unexpected" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := sample(t, mq.EventTypeProp, mq.CETypePropertyReported)
			tc.corrupt(m)
			_, result := scope.decode(scope.kind(m.Subject), m)
			require.Equal(t, invalid, result)
		})
	}
	m := sample(t, "task", mq.TaskUpdatedType("device", "import"))
	var task eventv1.TaskUpdate
	require.NoError(t, m.Unmarshal(&task))
	task.Kind = "other"
	m.Data = marshal(t, &task)
	_, result := scope.decode(biz.Task, m)
	require.Equal(t, invalid, result)
	m.Header[mq.HeaderType] = []string{mq.TaskUpdatedType("device", "other")}
	_, result = scope.decode(biz.Task, m)
	require.Equal(t, unregistered, result)
	m = sample(t, mq.EventTypeCmd, mq.CETypeCommandStateChanged)
	var command eventv1.DeviceEvent
	require.NoError(t, m.Unmarshal(&command))
	command.DeviceId = ""
	m.Data = marshal(t, &command)
	_, result = scope.decode(biz.Command, m)
	require.Equal(t, unmatched, result)
}

func TestMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m, err := NewMetrics(reg, biz.Capacity{Connections: 20, DeviceSubscriptions: 40})
	require.NoError(t, err)
	_, err = NewMetrics(reg, biz.Capacity{})
	require.Error(t, err)
	m.Connection("websocket", 1)
	m.State("active", 1)
	origin := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1}, SpanID: trace.SpanID{2}, TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(t.Context(), origin)
	m.Handshake("websocket", "ok", time.Second, origin)
	m.Closed("internal")
	m.Subscriptions(2, 1)
	m.Queued(1024)
	m.Dropped("tenant_memory", 8)
	m.Notice("queue_overflow")
	m.Delivery("status", 2*time.Millisecond, origin)
	m.UpdateAge("alarm", 5*time.Second, origin)
	m.UpdateDropped("task", "authorization")
	m.Revocations(7, 3)
	for _, e := range []error{nil, context.DeadlineExceeded, biz.ErrInternal, errorx.ResourceExhausted(errorx.ReasonRateLimited, "限流")} {
		m.Resolve(ctx, "subscribe", time.Second, e)
	}
	require.Equal(t, 8.0, testutil.ToFloat64(m.dropped.WithLabelValues("tenant_memory")))
	require.Equal(t, 1.0, testutil.ToFloat64(m.updateDrops.WithLabelValues("task", "authorization")))
	require.Equal(t, 0.0, testutil.ToFloat64(m.messages.WithLabelValues("command", invalid)))
	require.Equal(t, 4, testutil.CollectAndCount(m.resolves))
	families, err := reg.Gather()
	require.NoError(t, err)
	var exemplars []string
	for _, family := range families {
		for _, series := range family.GetMetric() {
			for _, bucket := range series.GetHistogram().GetBucket() {
				if bucket.GetExemplar() != nil {
					exemplars = append(exemplars, family.GetName())
					if family.GetName() == "iot_push_p3_update_age_seconds" {
						require.Equal(t, 5.0, bucket.GetUpperBound())
						require.Equal(t, uint64(1), bucket.GetCumulativeCount())
					}
				}
			}
		}
	}
	require.ElementsMatch(t, []string{
		"iot_push_handshake_duration_seconds", "iot_push_visibility_resolve_duration_seconds", "iot_push_delivery_duration_seconds",
		"iot_push_p3_update_age_seconds",
	}, exemplars)
}
