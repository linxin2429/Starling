package mq

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

var fixedTime = time.Date(2026, 11, 8, 8, 0, 0, 123_000_000, time.UTC)

func TestBuilderBuild(t *testing.T) {
	t.Parallel()
	id := uuid.MustParse("0190f3f0-0000-7000-8000-00000000a1b2")
	b := NewBuilder("device", clock.NewFake(fixedTime), idgen.NewSequence(id))
	valid := func(mut func(*Event)) Event {
		ev := Event{
			Subject: DomainSubject("device", "device", "deleted"), Type: "iot.device.device.deleted.v1",
			Payload: payload("x"),
		}
		mut(&ev)
		return ev
	}
	tests := []struct {
		name    string
		ev      Event
		wantErr bool
	}{
		{"合法", valid(func(*Event) {}), false},
		{"已序列化的 Data", valid(func(e *Event) { e.Payload, e.Data = nil, []byte{1} }), false},
		{"subject 非法", valid(func(e *Event) { e.Subject = "dom.>" }), true},
		{"ce-type 非法", valid(func(e *Event) { e.Type = "device.deleted" }), true},
		{"ce-type 缺版本", valid(func(e *Event) { e.Type = "iot.device.device.deleted" }), true},
		{"Payload 与 Data 均为空", valid(func(e *Event) { e.Payload = nil }), true},
		{"Payload 与 Data 同时设置", valid(func(e *Event) { e.Data = []byte{1} }), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ev := tt.ev
			msg, err := NewBuilder("device", clock.NewFake(fixedTime), nil).Build(t.Context(), &ev)
			if tt.wantErr {
				require.ErrorIs(t, err, ErrInvalidEvent)
				return
			}
			require.NoError(t, err)
			require.NoError(t, checkMsg(msg))
		})
	}

	ev := valid(func(e *Event) {
		e.Tenant = tenantA
		e.Header = nats.Header{"Iot-Replay": {"2"}, HeaderTenant: {"伪造"}, HeaderTraceparent: {"伪造"}}
	})
	msg, err := b.Build(t.Context(), &ev)
	require.NoError(t, err)
	h := msg.Header
	assert.Equal(t, id, ev.ID, "ID 由生成器填充并写回")
	assert.Equal(t, id.String(), h[HeaderMsgID][0])
	assert.Equal(t, id.String(), h[HeaderID][0])
	assert.Equal(t, "1.0", h[HeaderSpecVersion][0])
	assert.Equal(t, "iot.device.device.deleted.v1", h[HeaderType][0])
	assert.Equal(t, "/iot/device", h[HeaderSource][0])
	assert.Equal(t, "2026-11-08T08:00:00.123Z", h[HeaderTime][0])
	assert.Equal(t, tenantA.String(), h[HeaderTenant][0], "调用方不能覆盖标准头")
	assert.Equal(t, ContentTypeProto, h[HeaderContentType][0])
	assert.Empty(t, h[HeaderTraceparent], "没有 span 时不注入 traceparent，且清除调用方伪造的值")
	assert.Equal(t, "2", h[HeaderReplay][0])

	// 平台级事件省略 ce-tenant；显式 MsgID 与 Source 覆盖默认值。
	ev2 := valid(func(e *Event) { e.MsgID, e.Source, e.Time = "m-r1", "/iot/other", fixedTime.Add(time.Hour) })
	msg2, err := b.Build(t.Context(), &ev2)
	require.NoError(t, err)
	assert.Empty(t, msg2.Header[HeaderTenant])
	assert.Equal(t, "m-r1", msg2.Header[HeaderMsgID][0])
	assert.Equal(t, "/iot/other", msg2.Header[HeaderSource][0])
	assert.Equal(t, "2026-11-08T09:00:00.123Z", msg2.Header[HeaderTime][0])

	// 没有服务名时缺少 ce-source。
	ev3 := valid(func(*Event) {})
	_, err = NewBuilder("", nil, nil).Build(t.Context(), &ev3)
	require.ErrorIs(t, err, ErrInvalidEvent)
	assert.Empty(t, SourceOf(""))
}

func TestStandardHeaderOwnership(t *testing.T) {
	ev := &Event{
		Subject: UplinkSubject(0), Type: CETypeUplinkReceived, Tenant: tenantA,
		Data: []byte{1}, MsgID: "replay", Header: nats.Header{HeaderTenant: {"old"}},
	}
	b := NewBuilder("connector", clock.NewFake(fixedTime), nil)
	first, err := b.Build(t.Context(), ev)
	require.NoError(t, err)
	second, err := b.Build(t.Context(), ev)
	require.NoError(t, err)
	require.Equal(t, "replay", first.Header.Get(HeaderMsgID))
	require.Equal(t, ev.ID.String(), first.Header.Get(HeaderID))
	require.Len(t, first.Header, 8)
	for key, values := range first.Header {
		require.Equal(t, 1, cap(values))
		first.Header[key] = append(values, "second")
	}
	for key, values := range first.Header {
		require.Equal(t, second.Header.Get(key), values[0])
		values[0] = "changed"
		require.NotEqual(t, "changed", second.Header.Get(key))
	}
	require.Equal(t, "old", ev.Header.Get(HeaderTenant))
}

func TestTracePropagationHeaders(t *testing.T) {
	t.Parallel()
	tp := sdktrace.NewTracerProvider()
	ctx, span := tp.Tracer("t").Start(context.Background(), "parent")
	defer span.End()
	h := nats.Header{}
	InjectTrace(ctx, h)
	require.Len(t, h[HeaderTraceparent], 1)
	out := ExtractTrace(context.Background(), h)
	got := trace.SpanContextFromContext(out)
	assert.Equal(t, span.SpanContext().TraceID(), got.TraceID())
	assert.ElementsMatch(t, []string{HeaderTraceparent}, headerCarrier(h).Keys())
	assert.Empty(t, headerCarrier(h).Get("missing"))
}

func TestMessageAccessors(t *testing.T) {
	t.Parallel()
	m := &Message{Header: nats.Header{
		HeaderID: {"mid"}, HeaderType: {"iot.a.b.c.v1"}, HeaderSource: {"/iot/a"},
		HeaderTenant: {tenantA.String()}, HeaderTime: {"2026-11-08T08:00:00.123Z"}, HeaderReplay: {"3"},
	}}
	data, err := proto.Marshal(wrapperspb.String("hello"))
	require.NoError(t, err)
	m.Data = data
	assert.Equal(t, "mid", m.ID())
	assert.Equal(t, "iot.a.b.c.v1", m.Type())
	assert.Equal(t, "/iot/a", m.Source())
	assert.Equal(t, tenantA, m.Tenant())
	assert.Equal(t, fixedTime, m.Time())
	assert.Equal(t, 3, m.Replay())
	var v wrapperspb.StringValue
	require.NoError(t, m.Unmarshal(&v))
	assert.Equal(t, "hello", v.GetValue())

	empty := &Message{Data: []byte{0xff}}
	assert.Equal(t, uuid.Nil, empty.Tenant())
	assert.True(t, empty.Time().IsZero())
	assert.Zero(t, empty.Replay())
	assert.Error(t, empty.Unmarshal(&v))
}
