package audit_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gorm.io/gorm"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	tenantA = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	userA   = "0190f3c2-7a4b-7c3d-8e5f-0123456789ac"
)

var now = time.Date(2026, 11, 9, 8, 0, 0, 123_456_789, time.UTC)

// fakeWriter 记录写入的事件。
type fakeWriter struct {
	events []mq.Event
	err    error
}

func (w *fakeWriter) Add(_ context.Context, _ *gorm.DB, ev mq.Event) error {
	if w.err != nil {
		return w.err
	}
	w.events = append(w.events, ev)
	return nil
}

func newRecorder(t *testing.T) (*audit.Recorder, *fakeWriter) {
	t.Helper()
	w := &fakeWriter{}
	r, err := audit.NewRecorder("iam", w, audit.WithClock(clock.NewFake(now)))
	require.NoError(t, err)
	return r, w
}

// serverCtx 模拟 grpcx 服务端拦截器之后的 context：方法名、主体、请求 ID、可信客户端信息与追踪。
func serverCtx(p *principal.Principal, method string) context.Context {
	ctx := grpc.NewContextWithServerTransportStream(context.Background(), fakeStream(method))
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs(grpcx.HeaderRequestID, "req-1"))
	ctx = grpcx.WithClientInfo(ctx, grpcx.ClientInfo{IP: "203.0.113.7", Trusted: true})
	ctx = trace.ContextWithSpanContext(ctx, trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3}, SpanID: trace.SpanID{4}, TraceFlags: trace.FlagsSampled,
	}))
	if p != nil {
		ctx = principal.WithPrincipal(ctx, p)
	}
	return ctx
}

type fakeStream string

func (s fakeStream) Method() string             { return string(s) }
func (fakeStream) SetHeader(metadata.MD) error  { return nil }
func (fakeStream) SendHeader(metadata.MD) error { return nil }
func (fakeStream) SetTrailer(metadata.MD) error { return nil }

func TestRecord(t *testing.T) {
	t.Parallel()
	r, w := newRecorder(t)
	p := &principal.Principal{Type: principal.TypeUser, ID: userA, Name: "张三", TenantID: tenantA, SessionID: "s1"}
	ctx := serverCtx(p, "/iot.testing.v1.EchoService/Echo")
	oldV := &testingv1.SensitiveSample{Name: "a", Secret: "p@ss"}
	newV := &testingv1.SensitiveSample{Name: "b", Secret: "n3w"}
	require.NoError(t, r.Record(ctx, nil, audit.Entry{
		TenantID: tenantA, Entity: "sample", Action: "updated",
		ResourceType: "testing.iot/Sample", ResourceName: "samples/1", Old: oldV, New: newV,
	}))
	require.Len(t, w.events, 1)
	ev := w.events[0]
	assert.Equal(t, "audit.iam.sample.updated", ev.Subject)
	assert.Equal(t, audit.CEType, ev.Type)
	assert.Equal(t, uuid.MustParse(tenantA), ev.Tenant)
	occur := now.Truncate(time.Millisecond)
	assert.Equal(t, occur, ev.Time)

	rec, ok := ev.Payload.(*eventv1.AuditRecord)
	require.True(t, ok)
	assert.Equal(t, ev.ID.String(), rec.GetId(), "记录 ID 即 ce-id / Nats-Msg-Id")
	ts, ok := idgen.Timestamp(ev.ID)
	require.True(t, ok)
	assert.Equal(t, occur, ts, "ID 的时间前缀等于 occur_time")
	assert.Equal(t, occur, rec.GetOccurTime().AsTime())
	assert.Equal(t, "iam", rec.GetSource())
	assert.Equal(t, tenantA, rec.GetTenantId())
	assert.True(t, proto.Equal(&eventv1.Actor{
		Type: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, Id: userA, DisplayName: "张三",
	}, rec.GetActor()))
	assert.Equal(t, tenantA, rec.GetActorTenantId())
	assert.Equal(t, "s1", rec.GetSessionId())
	assert.Equal(t, "/iot.testing.v1.EchoService/Echo", rec.GetMethod())
	assert.Equal(t, "testing:echo:read", rec.GetPermission(), "权限码取自方法注解")
	assert.Equal(t, "req-1", rec.GetRequestId())
	assert.Equal(t, trace.TraceID{1, 2, 3}.String(), rec.GetTraceId())
	assert.Equal(t, "203.0.113.7", rec.GetClientIp())
	assert.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, rec.GetResult())
	assert.Equal(t, []string{"name", "secret"}, rec.GetChangedFields(), "按顶层字段比较生成")
	assert.Equal(t, audit.Mask, rec.GetOldValue().GetFields()["secret"].GetStringValue())
	assert.Equal(t, "b", rec.GetNewValue().GetFields()["name"].GetStringValue())
	assert.False(t, rec.GetTruncated())
	assert.NotContains(t, rec.String(), "p@ss")
	assert.NotContains(t, rec.String(), "n3w")
}

func TestRecordID(t *testing.T) {
	t.Parallel()
	r, w := newRecorder(t)
	e := audit.Entry{
		TenantID: tenantA, Entity: "sample", Action: "closed",
		ResourceType: "testing.iot/Sample", Actor: new(audit.SystemActor("iam")),
	}
	id, err := r.RecordID(t.Context(), nil, e)
	require.NoError(t, err)
	require.Len(t, w.events, 1)
	require.Equal(t, w.events[0].ID.String(), id)
	require.Equal(t, w.events[0].Payload.(*eventv1.AuditRecord).GetId(), id)

	w.err = errors.New("事务失败")
	id, err = r.RecordID(t.Context(), nil, e)
	require.ErrorIs(t, err, w.err)
	require.Empty(t, id)
	id, err = r.RecordID(t.Context(), nil, audit.Entry{})
	require.Error(t, err)
	require.Empty(t, id)
	require.Len(t, w.events, 1)
}

func TestRecordResult(t *testing.T) {
	t.Parallel()
	const (
		success = eventv1.AuditRecord_RESULT_SUCCEEDED
		failure = eventv1.AuditRecord_RESULT_FAILED
	)
	for _, tt := range []struct {
		name   string
		result eventv1.AuditRecord_Result
		reason string
		want   eventv1.AuditRecord_Result
	}{
		{name: "零值", want: success},
		{name: "明确成功", result: success, want: success},
		{name: "明确失败", result: failure, reason: "TIMEOUT", want: failure},
		{name: "允许最长原因码", result: failure, reason: strings.Repeat("A", 63), want: failure},
		{name: "失败缺原因", result: failure},
		{name: "原因过长", result: failure, reason: strings.Repeat("A", 64)},
		{name: "原始错误消息", result: failure, reason: "rpc: internal failure"},
		{name: "成功带原因", result: success, reason: "INTERNAL"},
		{name: "零值带原因", reason: "INTERNAL"},
		{name: "未知结果", result: 99},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			r, w := newRecorder(t)
			err := r.Record(t.Context(), nil, audit.Entry{
				TenantID: tenantA, Entity: "task", Action: "replayed", ResourceType: "data.iot/DeadLetter",
				Actor: new(audit.SystemActor("data")), Result: tt.result, ErrorReason: tt.reason,
			})
			if tt.want == 0 {
				require.Error(t, err)
				assert.Empty(t, w.events)
				if tt.reason != "" {
					assert.NotContains(t, err.Error(), tt.reason)
				}
				return
			}
			require.NoError(t, err)
			require.Len(t, w.events, 1)
			body, err := proto.Marshal(w.events[0].Payload)
			require.NoError(t, err)
			var got eventv1.AuditRecord
			require.NoError(t, proto.Unmarshal(body, &got))
			assert.Equal(t, tt.want, got.GetResult())
			assert.Equal(t, tt.reason, got.GetErrorReason())
		})
	}
}

func TestRecordActors(t *testing.T) {
	t.Parallel()
	r, _ := newRecorder(t)
	entry := audit.Entry{TenantID: tenantA, Entity: "user", Action: "created", ResourceType: "iam.iot/User"}
	padm := &principal.Principal{
		Type: principal.TypeUser, ID: "root", TenantID: tenantA, HomeTenantID: audit.PlatformTenantID, PlatformAdmin: true,
	}
	rec, err := r.Build(principal.WithPrincipal(context.Background(), padm), entry)
	require.NoError(t, err)
	assert.Equal(t, audit.PlatformTenantID, rec.GetActorTenantId(), "代租户操作的操作者租户取 htid")
	assert.Empty(t, rec.GetMethod(), "非 RPC 触发")
	assert.Empty(t, rec.GetPermission())
	assert.Empty(t, rec.GetClientIp())

	sys := audit.SystemActor("iam-cli")
	e := entry
	e.Actor = &sys
	e.Method, e.Permission = "/x.Y/Z", "iam:user:unlock"
	rec, err = r.Build(context.Background(), e)
	require.NoError(t, err)
	assert.Equal(t, commonv1.PrincipalType_PRINCIPAL_TYPE_SERVICE, rec.GetActor().GetType())
	assert.Equal(t, "iam-cli", rec.GetActor().GetId())
	assert.Empty(t, rec.GetActorTenantId())
	assert.Equal(t, "/x.Y/Z", rec.GetMethod())
	assert.Equal(t, "iam:user:unlock", rec.GetPermission())

	// 不可信的客户端信息不写入。
	untrusted := grpcx.WithClientInfo(principal.WithPrincipal(context.Background(), padm), grpcx.ClientInfo{IP: "10.0.0.1"})
	rec, err = r.Build(untrusted, entry)
	require.NoError(t, err)
	assert.Empty(t, rec.GetClientIp())

	svc := audit.ActorFrom(&principal.Principal{Type: principal.TypeService, ID: "device"})
	assert.Equal(t, audit.Actor{Type: principal.TypeService, ID: "device"}, svc)
}

func TestRecordValidation(t *testing.T) {
	t.Parallel()
	r, w := newRecorder(t)
	ctx := principal.WithPrincipal(context.Background(), &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: tenantA})
	valid := audit.Entry{TenantID: tenantA, Entity: "user", Action: "created", ResourceType: "iam.iot/User"}
	tests := map[string]func(e *audit.Entry) context.Context{
		"租户非法":  func(e *audit.Entry) context.Context { e.TenantID = "x"; return ctx },
		"实体非法":  func(e *audit.Entry) context.Context { e.Entity = "User"; return ctx },
		"动作非法":  func(e *audit.Entry) context.Context { e.Action = "a.b"; return ctx },
		"缺资源类型": func(e *audit.Entry) context.Context { e.ResourceType = ""; return ctx },
		"前后值类型不同": func(e *audit.Entry) context.Context {
			e.Old, e.New = &testingv1.SensitiveSample{}, &testingv1.SensitiveChild{}
			return ctx
		},
		"缺主体":      func(*audit.Entry) context.Context { return context.Background() },
		"显式操作者不完整": func(e *audit.Entry) context.Context { e.Actor = &audit.Actor{ID: "x"}; return ctx },
		"值不是对象":    func(e *audit.Entry) context.Context { e.New = timestamppb.Now(); return ctx },
	}
	for name, mutate := range tests {
		e := valid
		c := mutate(&e)
		assert.Error(t, r.Record(c, nil, e), name)
	}
	assert.Empty(t, w.events)

	w.err = errors.New("写入失败")
	require.ErrorIs(t, r.Record(ctx, nil, valid), w.err)

	_, err := audit.NewRecorder("IAM", w)
	require.Error(t, err)
	_, err = audit.NewRecorder("iam", nil)
	require.Error(t, err)
}

func TestRedact(t *testing.T) {
	t.Parallel()
	child := func(label, phone string) *testingv1.SensitiveChild {
		return &testingv1.SensitiveChild{Label: label, Phone: phone}
	}
	in := &testingv1.SensitiveSample{
		Name: "n", Secret: "s3cret", Key: []byte("k"), Pin: 1234,
		Emails:     []string{"alice@example.com", "bob@example.org"},
		Child:      child("c", "13812345678"),
		Children:   []*testingv1.SensitiveChild{child("c1", "13900001111")},
		ByKey:      map[string]*testingv1.SensitiveChild{"k1": child("m", "13700002222")},
		Labels:     map[string]string{"token": "abc"},
		UpdateTime: timestamppb.New(now),
		Hidden:     child("h", "1"),
	}
	before := proto.Clone(in)
	s, err := audit.Redact(in)
	require.NoError(t, err)
	assert.True(t, proto.Equal(before, in), "原消息不被修改")

	want, err := structpb.NewStruct(map[string]any{
		"name":        "n",
		"secret":      audit.Mask,
		"key":         "KioqKioq", // 掩码字节的 base64 表示
		"emails":      []any{"a***@example.com", "b***@example.org"},
		"child":       map[string]any{"label": "c", "phone": "138****5678"},
		"children":    []any{map[string]any{"label": "c1", "phone": "139****1111"}},
		"by_key":      map[string]any{"k1": map[string]any{"label": "m", "phone": "137****2222"}},
		"update_time": "2026-11-09T08:00:00.123456789Z",
	})
	require.NoError(t, err)
	assert.True(t, proto.Equal(want, s), "得到 %v", s)

	s, err = audit.Redact(nil)
	require.NoError(t, err)
	assert.Nil(t, s)
	var typedNil *testingv1.SensitiveSample
	s, err = audit.Redact(typedNil)
	require.NoError(t, err)
	assert.Nil(t, s)
}

func TestMaskPII(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		"":                  "",
		"a":                 "*",
		"ab":                "**",
		"abc":               "a*c",
		"张三丰":               "张*丰",
		"123456":            "1****6",
		"1234567":           "12***67",
		"1234567890":        "12******90",
		"13812345678":       "138****5678",
		"alice@example.com": "a***@example.com",
		"李@例子.中国":           "李***@例子.中国",
		"@example.com":      "@ex*****.com", // 本地部分为空时按普通文本处理
	} {
		assert.Equal(t, want, audit.MaskPII(in), in)
	}
}

func TestTruncation(t *testing.T) {
	t.Parallel()
	r, _ := newRecorder(t)
	ctx := principal.WithPrincipal(context.Background(), &principal.Principal{Type: principal.TypeUser, ID: "u1", TenantID: tenantA})
	big := strings.Repeat("x", audit.MaxValueBytes)
	oldV := &testingv1.SensitiveSample{Name: "a", Child: &testingv1.SensitiveChild{Label: big}}
	newV := &testingv1.SensitiveSample{Name: "b", Child: &testingv1.SensitiveChild{Label: big}}
	rec, err := r.Build(ctx, audit.Entry{
		TenantID: tenantA, Entity: "sample", Action: "updated", ResourceType: "t", Old: oldV, New: newV,
	})
	require.NoError(t, err)
	assert.True(t, rec.GetTruncated())
	assert.Equal(t, []string{"name"}, rec.GetChangedFields())
	assert.Equal(t, map[string]any{"name": "a"}, rec.GetOldValue().AsMap(), "只保留变化字段")
	assert.Equal(t, map[string]any{"name": "b"}, rec.GetNewValue().AsMap())

	// 变化字段本身超限：整体置空。
	rec, err = r.Build(ctx, audit.Entry{
		TenantID: tenantA, Entity: "sample", Action: "created", ResourceType: "t", New: newV,
		ChangedFields: []string{"child.label"},
	})
	require.NoError(t, err)
	assert.True(t, rec.GetTruncated())
	assert.Nil(t, rec.GetNewValue())
	assert.Nil(t, rec.GetOldValue())
}

func TestChangedFields(t *testing.T) {
	t.Parallel()
	a := &testingv1.SensitiveSample{Name: "a", Emails: []string{"x"}, Labels: map[string]string{"k": "v"}}
	b := &testingv1.SensitiveSample{Name: "a", Emails: []string{"y"}, Child: &testingv1.SensitiveChild{}}
	assert.Equal(t, []string{"emails", "child", "labels"}, audit.ChangedFields(a, b))
	assert.Empty(t, audit.ChangedFields(a, proto.Clone(a)))
	assert.Nil(t, audit.ChangedFields(nil, b))
	assert.Nil(t, audit.ChangedFields(a, &testingv1.SensitiveChild{}))
}

func TestMirrorID(t *testing.T) {
	t.Parallel()
	src := idgen.NewV7At(now)
	platform := uuid.MustParse(audit.PlatformTenantID)
	id := audit.MirrorID(src, platform)
	assert.Equal(t, id, audit.MirrorID(src, platform), "确定性")
	assert.NotEqual(t, id, audit.MirrorID(src, uuid.MustParse(tenantA)), "目标租户不同则 ID 不同")
	assert.NotEqual(t, src, id)
	assert.Equal(t, uuid.Version(7), id.Version())
	assert.Equal(t, uuid.RFC4122, id.Variant())
	ts, ok := idgen.Timestamp(id)
	require.True(t, ok)
	assert.Equal(t, now.Truncate(time.Millisecond), ts, "保留源 ID 的时间前缀")
}
