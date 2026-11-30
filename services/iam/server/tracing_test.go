package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// newTestTracing 返回记录已结束 span 的业务追踪。
func newTestTracing() (*tracing, *tracetest.SpanRecorder) {
	rec := tracetest.NewSpanRecorder()
	return newTracing(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))), rec
}

// spanAttrs 把 span 属性转为 map，便于断言。
func spanAttrs(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	out := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		out[kv.Key] = kv.Value
	}
	return out
}

func TestTracingUnary(t *testing.T) {
	t.Parallel()
	const tenant = "0190f3c2-7a4b-7c3d-8e5f-0000000000a1"
	boom := errors.New("boom")
	cases := []struct {
		name      string
		principal *principal.Principal
		err       error
		// wantCode 与 wantReason 为期望的 rpc.grpc.status_code 与 iot.reason（reason 为空表示不记录）。
		wantCode   errorx.Code
		wantReason string
		wantError  bool
	}{
		{name: "成功带主体租户", principal: &principal.Principal{Type: principal.TypeUser, TenantID: tenant}},
		{name: "匿名成功不带租户"},
		{name: "主体无租户不设属性", principal: &principal.Principal{Type: principal.TypeService}},
		{
			name: "登录失败是预期内失败", err: errorx.Unauthenticated("LOGIN_FAILED", "登录失败"),
			wantCode: errorx.CodeUnauthenticated, wantReason: "LOGIN_FAILED",
		},
		{
			name: "包装后的 errorx 按类别判定", principal: &principal.Principal{Type: principal.TypeUser, TenantID: tenant},
			err:      fmt.Errorf("wrap: %w", errorx.NotFound("USER_NOT_FOUND", "x")),
			wantCode: errorx.CodeNotFound, wantReason: "USER_NOT_FOUND",
		},
		{
			name: "Internal 标 Error", err: errorx.Internal("INTERNAL", "x"),
			wantCode: errorx.CodeInternal, wantReason: "INTERNAL", wantError: true,
		},
		{
			name: "Unavailable 标 Error", err: errorx.Unavailable("SERVICE_UNAVAILABLE", "x"),
			wantCode: errorx.CodeUnavailable, wantReason: "SERVICE_UNAVAILABLE", wantError: true,
		},
		{
			name: "非 errorx 错误按 Internal 标 Error", err: boom,
			wantCode: errorx.CodeInternal, wantReason: errorx.ReasonInternal, wantError: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tr, rec := newTestTracing()
			ctx := t.Context()
			if tc.principal != nil {
				ctx = principal.WithPrincipal(ctx, tc.principal)
			}
			var inner context.Context
			resp, err := tr.unary(ctx, "req", &grpc.UnaryServerInfo{FullMethod: "/iot.iam.v1.AuthService/Login"},
				func(ctx context.Context, req any) (any, error) {
					inner = ctx
					if tc.err != nil {
						return nil, tc.err
					}
					return req, nil
				})
			require.ErrorIs(t, err, tc.err, "错误原样返回")
			if tc.err == nil {
				assert.Equal(t, "req", resp)
			}

			spans := rec.Ended()
			require.Len(t, spans, 1)
			s := spans[0]
			assert.Equal(t, "iam.Login", s.Name())
			assert.Equal(t, s.SpanContext(), trace.SpanContextFromContext(inner), "handler 在业务 span 内执行")
			attrs := spanAttrs(s)
			if tc.principal != nil && tc.principal.TenantID != "" {
				assert.Equal(t, tenant, attrs[attrTenantID].AsString())
			} else {
				assert.NotContains(t, attrs, attrTenantID)
			}
			assert.Equal(t, int64(tc.wantCode), attrs[attrStatusCode].AsInt64())
			if tc.wantReason != "" {
				assert.Equal(t, tc.wantReason, attrs[attrReason].AsString())
			} else {
				assert.NotContains(t, attrs, attrReason)
			}
			if tc.wantError {
				assert.Equal(t, sdktrace.Status{Code: otelcodes.Error, Description: tc.wantReason}, s.Status())
				require.Len(t, s.Events(), 1, "RecordError")
				assert.Equal(t, "exception", s.Events()[0].Name)
			} else {
				assert.Equal(t, otelcodes.Unset, s.Status().Code)
				assert.Empty(t, s.Events())
			}
		})
	}
}

func TestTracingUnarySkipsNonIAMServices(t *testing.T) {
	t.Parallel()
	tr, rec := newTestTracing()
	called := false
	_, err := tr.unary(t.Context(), "req", &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"},
		func(context.Context, any) (any, error) {
			called = true
			return nil, nil
		})
	require.NoError(t, err)
	assert.True(t, called)
	assert.Empty(t, rec.Ended(), "健康检查不建业务 span")
}

func TestExpectedFailure(t *testing.T) {
	t.Parallel()
	expected := []errorx.Code{
		errorx.CodeInvalidArgument, errorx.CodeNotFound, errorx.CodeAlreadyExists, errorx.CodeFailedPrecondition,
		errorx.CodeUnauthenticated, errorx.CodePermissionDenied, errorx.CodeAborted, errorx.CodeOutOfRange,
		errorx.CodeResourceExhausted, errorx.CodeCanceled,
	}
	for c := errorx.CodeOK; c <= errorx.CodeUnauthenticated; c++ {
		assert.Equal(t, slices.Contains(expected, c), expectedFailure(c), c.String())
	}
}

func TestTracingStartJob(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		err        error
		cancel     bool
		wantReason string
		wantError  bool
	}{
		{name: "成功"},
		{name: "失败标 Error", err: errors.New("boom"), wantReason: errorx.ReasonInternal, wantError: true},
		{
			name: "ctx 取消导致的中断只记 reason", err: context.Canceled, cancel: true,
			wantReason: errorx.ReasonCanceled,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tr, rec := newTestTracing()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			jobCtx, end := tr.startJob(ctx, "SessionCleanup")
			assert.True(t, trace.SpanContextFromContext(jobCtx).IsValid(), "任务在业务 span 内执行")
			if tc.cancel {
				cancel()
			}
			end(tc.err)

			spans := rec.Ended()
			require.Len(t, spans, 1)
			s := spans[0]
			assert.Equal(t, "iam.SessionCleanup", s.Name())
			attrs := spanAttrs(s)
			if tc.wantReason != "" {
				assert.Equal(t, tc.wantReason, attrs[attrReason].AsString())
			} else {
				assert.NotContains(t, attrs, attrReason)
			}
			if tc.wantError {
				assert.Equal(t, sdktrace.Status{Code: otelcodes.Error, Description: tc.wantReason}, s.Status())
			} else {
				assert.Equal(t, otelcodes.Unset, s.Status().Code)
			}
		})
	}
}

func TestNewTracingDefaultsToGlobalProvider(t *testing.T) {
	t.Parallel()
	tr := newTracing(nil)
	assert.Equal(t, otel.GetTracerProvider().Tracer(tracerName), tr.tracer)
}

func TestRPCMethod(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "Login", rpcMethod("/iot.iam.v1.AuthService/Login"))
	assert.Equal(t, "ResolveAccessKey", rpcMethod("/iot.iam.v1.InternalService/ResolveAccessKey"))
	assert.Equal(t, "Bare", rpcMethod("Bare"))
}
