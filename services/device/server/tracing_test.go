package server

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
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
	const (
		tenant = "0193a1b2-7a4b-7c3d-8e5f-0000000000a1"
		device = "0193a1b2-7a4b-7c3d-8e5f-0000000000d1"
	)
	user := &principal.Principal{Type: principal.TypeUser, TenantID: tenant}
	cases := []struct {
		name       string
		principal  *principal.Principal
		req        any
		err        error
		wantTenant string
		wantDevice string
		wantReason string
		wantError  bool
	}{
		{
			name: "device_in_name", principal: user, req: &devicev1.GetDeviceRequest{Name: "devices/" + device},
			wantTenant: tenant, wantDevice: device,
		},
		{
			// 更新请求中资源消息的 name
			name: "update_resource_name", principal: user,
			req:        &devicev1.UpdateDeviceRequest{Device: &devicev1.Device{Name: "devices/" + device}},
			wantTenant: tenant, wantDevice: device,
		},
		{
			// 内部接口的 tenant_id（服务主体不带租户）
			name:       "internal_tenant_id",
			principal:  &principal.Principal{Type: principal.TypeService, ID: "product"},
			req:        &devicev1.CountProductDevicesRequest{TenantId: tenant, ProductId: device},
			wantTenant: tenant,
		},
		{
			name: "group_without_device", principal: user,
			req: &devicev1.GetDeviceGroupRequest{Name: "deviceGroups/x"}, wantTenant: tenant,
		},
		{name: "non_proto_request", req: "x"},
		{
			// 预期内失败不标 Error
			name: "expected_failure", principal: user, req: &devicev1.GetDeviceRequest{},
			err: fmt.Errorf("wrap: %w", errorx.NotFound("DEVICE_NOT_FOUND", "x")), wantTenant: tenant,
			wantReason: "DEVICE_NOT_FOUND",
		},
		{
			name: "rate_limited_expected", principal: user, req: &devicev1.ListDevicesRequest{},
			err: errorx.ResourceExhausted(errorx.ReasonRateLimited, "x"), wantTenant: tenant,
			wantReason: errorx.ReasonRateLimited,
		},
		{
			name: "plain_error", req: &devicev1.GetDeviceRequest{}, err: errors.New("boom"),
			wantReason: errorx.ReasonInternal, wantError: true,
		},
		{
			name: "unavailable", req: &devicev1.GetDeviceRequest{},
			err: errorx.Unavailable(errorx.ReasonUnavailable, "x"), wantReason: errorx.ReasonUnavailable, wantError: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tr, rec := newTestTracing()
			ctx := context.Background()
			if tc.principal != nil {
				ctx = principal.WithPrincipal(ctx, tc.principal)
			}
			info := &grpc.UnaryServerInfo{FullMethod: "/iot.device.v1.DeviceService/GetDevice"}
			_, err := tr.unary(ctx, tc.req, info, func(context.Context, any) (any, error) { return "ok", tc.err })
			require.ErrorIs(t, err, tc.err)
			spans := rec.Ended()
			require.Len(t, spans, 1)
			s := spans[0]
			assert.Equal(t, "device.GetDevice", s.Name())
			attrs := spanAttrs(s)
			assert.Equal(t, tc.wantTenant, attrs[attrTenantID].AsString())
			assert.Equal(t, tc.wantDevice, attrs[attrDeviceID].AsString())
			assert.Equal(t, int64(errorx.CodeOf(tc.err)), attrs[attrStatusCode].AsInt64())
			assert.Equal(t, tc.wantReason, attrs[attrReason].AsString())
			if tc.wantError {
				assert.Equal(t, otelcodes.Error, s.Status().Code)
			} else {
				assert.NotEqual(t, otelcodes.Error, s.Status().Code)
			}
		})
	}
}

func TestTracingSkipsOtherServices(t *testing.T) {
	t.Parallel()
	tr, rec := newTestTracing()
	info := &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}
	resp, err := tr.unary(context.Background(), &grpc_health_v1.HealthCheckRequest{}, info,
		func(context.Context, any) (any, error) { return "ok", nil })
	require.NoError(t, err)
	assert.Equal(t, "ok", resp)
	assert.Empty(t, rec.Ended())
	assert.False(t, expectedFailure(errorx.CodeInternal))
	assert.True(t, expectedFailure(errorx.CodeCanceled))
}
