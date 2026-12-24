package server

import (
	"bytes"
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

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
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
		tenant  = "0193a1b2-7a4b-7c3d-8e5f-0000000000a1"
		product = "0193a1b2-7a4b-7c3d-8e5f-0000000000b2"
	)
	user := &principal.Principal{Type: principal.TypeUser, TenantID: tenant}
	cases := []struct {
		name        string
		principal   *principal.Principal
		req         any
		err         error
		wantTenant  string
		wantProduct string
		wantReason  string
		wantError   bool
	}{
		{
			name: "product_in_name", principal: user, req: &productv1.GetProductRequest{Name: "products/" + product},
			wantTenant: tenant, wantProduct: product,
		},
		{
			name: "child_parent", principal: user,
			req:        &productv1.ListTopicClassesRequest{Parent: "products/" + product},
			wantTenant: tenant, wantProduct: product,
		},
		{
			// 更新请求中资源消息的 name
			name: "update_resource_name", principal: user,
			req:        &productv1.UpdateProductRequest{Product: &productv1.Product{Name: "products/" + product}},
			wantTenant: tenant, wantProduct: product,
		},
		{
			// 内部接口的 ProductRef（服务主体不带租户）
			name:      "internal_product_ref",
			principal: &principal.Principal{Type: principal.TypeService, ID: "data"},
			req: &productv1.ResolveStorageSchemaRequest{
				Product: &productv1.ProductRef{TenantId: tenant, ProductId: product},
			},
			wantTenant: tenant, wantProduct: product,
		},
		{
			name: "category_without_product", principal: user, req: &productv1.GetCategoryRequest{Name: "categories/x"},
			wantTenant: tenant,
		},
		{name: "non_proto_request", req: "x"},
		{
			// 预期内失败不标 Error
			name: "expected_failure", principal: user, req: &productv1.GetProductRequest{},
			err: fmt.Errorf("wrap: %w", errorx.NotFound("PRODUCT_NOT_FOUND", "x")), wantTenant: tenant,
			wantReason: "PRODUCT_NOT_FOUND",
		},
		{
			name: "rate_limited_expected", principal: user, req: &productv1.CheckThingModelDraftRequest{},
			err: errorx.ResourceExhausted(errorx.ReasonRateLimited, "x"), wantTenant: tenant,
			wantReason: errorx.ReasonRateLimited,
		},
		{
			name: "plain_error", req: &productv1.GetProductRequest{}, err: errors.New("boom"),
			wantReason: errorx.ReasonInternal, wantError: true,
		},
		{
			name: "unavailable", req: &productv1.GetProductRequest{},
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
			info := &grpc.UnaryServerInfo{FullMethod: "/iot.product.v1.ProductService/GetProduct"}
			_, err := tr.unary(ctx, tc.req, info, func(context.Context, any) (any, error) { return "ok", tc.err })
			require.ErrorIs(t, err, tc.err)
			spans := rec.Ended()
			require.Len(t, spans, 1)
			s := spans[0]
			assert.Equal(t, "product.GetProduct", s.Name())
			attrs := spanAttrs(s)
			assert.Equal(t, tc.wantTenant, attrs[attrTenantID].AsString())
			assert.Equal(t, tc.wantProduct, attrs[attrProductID].AsString())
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

// TestScriptTraceSanitized 从真实的校验错误出发，确认脚本数据不会随请求转入日志与追踪。
func TestScriptTraceSanitized(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	draft := &biz.ScriptDraft{ProductID: id, BaseVersion: 12, Source: "private-source"}
	errCases := []error{
		draft.VerifySource(),
		biz.ErrProductScriptNotFound.WithMetadata("product_id", id.String(), "version", "12").WithCause(biz.ErrMissingScriptVersion),
	}
	for _, errCase := range errCases {
		var buf bytes.Buffer
		logger, _, err := log.New(log.Config{}, &buf)
		require.NoError(t, err)
		ctx := log.Into(t.Context(), logger)
		tr, rec := newTestTracing()
		info := &grpc.UnaryServerInfo{FullMethod: productv1.ScriptService_RunScriptDraft_FullMethodName}
		req := &productv1.RunScriptDraftRequest{Name: biz.ScriptDraftResourceName(id), Data: []byte("private-input")}
		_, err = tr.unary(ctx, req, info, func(context.Context, any) (any, error) {
			return &productv1.RunScriptDraftResponse{Data: []byte("private-output")}, errCase
		})
		require.ErrorIs(t, err, errCase)
		assert.Contains(t, buf.String(), id.String())
		assert.Contains(t, buf.String(), `"version":"12"`)
		assert.NotContains(t, buf.String(), "private-")
		require.Len(t, rec.Ended(), 1)
		sp := rec.Ended()[0]
		assert.Equal(t, id.String(), spanAttrs(sp)["iot.product_id"].AsString())
		assert.NotContains(t, fmt.Sprint(sp.Attributes(), sp.Events(), sp.Status()), "private-")
	}
}
