package biz_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// planSpan 在一个测试父 span 内执行 fn，返回其中结束的 product.PlanThingModel 子 span。
func planSpan(ctx context.Context, t *testing.T, fn func(ctx context.Context)) sdktrace.ReadOnlySpan {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	ctx, parent := tp.Tracer("test").Start(ctx, "product.Test")
	fn(ctx)
	parent.End()
	var child sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == "product.PlanThingModel" {
			require.Nil(t, child, "只有一个规划子 span")
			child = s
		}
	}
	require.NotNil(t, child)
	assert.Equal(t, parent.SpanContext().SpanID(), child.Parent().SpanID(), "挂在调用方 span 下")
	return child
}

func spanAttrs(s sdktrace.ReadOnlySpan) map[attribute.Key]attribute.Value {
	out := map[attribute.Key]attribute.Value{}
	for _, kv := range s.Attributes() {
		out[kv.Key] = kv.Value
	}
	return out
}

// TestThingModelPlanSpan 断言发布与试算建立子 span product.PlanThingModel 并记录要素数、新增列数与行长（设计第 15 节）；
// 存储内容无法解析等非预期失败把 span 标为 Error 并记录状态码与 reason（OBS-42）。
func TestThingModelPlanSpan(t *testing.T) {
	t.Parallel()
	a := modelOf(doubleProp("temperature"))
	ab := modelOf(doubleProp("temperature"), doubleProp("humidity"))

	t.Run("发布", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		d := draftOf(docOf(t, ab), 1)
		e.allowPublish()
		e.expectBasis(productAt(1), biz.LockUpdate, d, ledgerOf(t, a), versionOf(1, docOf(t, a)))
		e.expectWrite(t, productAt(1), d, 2)
		e.expectPublishMetrics(biz.PublishResultPublished)
		e.metrics.EXPECT().TSLRowBudget(gomock.Any())
		s := planSpan(e.ctx, t, func(ctx context.Context) {
			_, err := e.uc.Publish(ctx, biz.PublishThingModelInput{
				DraftTarget: biz.DraftTarget{TenantID: testTenant, ProductID: tmProductID},
			})
			require.NoError(t, err)
		})
		attrs := spanAttrs(s)
		assert.Equal(t, int64(2), attrs["iot.tsl.elements"].AsInt64())
		assert.Equal(t, int64(1), attrs["iot.tsl.added_columns"].AsInt64())
		assert.Equal(t, int64(tsl.TimestampBytes+16), attrs["iot.tsl.row_bytes"].AsInt64())
		assert.Equal(t, codes.Unset, s.Status().Code)
	})

	t.Run("试算", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.expectBasis(productAt(0), biz.LockNone, draftOf(docOf(t, a), 0), &tsl.Ledger{}, nil)
		s := planSpan(e.ctx, t, func(ctx context.Context) {
			_, err := e.uc.Check(ctx, testTenant, tmProductID)
			require.NoError(t, err)
		})
		attrs := spanAttrs(s)
		assert.Equal(t, int64(1), attrs["iot.tsl.elements"].AsInt64())
		assert.Equal(t, int64(1), attrs["iot.tsl.added_columns"].AsInt64())
		assert.Equal(t, int64(tsl.TimestampBytes+8), attrs["iot.tsl.row_bytes"].AsInt64())
	})

	t.Run("存储的草稿无法解析", func(t *testing.T) {
		t.Parallel()
		e := newTMEnv(t)
		e.allowCompute()
		e.expectBasis(productAt(0), biz.LockNone, draftOf(biz.ThingModelDoc{Content: []byte("{")}, 0), &tsl.Ledger{}, nil)
		s := planSpan(e.ctx, t, func(ctx context.Context) {
			_, err := e.uc.Check(ctx, testTenant, tmProductID)
			require.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
		})
		assert.Equal(t, codes.Error, s.Status().Code)
		assert.Equal(t, errorx.ReasonInternal, s.Status().Description)
		attrs := spanAttrs(s)
		assert.Equal(t, errorx.ReasonInternal, attrs["iot.reason"].AsString())
		assert.Equal(t, int64(errorx.CodeInternal), attrs["rpc.grpc.status_code"].AsInt64())
		assert.NotContains(t, attrs, attribute.Key("iot.tsl.row_bytes"))
	})
}
