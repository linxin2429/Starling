package httpx_test

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"testing"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	testingv1 "github.com/linxin2429/Starling/api/gen/go/iot/testing/v1"
	"github.com/linxin2429/Starling/pkg/httpx"
)

func TestServeMuxRoute(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name, method, target, route string
		status                      int
	}{
		{"方法与主机", http.MethodGet, "http://example.org/items/42?debug=1", "/items/{id}", http.StatusNoContent},
		{"HEAD 复用 GET", http.MethodHead, "http://example.org/items/99", "/items/{id}", http.StatusNoContent},
		{"仅路径模板", http.MethodPost, "/files/a/b", "/files/{rest...}", http.StatusNoContent},
		{"未知路径", http.MethodGet, "/missing/42", "unmatched", http.StatusNotFound},
		{"方法不匹配", http.MethodPost, "http://example.org/items/42", "unmatched", http.StatusMethodNotAllowed},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
			t.Cleanup(func() { assert.NoError(t, tp.Shutdown(context.Background())) })
			reg := prometheus.NewRegistry()
			mw, err := httpx.Metrics(reg, "http")
			require.NoError(t, err)
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))
			mux := http.NewServeMux()
			handler := httpx.ServeMuxRoute(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.NotEmpty(t, r.Pattern)
				if r.PathValue("id") != "" {
					assert.Equal(t, "GET example.org/items/{id}", r.Pattern)
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			mux.Handle("GET example.org/items/{id}", handler)
			mux.Handle("/files/{rest...}", handler)
			// BodyLimit 复制请求，与 IAM 的处理链一致。
			h := httpx.Chain(mux, httpx.Tracing("iam", otelhttp.WithTracerProvider(tp)), mw,
				httpx.AccessLog(logger, slog.LevelInfo), httpx.BodyLimit(1024))
			res := do(t, h, tt.method, tt.target, "", nil)
			require.Equal(t, tt.status, res.Code)
			assert.Contains(t, logs.String(), `"route":"`+tt.route+`"`)
			spans := rec.Ended()
			require.Len(t, spans, 1)
			span := spans[0]
			assert.Equal(t, tt.method+" "+tt.route, span.Name())
			route, ok := attrValue(span.Attributes(), "http.route")
			if tt.route == "unmatched" {
				assert.False(t, ok)
			} else {
				assert.Equal(t, tt.route, route)
			}
			assert.Equal(t, span.SpanContext().TraceID().String(),
				exemplarTraceID(t, reg, "iot_http_request_duration_seconds", tt.route))
		})
	}
}

// TestTracingRouteAndExemplar 校验推荐的中间件顺序（Tracing 在 Metrics 之外）下：
// span 名为「方法 + 路由模板」并带 http.route 属性，HTTP 指标附带当前 trace_id 的 exemplar。
func TestTracingRouteAndExemplar(t *testing.T) {
	t.Parallel()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec), sdktrace.WithSampler(sdktrace.AlwaysSample()))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	mux := runtime.NewServeMux(httpx.GatewayOptions(httpx.ErrorWriter{Domain: "testing.iot"})...)
	require.NoError(t, testingv1.RegisterEchoServiceHandlerServer(context.Background(), mux, echoImpl{}))
	reg := prometheus.NewRegistry()
	metricsMW, err := httpx.Metrics(reg, "gw")
	require.NoError(t, err)
	h := httpx.Chain(mux, httpx.RequestID(), httpx.Tracing("gw", otelhttp.WithTracerProvider(tp)), metricsMW,
		httpx.AccessLog(discard(), 0))

	tests := []struct {
		name      string
		method    string
		target    string
		wantSpan  string
		wantRoute string
	}{
		{
			"匹配路由", http.MethodGet, "/api/v1/testing/public-echo/hi", "GET /api/v1/testing/public-echo/{message}",
			"/api/v1/testing/public-echo/{message}",
		},
		{"未匹配路由", http.MethodGet, "/api/v1/nothing", "GET unmatched", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := len(rec.Ended())
			do(t, h, tt.method, tt.target, "", nil)
			spans := rec.Ended()
			require.Len(t, spans, before+1)
			span := spans[len(spans)-1]
			assert.Equal(t, tt.wantSpan, span.Name())
			route, ok := attrValue(span.Attributes(), "http.route")
			if tt.wantRoute == "" {
				assert.False(t, ok, "未匹配时不设置 http.route")
				return
			}
			assert.Equal(t, tt.wantRoute, route)
			assert.Equal(t, span.SpanContext().TraceID().String(),
				exemplarTraceID(t, reg, "iot_http_request_duration_seconds", tt.wantRoute))
		})
	}
}

func attrValue(attrs []attribute.KeyValue, key string) (string, bool) {
	for _, kv := range attrs {
		if string(kv.Key) == key {
			return kv.Value.AsString(), true
		}
	}
	return "", false
}

// exemplarTraceID 返回指定直方图（按 route 标签过滤）中任一桶 exemplar 的 trace_id。
func exemplarTraceID(t *testing.T, reg *prometheus.Registry, name, route string) string {
	t.Helper()
	mfs, err := reg.Gather()
	require.NoError(t, err)
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if !hasLabel(m.GetLabel(), "route", route) {
				continue
			}
			for _, b := range m.GetHistogram().GetBucket() {
				for _, lp := range b.GetExemplar().GetLabel() {
					if lp.GetName() == "trace_id" {
						return lp.GetValue()
					}
				}
			}
		}
	}
	return ""
}

func hasLabel(labels []*dto.LabelPair, name, value string) bool {
	for _, l := range labels {
		if l.GetName() == name && l.GetValue() == value {
			return true
		}
	}
	return false
}
