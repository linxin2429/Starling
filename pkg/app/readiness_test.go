package app

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/health"
)

func TestReadinessObservation(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Unix(100, 0))
	app := &App{metrics: prometheus.NewRegistry(), health: health.NewRegistry(time.Second, 0), clock: clk}
	var probes atomic.Int32
	app.health.Register(health.Func("pg", func(context.Context) error {
		if probes.Add(1) == 1 {
			return errors.New("dependency failed")
		}
		return nil
	}))
	handler := newAdminServer(app).routes()
	get := func(path string, want int) string {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, nil))
		require.Equal(t, want, w.Code)
		return w.Body.String()
	}
	assert.NotContains(t, get("/metrics", http.StatusOK), "iot_app_ready")
	get("/readyz", http.StatusServiceUnavailable)
	assert.Contains(t, get("/metrics", http.StatusOK), "iot_app_ready 0")
	assert.Zero(t, probes.Load())
	app.health.SetReady(true)
	get("/readyz", http.StatusServiceUnavailable)
	body := get("/metrics", http.StatusOK)
	assert.Contains(t, body, "iot_app_ready 0")
	assert.Contains(t, body, "iot_app_readiness_timestamp_seconds 100")
	assert.NotContains(t, body, "dependency failed")
	clk.Advance(60 * time.Second)
	get("/readyz", http.StatusOK)
	body = get("/metrics", http.StatusOK)
	assert.Contains(t, body, "iot_app_ready 1")
	assert.Contains(t, body, "iot_app_readiness_timestamp_seconds 160")
	assert.Equal(t, int32(2), probes.Load(), "指标抓取不得放大依赖探测")
}
