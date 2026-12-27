package device

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// transportFunc 模拟负载环境中的网关和查询端点，配合 synctest 推进整个注入窗口。
type transportFunc func(r *http.Request) (*http.Response, error)

func (fn transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func loadConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		TenantID: idgen.NewString(), ProductID: idgen.NewString(), PGURL: "postgres://probe.invalid/iot_device",
		BaseURL: "http://gateway.invalid", PrometheusURL: "http://prom.invalid", Token: "test-tenant-token",
		Start: time.Now().Add(time.Second), OutDir: t.TempDir(),
	}
}

func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}
}

func series(s string) *http.Response {
	return response(http.StatusOK, fmt.Sprintf(`{"status":"success","data":{"result":[{"value":[0,%q]}]}}`, s))
}

func prometheus(r *http.Request, values []string) (*http.Response, error) {
	expr := r.URL.Query().Get("query")
	for i, name := range []string{
		"max_conns", "pool_acquires_total", "empty_acquires_total", "empty_acquire_wait_seconds", "histogram_quantile",
	} {
		if strings.Contains(expr, name) {
			return series(values[i]), nil
		}
	}
	return nil, errors.New("意外的观测指标")
}

func successfulProbe(t *testing.T, cfg Config, r *http.Request) *http.Response {
	t.Helper()
	assert.Equal(t, "Bearer "+cfg.Token, r.Header.Get("Authorization"))
	const device = "devices/0193a1b2-0000-7000-8000-000000000101"
	switch {
	case r.Method == http.MethodDelete:
		assert.Equal(t, "/api/v1/"+device, r.URL.Path)
		return response(http.StatusNoContent, "")
	case strings.HasSuffix(r.URL.Path, ":enable"):
		return response(http.StatusOK, fmt.Sprintf(`{"name":%q,"state":"STATE_INACTIVE"}`, device))
	case strings.HasSuffix(r.URL.Path, ":disable"):
		return response(http.StatusOK, fmt.Sprintf(`{"name":%q,"state":"STATE_DISABLED"}`, device))
	default:
		require.Equal(t, "/api/v1/devices", r.URL.Path)
		var input probeDevice
		require.NoError(t, json.UnmarshalRead(r.Body, &input))
		assert.Equal(t, "products/"+cfg.ProductID, input.Product)
		assert.True(t, strings.HasPrefix(input.DeviceName, "load-probe-"))
		return response(http.StatusOK, fmt.Sprintf(
			`{"device":{"name":%q,"product":%q,"deviceName":%q},"deviceSecret":"not-for-report"}`,
			device, input.Product, input.DeviceName))
	}
}

func TestObserveStorm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := loadConfig(t)
		require.NoError(t, cfg.validate())
		clk := clock.Real()
		var offsets []time.Duration
		client := &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "prom.invalid" {
				assert.Empty(t, r.Header.Get("Authorization"))
				assert.Equal(t, cfg.Start.Add(stormWindow).UTC().Format(time.RFC3339Nano), r.URL.Query().Get("time"))
				return prometheus(r, []string{"2", "12000", "4", "0.24", "14"})
			}
			if r.URL.Path == "/api/v1/devices" {
				offsets = append(offsets, clk.Since(cfg.Start))
			}
			return successfulProbe(t, cfg, r), nil
		})}
		var n int64
		err := observe(t.Context(), cfg, clk, client, func(context.Context) (pgSnapshot, error) {
			n++
			return pgSnapshot{
				AtMS: clk.Now().UnixMilli(), DeviceAppCommits: 4000 * n, CommitTotalMS: 20000 * float64(n),
				WALBytes: 68000 * n, TableBytes: 6 << 20, IndexBytes: 3 << 20, Connections: 10,
			}, nil
		})
		require.NoError(t, err)
		assert.Equal(t, []time.Duration{12 * time.Second, 32 * time.Second, 50 * time.Second}, offsets)
		assert.Equal(t, stormWindow, clk.Since(cfg.Start))
		raw, err := os.ReadFile(filepath.Join(cfg.OutDir, "device.json"))
		require.NoError(t, err)
		assert.NotContains(t, string(raw), cfg.Token)
		assert.NotContains(t, string(raw), "not-for-report")
		assert.NotContains(t, string(raw), cfg.PGURL)
		var got report
		require.NoError(t, json.Unmarshal(raw, &got))
		assert.True(t, got.Passed)
		assert.InDelta(t, 5, got.Postgres.MeanCommitMS, 0.001)
		assert.InDelta(t, 1000, got.Postgres.WALBytesPerSecond, 0.001)
		assert.InDelta(t, 0.02, got.Device.MeanWaitMS, 0.001)
		assert.InDelta(t, 14, got.Device.StatusP99MS, 0.001)
		require.Len(t, got.Probes, 3)
		for _, p := range got.Probes {
			assert.True(t, p.Created && p.Disabled && p.Enabled && p.Deleted)
		}
	})
}

// 任一采集失败都必须令判定失败，仍应保存可用的观测样本，便于区分北向调用错误、容量不足或缺失监控数据。
func TestObservePartialFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := loadConfig(t)
		clk := clock.Real()
		missing := errors.New("监控视图不可读")
		client := &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "prom.invalid" {
				return prometheus(r, []string{"2", "100", "100", "2", "14"})
			}
			if clk.Since(cfg.Start) == 32*time.Second {
				return response(http.StatusServiceUnavailable, "unavailable"), nil
			}
			return successfulProbe(t, cfg, r), nil
		})}
		err := observe(t.Context(), cfg, clk, client, func(context.Context) (pgSnapshot, error) {
			return pgSnapshot{}, missing
		})
		require.ErrorIs(t, err, missing)
		assert.ErrorContains(t, err, "HTTP 503")
		assert.ErrorContains(t, err, "20 ms")
		raw, err := os.ReadFile(filepath.Join(cfg.OutDir, "device.json"))
		require.NoError(t, err)
		var got report
		require.NoError(t, json.Unmarshal(raw, &got))
		require.Len(t, got.Probes, 3)
		assert.False(t, got.Passed)
		assert.True(t, got.Probes[0].Deleted)
		assert.False(t, got.Probes[1].Created)
		assert.True(t, got.Probes[2].Deleted)
		assert.InDelta(t, 20, got.Device.MeanWaitMS, 0.001)
	})
}

func TestObserveBeforeStartCanceled(t *testing.T) {
	cfg := loadConfig(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := observe(ctx, cfg, clock.Real(), nil, nil)
	require.ErrorIs(t, err, context.Canceled)
	raw, err := os.ReadFile(filepath.Join(cfg.OutDir, "device.json"))
	require.NoError(t, err)
	var got report
	require.NoError(t, json.Unmarshal(raw, &got))
	assert.False(t, got.Passed)
	assert.Empty(t, got.Probes)
}

func TestObservationThresholds(t *testing.T) {
	tests := []struct {
		name    string
		values  []string
		wantErr bool
	}{
		{"no_wait", []string{"2", "100", "0", "0", "8"}, false},
		{"few_new_conns", []string{"2", "12812", "4", "0.138", "8"}, false},
		{"at_limit", []string{"2", "100", "100", "2", "8"}, true},
		{"wrong_replicas", []string{"1", "100", "100", "1", "8"}, true},
		{"no_acquire", []string{"2", "0", "0", "0", "8"}, true},
		{"missing_histogram", []string{"2", "100", "100", "1", "NaN"}, true},
		{"negative", []string{"2", "-1", "0", "0", "1"}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
				return prometheus(r, tt.values)
			})}
			var d deviceMetrics
			err := d.measure(t.Context(), c, "http://prom.invalid", time.Now())
			assert.Equal(t, tt.wantErr, err != nil)
		})
	}
	for _, res := range []struct {
		code int
		body string
	}{
		{200, `{"status":"success","data":{"result":[]}}`},
		{200, "..."},
		{503, "unavailable"},
	} {
		c := &http.Client{Transport: transportFunc(func(*http.Request) (*http.Response, error) {
			return response(res.code, res.body), nil
		})}
		_, err := promValue(t.Context(), c, "http://prom.invalid", "sample", time.Now())
		assert.Error(t, err)
	}
}

func TestProbeFailureCleanup(t *testing.T) {
	for _, suffix := range []string{"/devices", ":enable", ":disable", "delete", "wrong_state", "invalid_json", "wrong_identity"} {
		t.Run(suffix, func(t *testing.T) {
			cfg := loadConfig(t)
			deleted := false
			c := &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodDelete {
					deleted = true
				}
				switch {
				case strings.HasSuffix(r.URL.Path, suffix) || suffix == "delete" && deleted:
					return response(503, ""), nil
				case suffix == "invalid_json":
					return response(200, "invalid"), nil
				case suffix == "wrong_identity":
					return response(200, `{"device":{"name":"devices/other"}}`), nil
				case suffix == "wrong_state" && strings.HasSuffix(r.URL.Path, ":disable"):
					return response(200, `{"state":"STATE_INACTIVE"}`), nil
				default:
					return successfulProbe(t, cfg, r), nil
				}
			})}
			p, err := probeNorthbound(t.Context(), cfg, c, clock.Real())
			require.Error(t, err)
			assert.Equal(t, p.Created, deleted)
		})
	}
}

func TestObservationRequiresCompleteInputs(t *testing.T) {
	cfg := loadConfig(t)
	for _, change := range []func(*Config){
		func(c *Config) { c.Start = time.Time{} },
		func(c *Config) { c.Start = time.Now().Add(-time.Second) },
		func(c *Config) { c.TenantID = "x" },
		func(c *Config) { c.BaseURL = "file:///data" },
		func(c *Config) { c.PGURL = "postgres://%invalid" },
	} {
		bad := cfg
		change(&bad)
		require.Error(t, Observe(t.Context(), bad))
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cfg.Start = time.Now().Add(time.Hour)
	require.ErrorIs(t, Observe(ctx, cfg), context.Canceled)
	for _, after := range []pgSnapshot{{AtMS: 1}, {AtMS: 2, DeviceAppCommits: 1}} {
		p := postgresReport{Before: pgSnapshot{AtMS: 1, DeviceAppCommits: 1}, After: after}
		assert.Error(t, p.calculate())
	}
}
